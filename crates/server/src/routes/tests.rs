use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc;
use std::task::Poll;

use pepa_primitives::sqlite::WalCheckpoints;
use pepa_store::AppTables;
use pepa_test_signals::until;
use tempfile::TempDir;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use super::*;

type Answered = Result<(), pepa_store::Error>;

fn opened() -> (TempDir, Store, Arc<Readers>) {
    let dir = crate::testing::scratch();
    let path = dir.path().join("service.sqlite");
    let store = Store::open(&path, WalCheckpoints::Sqlite, AppTables::NONE).expect("open");
    (dir, store, Readers::new(path, AppTables::NONE))
}

fn caller(id: u32) -> CallerId {
    CallerId::from(id)
}

struct HeldReads {
    started: UnboundedReceiver<()>,
    starts: UnboundedSender<()>,
    releases: Vec<mpsc::Sender<()>>,
}

impl HeldReads {
    fn new() -> Self {
        let (starts, started) = unbounded_channel();
        Self {
            started,
            starts,
            releases: Vec::new(),
        }
    }

    fn read(&mut self) -> impl FnOnce(&Store) -> Answered + Send + 'static {
        let (release, released) = mpsc::channel::<()>();
        self.releases.push(release);
        let starts = self.starts.clone();
        move |_| {
            starts.send(()).expect("the test listens");
            let _ = released.recv();
            Ok(())
        }
    }

    fn spawn(
        &mut self,
        readers: &Arc<Readers>,
        caller: CallerId,
    ) -> tokio::task::JoinHandle<Result<Answered, NotRead>> {
        let readers = Arc::clone(readers);
        let work = self.read();
        tokio::spawn(async move { readers.read(caller, work).await })
    }

    async fn have_started(&mut self, reads: usize) {
        for _ in 0..reads {
            self.started.recv().await.expect("a start");
        }
    }

    fn release_all(&mut self) {
        self.releases.clear();
    }
}

async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

#[derive(Debug)]
struct Failed;

impl From<pepa_store::Error> for Failed {
    fn from(_: pepa_store::Error) -> Self {
        Self
    }
}

fn answered() -> impl FnOnce(&Store) -> Answered + Send + 'static {
    |_| Ok(())
}

#[tokio::test]
async fn reads_past_the_service_limit_wait_their_turn_while_reads_are_held() {
    let (_dir, _writer, readers) = opened();
    let mut held = HeldReads::new();
    let at_once = STORE_READS_AT_ONCE.get();
    let reads: Vec<_> = (0..at_once)
        .map(|n| held.spawn(&readers, caller(u32::try_from(n).expect("small"))))
        .collect();
    held.have_started(at_once).await;
    assert_eq!(readers.free_turns().get(), 0);

    let mut waiting = Box::pin(readers.read(caller(100), held.read()));
    assert!(poll_once(waiting.as_mut()).await.is_pending());
    assert_eq!(readers.caller_reads(caller(100)).get(), 1);
    drop(waiting);
    assert_eq!(readers.caller_reads(caller(100)).get(), 0);

    let mut next = Box::pin(readers.read(caller(101), answered()));
    assert!(poll_once(next.as_mut()).await.is_pending());
    held.releases.remove(0);
    next.await.expect("its turn").expect("read");
    assert_eq!(readers.idle_count().get(), 1);

    held.release_all();
    for read in reads {
        read.await
            .expect("not aborted")
            .expect("its turn")
            .expect("read");
    }
    assert_eq!(readers.free_turns().get(), at_once);
}

#[tokio::test]
async fn a_caller_at_their_limit_is_refused_while_another_is_answered() {
    let (_dir, _writer, readers) = opened();
    let mut held = HeldReads::new();
    let per_caller = STORE_READS_PER_CALLER.get();
    let reads: Vec<_> = (0..per_caller)
        .map(|_| held.spawn(&readers, caller(1)))
        .collect();
    held.have_started(per_caller).await;

    assert!(matches!(
        readers.read(caller(1), answered()).await,
        Err(NotRead::TooMany)
    ));
    readers
        .read(caller(2), answered())
        .await
        .expect("caller 2's turn")
        .expect("read");

    held.release_all();
    for read in reads {
        read.await
            .expect("not aborted")
            .expect("its turn")
            .expect("read");
    }
}

#[tokio::test]
async fn a_dropped_request_keeps_its_permits_until_its_read_ends() {
    let (_dir, _writer, readers) = opened();
    let mut held = HeldReads::new();
    let per_caller = STORE_READS_PER_CALLER.get();
    let reads: Vec<_> = (0..per_caller)
        .map(|_| held.spawn(&readers, caller(1)))
        .collect();
    held.have_started(per_caller).await;
    for read in reads {
        read.abort();
        assert!(read.await.expect_err("aborted").is_cancelled());
    }

    assert_eq!(readers.caller_reads(caller(1)).get(), per_caller);
    assert_eq!(
        readers.free_turns().get(),
        STORE_READS_AT_ONCE.get() - per_caller
    );
    assert!(matches!(
        readers.read(caller(1), answered()).await,
        Err(NotRead::TooMany)
    ));

    held.release_all();
    until("the dropped requests' reads ended", || {
        readers.caller_reads(caller(1)).get() == 0
    })
    .await;
    assert_eq!(readers.free_turns().get(), STORE_READS_AT_ONCE.get());
    readers
        .read(caller(1), answered())
        .await
        .expect("its turn again")
        .expect("read");
}

#[tokio::test]
async fn permits_come_back_after_a_failed_read_and_after_a_panic() {
    let (_dir, _writer, readers) = opened();

    for _ in 0..=STORE_READS_PER_CALLER.get() {
        let failed = readers
            .read(caller(1), |_| Err::<(), _>(Failed))
            .await
            .expect("its turn");
        assert!(failed.is_err());
        assert_eq!(readers.caller_reads(caller(1)).get(), 0);
        assert_eq!(readers.free_turns().get(), STORE_READS_AT_ONCE.get());
        assert_eq!(
            readers.idle_count().get(),
            1,
            "healthy connection stays pooled across route domain errors"
        );

        let panicked = readers
            .read(caller(1), |_| -> Answered { panic!("a read that panics") })
            .await;
        assert!(matches!(panicked, Err(NotRead::Panicked(_))));
        assert_eq!(readers.caller_reads(caller(1)).get(), 0);
        assert_eq!(readers.free_turns().get(), STORE_READS_AT_ONCE.get());
    }
}

#[tokio::test]
async fn a_read_runs_off_the_async_thread_and_keeps_its_connection() {
    let (_dir, _writer, readers) = opened();
    let asker = std::thread::current().id();
    for _ in 0..2 {
        let read_on = readers
            .read(caller(1), |_store| {
                Ok::<_, pepa_store::Error>(std::thread::current().id())
            })
            .await
            .expect("its turn")
            .expect("read");
        assert_ne!(read_on, asker);
        assert_eq!(readers.idle_count().get(), 1, "one connection, reused");
    }
}

#[tokio::test]
async fn a_store_not_there_yet_fails_the_read_and_keeps_no_connection() {
    let dir = crate::testing::scratch();
    let path = dir.path().join("service.sqlite");
    let readers = Readers::new(path.clone(), AppTables::NONE);

    let missing = readers.read(caller(1), answered()).await.expect("its turn");
    assert!(missing.is_err());
    assert_eq!(readers.idle_count().get(), 0);

    let _writer = Store::open(&path, WalCheckpoints::Sqlite, AppTables::NONE).expect("open");
    readers
        .read(caller(1), answered())
        .await
        .expect("its turn")
        .expect("read once the store is there");
    assert_eq!(readers.idle_count().get(), 1);
}
