//! One round of folding stored facts into an [`Inbox`]'s tables.
//!
//! Reads a page of facts under the owning epoch, folds what one write stores,
//! commits the batch together with the inbox's position, and classifies what
//! comes next. Retries, rests, metrics and wakeups stay in the thread.

use pepa_lifecycle::{Epoch, Seq};
use pepa_primitives::Limit;
use pepa_store::rusqlite::Transaction;
use pepa_store::{FactNumber, FoldArgs, InboxName, Store, StoredFact};

/// An app's inbox: how stored facts fold into a batch and write into its own
/// tables inside the transaction that advances its fold position.
pub trait Inbox {
    /// The inbox's row name in the store's `inboxes` table.
    const NAME: InboxName;
    /// What one write stores.
    type Batch;

    /// Folds `facts`, which follow `after`, as far as one write may store.
    /// `store` reads the snapshot the facts were read in.
    fn fold(&self, store: &Store, after: FactNumber, facts: &[StoredFact]) -> Folded<Self::Batch>;

    /// Writes a batch inside the transaction that moves the position to
    /// `through`.
    ///
    /// # Errors
    ///
    /// [`InboxWriteError::Store`] for SQLite or store errors, or
    /// [`InboxWriteError::Stop`] when the batch cannot be written and the
    /// inbox must stop at its first fact.
    fn write(
        &self,
        tx: &Transaction<'_>,
        through: FactNumber,
        batch: &Self::Batch,
    ) -> Result<(), InboxWriteError>;
}

/// The result of [`Inbox::fold`] over one page of stored facts.
#[derive(Debug)]
pub struct Folded<B> {
    /// The last fact folded into `batch`; `after` when none was.
    pub through: FactNumber,
    pub batch: B,
    pub ended: FoldEnded,
}

/// Why [`Inbox::fold`] ended where it did.
#[derive(Debug)]
pub enum FoldEnded {
    /// Every fact it was given was folded into the batch.
    Whole,
    /// The inbox chose to stop early, such as a batch cap or a waiting mark.
    Short,
    /// A fact or stored row it couldn't read stopped folding at this fact.
    Unreadable(Unreadable),
    /// A store error stopped folding before the page finished.
    Store(pepa_store::Error),
}

/// A fact an inbox could not fold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unreadable {
    pub number: FactNumber,
    pub seq: Seq,
    pub why: String,
}

/// Errors returned from [`Inbox::write`].
#[derive(Debug, thiserror::Error)]
pub enum InboxWriteError {
    #[error(transparent)]
    Store(#[from] pepa_store::Error),
    #[error("{0}")]
    Stop(String),
}

impl From<pepa_store::rusqlite::Error> for InboxWriteError {
    fn from(err: pepa_store::rusqlite::Error) -> Self {
        Self::Store(err.into())
    }
}

/// What [`read_batch`] and [`fold_once`] read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadBatchArgs {
    pub epoch: Epoch,
    pub facts_per_read: Limit,
}

/// One page read and folded by [`read_batch`], ready for [`write_batch`].
#[derive(Debug)]
pub struct ReadBatch<B> {
    pub after: FactNumber,
    pub folded: Folded<B>,
    pub page: PageRead,
}

/// Whether [`read_batch`] got a full page of facts, so more may be stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageRead {
    Full,
    Partial,
}

/// What one round of folding wrote and what the caller should do next.
#[derive(Debug)]
pub struct FoldRound<B> {
    pub written: Option<Written<B>>,
    pub next: FoldNext,
}

/// A batch committed together with the inbox's moved position.
#[derive(Debug, PartialEq, Eq)]
pub struct Written<B> {
    pub after: FactNumber,
    pub through: FactNumber,
    pub batch: B,
}

/// What a caller does after a folding round.
#[derive(Debug)]
pub enum FoldNext {
    /// More facts may wait to be folded.
    More,
    /// No further facts were found; the inbox is at this fact.
    CaughtUp(FactNumber),
    /// The epoch no longer owns the store.
    EpochLost,
    /// A transient store error happened; retry with backoff.
    Retry(pepa_store::Error),
    /// An unreadable fact or unrecoverable write error stopped folding at this fact.
    Stopped(FactNumber),
}

/// Reads the next page of facts for `inbox` under `args.epoch` and folds them
/// in the same snapshot.
///
/// # Errors
///
/// [`pepa_store::Error::EpochLost`] if `args.epoch` no longer owns the service, or
/// any error from reading the inbox's position or facts.
pub fn read_batch<I: Inbox>(
    store: &Store,
    inbox: &I,
    args: ReadBatchArgs,
) -> pepa_store::Result<ReadBatch<I::Batch>> {
    let ReadBatchArgs {
        epoch,
        facts_per_read,
    } = args;
    store.read_owned(epoch, |store| {
        let after = store.facts_folded(I::NAME)?;
        let facts = store.facts_after(after, facts_per_read)?;
        let page = if facts.len() == facts_per_read.get() {
            PageRead::Full
        } else {
            PageRead::Partial
        };
        let folded = inbox.fold(store, after, &facts);
        Ok(ReadBatch {
            after,
            folded,
            page,
        })
    })
}

/// Writes `read`'s batch if `through` moved, and decides what comes next.
#[must_use]
pub fn write_batch<I: Inbox>(
    store: &mut Store,
    inbox: &I,
    epoch: Epoch,
    read: ReadBatch<I::Batch>,
) -> FoldRound<I::Batch> {
    let ReadBatch {
        after,
        folded: Folded {
            through,
            batch,
            ended,
        },
        page,
    } = read;
    let written = if through == after {
        None
    } else {
        let wrote = store.fold(
            FoldArgs {
                epoch,
                inbox: I::NAME,
                after,
                through,
            },
            |tx| inbox.write(tx, through, &batch),
        );
        match wrote {
            Ok(()) => Some(Written {
                after,
                through,
                batch,
            }),
            Err(err) => {
                return FoldRound {
                    written: None,
                    next: write_failed(I::NAME, err, FactNumber::new(after.get() + 1)),
                };
            }
        }
    };

    let next = match ended {
        FoldEnded::Unreadable(unreadable) => {
            tracing::error!(
                inbox = I::NAME.as_str(),
                fact = unreadable.number.get(),
                seq = unreadable.seq.get(),
                why = %unreadable.why,
                "inbox cannot fold fact; stopping inbox while service runs on"
            );
            FoldNext::Stopped(unreadable.number)
        }
        FoldEnded::Store(err) => retried(err),
        FoldEnded::Short => FoldNext::More,
        FoldEnded::Whole => match page {
            PageRead::Full => FoldNext::More,
            PageRead::Partial => FoldNext::CaughtUp(through),
        },
    };
    FoldRound { written, next }
}

/// Runs [`read_batch`] and then [`write_batch`], turning a read error into
/// [`FoldNext::EpochLost`] or [`FoldNext::Retry`].
#[must_use]
pub fn fold_once<I: Inbox>(
    store: &mut Store,
    inbox: &I,
    args: ReadBatchArgs,
) -> FoldRound<I::Batch> {
    match read_batch(store, inbox, args) {
        Ok(read) => write_batch(store, inbox, args.epoch, read),
        Err(err) => FoldRound {
            written: None,
            next: retried(err),
        },
    }
}

/// A failure while reading never stops the inbox, whatever kind it is.
fn retried(err: pepa_store::Error) -> FoldNext {
    match err {
        pepa_store::Error::EpochLost => FoldNext::EpochLost,
        other => FoldNext::Retry(other),
    }
}

/// A write failure that cannot heal stops the inbox at the batch's first fact;
/// any other is retried or reports a lost epoch.
fn write_failed(inbox: InboxName, err: InboxWriteError, first: FactNumber) -> FoldNext {
    match err {
        InboxWriteError::Stop(_)
        | InboxWriteError::Store(
            pepa_store::Error::FoldOutOfOrder { .. }
            | pepa_store::Error::UnknownInbox(_)
            | pepa_store::Error::CorruptLog { .. }
            | pepa_store::Error::UnknownSchema(_)
            | pepa_store::Error::BehindSchema { .. }
            | pepa_store::Error::UnknownAppSchema(_)
            | pepa_store::Error::BehindAppSchema { .. }
            | pepa_store::Error::NotWal(_),
        ) => {
            tracing::error!(
                inbox = inbox.as_str(),
                %err,
                "inbox hit an unrecoverable write error; stopping inbox while service runs on"
            );
            FoldNext::Stopped(first)
        }
        InboxWriteError::Store(other) => retried(other),
    }
}

#[cfg(test)]
mod tests;
