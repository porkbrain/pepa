use std::collections::BTreeMap;
use std::sync::Arc;

use pepa_primitives::{Bytes, CallerId};

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TestShared {
    Service,
    Summary,
    Roster,
}

impl SharedPushKey for TestShared {
    const ALL: &'static [Self] = &[Self::Service, Self::Summary, Self::Roster];
    const SERVICE: Self = Self::Service;

    fn label(self) -> &'static str {
        match self {
            Self::Service => "service",
            Self::Summary => "summary",
            Self::Roster => "roster",
        }
    }

    fn order(self) -> WireOrder {
        match self {
            Self::Service => WireOrder::BeforeProjections,
            Self::Summary | Self::Roster => WireOrder::AfterProjections,
        }
    }
}

impl SharedPush<TestShared> for ServiceView {
    const KIND: TestShared = TestShared::Service;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TestPart {
    Withdrawn(u32),
    Item(u32),
    Profile,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TestKind {
    Withdrawn,
    Item,
    Profile,
}

impl ProjectionPartKey for TestPart {
    type Kind = TestKind;

    fn kind(self) -> Self::Kind {
        match self {
            Self::Withdrawn(_) => TestKind::Withdrawn,
            Self::Item(_) => TestKind::Item,
            Self::Profile => TestKind::Profile,
        }
    }

    fn label(kind: Self::Kind) -> &'static str {
        match kind {
            TestKind::Withdrawn => "withdrawn",
            TestKind::Item => "item",
            TestKind::Profile => "profile",
        }
    }

    fn is_withdrawal(self) -> bool {
        matches!(self, Self::Withdrawn(_))
    }

    fn withdrawn_by(self, withdrawal: Self) -> bool {
        matches!((self, withdrawal), (Self::Item(a), Self::Withdrawn(b)) if a == b)
    }
}

#[tokio::test(start_paused = true)]
async fn a_connection_waiting_for_a_push_ends_once_the_channels_are_dropped() {
    let channels = PushChannels::<TestShared, TestPart>::new();
    let caller = CallerId::from(1);
    let mut pushes = channels.subscribe(caller);
    channels.prime_waiting(caller);
    drop(channels);
    assert_eq!(pushes.next().await.expect_err("server gone"), ServerGone);
}

#[test]
fn record_pushed_ignores_stale_shared_sequences_and_smaller_part_sizes() {
    let channels = PushChannels::<TestShared, TestPart>::new();
    let caller = CallerId::from(1);
    let mut sub_a = channels.subscribe(caller);
    let mut sub_b = channels.subscribe(caller);
    channels.prime_waiting(caller);

    channels.push_shared_kind(TestShared::Summary, WireMessage::from("older".to_owned()));
    let Push::Shared(_, older) = &sub_a.drain_ready().expect("older")[0] else {
        panic!("expected shared");
    };
    let older_seq = older.seq;

    channels.push_shared_kind(TestShared::Summary, WireMessage::from("newer".to_owned()));
    let Push::Shared(_, newer) = &sub_b.drain_ready().expect("newer")[0] else {
        panic!("expected shared");
    };
    let newer_seq = newer.seq;
    assert!(
        newer_seq > older_seq,
        "{newer_seq:?} was stamped after {older_seq:?}"
    );

    let mut recorded = BTreeMap::new();
    channels.record_pushed(
        PushedKind::Shared(TestShared::Summary, newer_seq),
        Bytes::new(100),
        |k, b| {
            recorded.insert(k, b);
        },
    );
    channels.record_pushed(
        PushedKind::Shared(TestShared::Summary, older_seq),
        Bytes::new(500),
        |k, b| {
            recorded.insert(k, b);
        },
    );
    assert_eq!(recorded.get("summary"), Some(&Bytes::new(100)));

    channels.record_pushed(PushedKind::Part("item"), Bytes::new(300), |k, b| {
        recorded.insert(k, b);
    });
    channels.record_pushed(PushedKind::Part("item"), Bytes::new(120), |k, b| {
        recorded.insert(k, b);
    });
    assert_eq!(recorded.get("item"), Some(&Bytes::new(300)));
}

#[test]
fn empty_prime_delivers_first_withdrawal_before_readded_part_regardless_of_key_order() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum ReverseOrderPart {
        Item(u32),
        /// Intentionally sorts AFTER `Item` in `Ord`, to verify withdrawals
        /// still drain ahead of live parts on the wire.
        Withdrawn(u32),
    }

    impl ProjectionPartKey for ReverseOrderPart {
        type Kind = TestKind;

        fn kind(self) -> Self::Kind {
            match self {
                Self::Item(_) => TestKind::Item,
                Self::Withdrawn(_) => TestKind::Withdrawn,
            }
        }

        fn label(kind: Self::Kind) -> &'static str {
            TestPart::label(kind)
        }

        fn is_withdrawal(self) -> bool {
            matches!(self, Self::Withdrawn(_))
        }

        fn withdrawn_by(self, withdrawal: Self) -> bool {
            matches!((self, withdrawal), (Self::Item(a), Self::Withdrawn(b)) if a == b)
        }
    }

    let channels = PushChannels::<TestShared, ReverseOrderPart>::new();
    let caller = CallerId::from(7);
    let mut live = channels.subscribe(caller);

    // Prime with zero initial projection parts (`outbox.latest == 0`).
    let online = channels.online_outboxes();
    channels.push_for_online(&online, [], [caller]);
    assert!(live.drain_ready().expect("primed").is_empty());

    // First withdrawal after an empty prime, followed by re-adding `Item(1)`
    // before `live` drains, must deliver the withdrawal ahead of `Item(1)`
    // despite `ReverseOrderPart`'s `Ord`.
    channels.push_for_online(
        &online,
        [Projected::from_text(
            caller,
            ReverseOrderPart::Withdrawn(1),
            "gone-1".into(),
        )],
        [],
    );
    channels.push_for_online(
        &online,
        [
            Projected::from_text(caller, ReverseOrderPart::Item(1), "item-1-back".into()),
            Projected::from_text(caller, ReverseOrderPart::Item(2), "item-2".into()),
        ],
        [],
    );
    let drained = live.drain_ready().expect("drained");
    let kinds_and_texts: Vec<_> = drained
        .iter()
        .map(|push| match push {
            Push::Projection(kind, msg) => (*kind, msg.text().as_str()),
            Push::Shared(_, _) => panic!("unexpected shared push"),
        })
        .collect();
    assert_eq!(
        kinds_and_texts,
        [
            (TestKind::Withdrawn, "gone-1"),
            (TestKind::Item, "item-1-back"),
            (TestKind::Item, "item-2"),
        ]
    );

    // A newcomer subscribing now sees only the live parts, not the past withdrawal.
    let mut newcomer = channels.subscribe(caller);
    let newcomer_drained = newcomer.drain_ready().expect("newcomer");
    let newcomer_texts: Vec<_> = newcomer_drained
        .iter()
        .map(|push| match push {
            Push::Projection(kind, msg) => (*kind, msg.text().as_str()),
            Push::Shared(_, _) => panic!("unexpected shared push"),
        })
        .collect();
    assert_eq!(
        newcomer_texts,
        [(TestKind::Item, "item-1-back"), (TestKind::Item, "item-2")]
    );
}

/// A connection looks at one slot after another, and a push may land between
/// two looks. It asks each kind's [`SharedPushKey::order`] between them, so a
/// kind whose `order` runs the test's code pushes exactly there, on the
/// connection's own thread, with no race to win.
mod between_looks {
    use std::cell::RefCell;

    use super::*;

    type Hook = Box<dyn FnMut()>;

    thread_local! {
        /// A key is plain data and `order` takes nothing else, so the hook
        /// waits here; each test runs on a thread of its own.
        static ON_ORDER: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum Hooked {
        Service,
        First,
        Second,
    }

    impl SharedPushKey for Hooked {
        const ALL: &'static [Self] = &[Self::Service, Self::First, Self::Second];
        const SERVICE: Self = Self::Service;

        fn label(self) -> &'static str {
            "hooked"
        }

        fn order(self) -> WireOrder {
            // Taken out while it runs, as its pushes ask the order too.
            let hook = ON_ORDER.with_borrow_mut(Option::take);
            if let Some(mut hook) = hook {
                hook();
                ON_ORDER.with_borrow_mut(|slot| *slot = Some(hook));
            }
            match self {
                Self::Service => WireOrder::BeforeProjections,
                Self::First | Self::Second => WireOrder::AfterProjections,
            }
        }
    }

    /// The times a connection asks an order as it looks for pushes twice,
    /// with room to spare.
    const TIMES_ASKED: usize = 6;

    #[test]
    fn a_later_kind_never_goes_out_without_the_earlier_one_pushed_before_it() {
        for pushed_at in 0..TIMES_ASKED {
            let channels = Arc::new(PushChannels::<Hooked, TestPart>::new());
            let caller = CallerId::from(1);
            let mut pushes = channels.subscribe(caller);
            channels.prime_waiting(caller);
            let pushing = Arc::clone(&channels);
            let mut asked = 0;
            let hook: Hook = Box::new(move || {
                if asked == pushed_at {
                    pushing.push_shared_kind(Hooked::First, "first".to_owned().into());
                    pushing.push_shared_kind(Hooked::Second, "second".to_owned().into());
                }
                asked += 1;
            });
            ON_ORDER.with_borrow_mut(|slot| *slot = Some(hook));
            let mut written = Vec::new();
            for _ in 0..2 {
                for push in pushes.drain_ready().expect("open channels") {
                    let Push::Shared(kind, _) = push else {
                        panic!("a part nobody pushed");
                    };
                    written.push(kind);
                }
            }
            ON_ORDER.with_borrow_mut(Option::take);
            assert_eq!(
                written,
                [Hooked::First, Hooked::Second],
                "pushed as the order was asked for time {pushed_at}"
            );
        }
    }
}
