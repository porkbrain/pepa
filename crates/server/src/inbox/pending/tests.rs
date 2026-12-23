use std::sync::Arc;

use pepa_lifecycle::Seq;
use pepa_primitives::CallerId;
use pepa_runtime::{PendingFactsAt, SettledCopy};
use pepa_store::{FactNumber, Heads};

use super::{Handed, PendingFacts};

fn fact(n: u8) -> pepa_store::Fact {
    pepa_store::Fact {
        caller_id: CallerId::from(1_u32),
        data: vec![n],
    }
}

fn at(follows: u64, copy: u64, facts: &[pepa_store::Fact]) -> PendingFactsAt<'_> {
    PendingFactsAt {
        follows: Seq::new(follows),
        copy: SettledCopy::nth(copy),
        facts,
    }
}

fn heads(log: u64, facts: u64) -> Heads {
    Heads {
        log: Seq::new(log),
        facts: FactNumber::new(facts),
    }
}

/// The facts as the inbox would number them after `heads`.
fn numbered(pending: &PendingFacts, heads: Heads) -> Option<Vec<(u64, pepa_store::Fact)>> {
    pending.numbered(heads).map(|facts| {
        facts
            .map(|(number, fact)| (number.get(), fact.clone()))
            .collect()
    })
}

#[test]
fn nothing_is_handed_over_again_until_the_pending_facts_change() {
    let mut handed = Handed::default();
    assert!(
        handed.changed(at(0, 0, &[])).is_none(),
        "none from the start"
    );
    let facts = [fact(1), fact(2)];
    assert!(handed.changed(at(3, 1, &facts)).is_some());
    assert!(handed.changed(at(3, 1, &facts)).is_none());
}

#[test]
fn facts_a_copy_adds_are_handed_over_sharing_those_handed_before() {
    let mut handed = Handed::default();
    let facts = [fact(1), fact(2), fact(3)];
    let first = handed.changed(at(3, 1, &facts[..1])).expect("handed");
    let second = handed.changed(at(3, 1, &facts)).expect("handed");
    assert!(Arc::ptr_eq(&first.chunks[0], &second.chunks[0]));
    assert_eq!(
        numbered(&second, heads(3, 10)),
        Some(vec![(11, fact(1)), (12, fact(2)), (13, fact(3))])
    );
}

#[test]
fn none_pending_after_some_is_handed_over_but_not_after_none() {
    let mut handed = Handed::default();
    let facts = [fact(1)];
    let _ = handed.changed(at(3, 1, &facts));
    let none = handed.changed(at(4, 1, &[])).expect("a change");
    assert_eq!(numbered(&none, heads(4, 1)), Some(Vec::new()));
    assert!(handed.changed(at(5, 1, &[])).is_none());
}

#[test]
fn another_copy_s_facts_replace_those_handed_though_as_many() {
    let mut handed = Handed::default();
    let _ = handed.changed(at(3, 1, &[fact(1)]));
    let other = handed.changed(at(3, 2, &[fact(2)])).expect("another copy");
    assert_eq!(numbered(&other, heads(3, 0)), Some(vec![(1, fact(2))]));
}

#[test]
fn facts_handed_over_are_numbered_only_while_the_entry_they_follow_is_the_head() {
    let mut handed = Handed::default();
    let pending = handed.changed(at(3, 1, &[fact(1)])).expect("handed");
    assert_eq!(numbered(&pending, heads(3, 7)), Some(vec![(8, fact(1))]));
    assert_eq!(numbered(&pending, heads(4, 8)), None, "stored by entry 4");
}
