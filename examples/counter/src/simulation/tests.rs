use std::collections::BTreeSet;

use pepa_lifecycle::TRANSITIONS;
use proptest::prelude::*;

use super::actions::{Choice, choice};
use super::run;
use super::scripts::{ScriptedRun, scripted_runs};

proptest! {
    #[test]
    fn never_two_writers_and_always_settles_with_one_owner(
        choices in proptest::collection::vec(choice(), 0..400)
    ) {
        let _ = run(&choices);
    }
}

/// `SplitMix64`, for reproducible choices without extra dependencies.
fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[test]
fn each_script_reaches_its_edge() {
    for ScriptedRun { edge, model } in scripted_runs() {
        assert!(model.edges().contains(&edge), "its script missed {edge:?}");
    }
}

#[test]
fn scripted_and_random_runs_reach_every_edge_in_the_table() {
    let mut reached: BTreeSet<_> = scripted_runs()
        .iter()
        .flat_map(|run| run.model.edges().iter().copied())
        .collect();
    let mut seed = 1;
    let mut missing: Vec<_> = TRANSITIONS.iter().collect();
    for _ in 0..4000 {
        let len = splitmix(&mut seed) % 400;
        let choices: Vec<Choice> = (0..len)
            .map(|_| Choice::from_random(splitmix(&mut seed).to_le_bytes()))
            .collect();
        reached.extend(run(&choices).edges().iter().copied());
        missing.retain(|e| !reached.contains(&e.transition()));
        if missing.is_empty() {
            break;
        }
    }
    assert!(missing.is_empty(), "never reached: {missing:#?}");
}
