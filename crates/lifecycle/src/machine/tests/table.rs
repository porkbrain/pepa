use super::*;

#[test]
fn samples_cover_every_state_and_input() {
    let states: BTreeSet<StateKind> = sample_states().iter().map(LifecycleState::kind).collect();
    assert_eq!(states.len(), StateKind::ALL.len());
    let inputs: BTreeSet<InputKind> = sample_inputs().iter().map(Input::kind).collect();
    assert_eq!(inputs.len(), InputKind::ALL.len());
}

fn transition(state: &S, input: &Input, after: &S) -> Transition {
    Transition {
        from: state.kind(),
        input: input.kind(),
        to: after.kind(),
    }
}

#[test]
fn every_input_in_every_state_follows_a_listed_edge_or_does_nothing() {
    let inputs = sample_inputs();
    for state in sample_states() {
        for input in &inputs {
            let mut lifecycle = machine(state.clone());
            let effects = lifecycle.step(input.clone());
            let after = lifecycle.state();
            if *after == state && effects.is_empty() {
                continue;
            }
            assert!(
                is_listed(transition(&state, input, after)),
                "unlisted edge: {state:?} --{input:?}--> {after:?} with {effects:?}",
            );
        }
    }
}

#[test]
fn terminal_states_ignore_everything() {
    let inputs = sample_inputs();
    for state in sample_states() {
        if !matches!(state, S::Exited { .. } | S::Failed { .. }) {
            continue;
        }
        for input in &inputs {
            let mut lifecycle = machine(state.clone());
            assert_eq!(lifecycle.step(input.clone()), [] as [Effect; 0]);
            assert_eq!(*lifecycle.state(), state);
        }
    }
}

/// And every way into a terminal state exits.
#[test]
fn exit_is_the_last_effect_exactly_when_the_state_becomes_terminal() {
    let inputs = sample_inputs();
    for state in sample_states() {
        for input in &inputs {
            let mut lifecycle = machine(state.clone());
            let effects = lifecycle.step(input.clone());
            let exits = effects
                .iter()
                .filter(|e| matches!(e, Effect::Exit(_)))
                .count();
            let terminal = matches!(lifecycle.state(), S::Exited { .. } | S::Failed { .. });
            let entered = terminal && *lifecycle.state() != state;
            assert_eq!(
                exits,
                usize::from(entered),
                "{state:?} --{input:?}--> {effects:?}"
            );
            if entered {
                let code = match *lifecycle.state() {
                    S::Exited { code } => code,
                    S::Failed { reason } => reason.exit_code(),
                    _ => unreachable!(),
                };
                assert_eq!(effects.last(), Some(&Effect::Exit(code)));
            }
        }
    }
}

#[test]
fn stale_timers_are_ignored() {
    for state in sample_states() {
        let mut lifecycle = machine(state.clone());
        assert_eq!(lifecycle.step(Input::TimerFired(OTHER)), [] as [Effect; 0]);
        assert_eq!(*lifecycle.state(), state);
    }
}

#[test]
fn table_has_no_duplicate_edges_or_mermaid_delimiters() {
    for (i, a) in TRANSITIONS.iter().enumerate() {
        assert!(
            !a.note.contains([':', ';']),
            "Mermaid stateDiagram-v2 breaks on `:` and `;` in edge note {:?}",
            a.note
        );
        for b in &TRANSITIONS[i + 1..] {
            assert_ne!(a.transition(), b.transition(), "duplicate edge {a:?}");
        }
    }
}

#[test]
fn generated_doc_is_up_to_date() {
    let path = crate::package_directory().join("../../docs/generated/lifecycle.md");
    let committed = std::fs::read_to_string(path).unwrap_or_default();
    assert!(
        committed == crate::generated_doc(),
        "docs/generated/lifecycle.md is out of date; run `just gen`"
    );
}

#[test]
fn each_timer_runs_for_its_own_timeout() {
    let timeouts = Timeouts {
        successor_ready: Duration::from_secs(10),
        following: Duration::from_secs(8),
        standby: Duration::from_secs(2),
        draining: Duration::from_secs(3),
        persisting: Duration::from_secs(4),
        awaiting_successor: Duration::from_secs(5),
        exiting: Duration::from_secs(6),
    };
    let settings = Settings {
        snapshot_every: Duration::from_secs(7),
        follow_timeout: None,
    };
    let mut lifecycle = Lifecycle {
        timeouts,
        settings,
        ..machine(S::Failed {
            reason: FailReason::Config,
        })
    };
    let expected = [
        (TimerKind::SuccessorReady, 10),
        (TimerKind::Following, 8),
        (TimerKind::Standby, 2),
        (TimerKind::Draining, 3),
        (TimerKind::Persisting, 4),
        (TimerKind::AwaitingSuccessor, 5),
        (TimerKind::Exiting, 6),
        (TimerKind::Snapshot, 7),
    ];
    for (kind, secs) in expected {
        let mut fx = Vec::new();
        let id = lifecycle.start_timer(kind, &mut fx);
        assert_eq!(
            fx,
            [Effect::StartTimer {
                id,
                kind,
                after: Duration::from_secs(secs)
            }]
        );
    }

    lifecycle.settings.follow_timeout = Some(Duration::from_secs(9));
    let mut fx = Vec::new();
    let id = lifecycle.start_timer(TimerKind::Following, &mut fx);
    assert_eq!(
        fx,
        [Effect::StartTimer {
            id,
            kind: TimerKind::Following,
            after: Duration::from_secs(9),
        }]
    );

    lifecycle.settings.follow_timeout = Some(Duration::from_secs(15));
    let mut fx = Vec::new();
    let id = lifecycle.start_timer(TimerKind::Following, &mut fx);
    assert_eq!(
        fx,
        [Effect::StartTimer {
            id,
            kind: TimerKind::Following,
            after: Duration::from_millis(9_999),
        }]
    );
}
