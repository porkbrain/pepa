use pepa_lifecycle::{Epoch, RoomHandover, Seq, SnapshotHash};
use proptest::prelude::*;

use super::*;

fn decode<M: Message>(bytes: &[u8]) -> Result<Vec<M>, Error> {
    let received = Decoder::default().receive(bytes);
    match received.error {
        Some(e) => Err(e),
        None => Ok(received.messages),
    }
}

/// `message` is encoded as `expected` and decoded back after a hello.
fn assert_line<M: Message + PartialEq>(message: M, expected: &str) {
    let encoded = encode(message.clone());
    assert_eq!(
        String::from_utf8(encoded.clone()).expect("utf-8"),
        format!("{expected}\n")
    );
    let mut bytes = hello();
    bytes.extend(encoded);
    assert_eq!(decode::<M>(&bytes), Ok(vec![message]), "{expected}");
}

#[test]
fn the_hello_names_the_current_version() {
    assert_eq!(
        String::from_utf8(hello()).expect("utf-8"),
        "{\"hello\":3}\n"
    );
}

/// Older binaries must keep understanding these exact lines.
#[test]
fn version_one_lines_never_change() {
    let claim = Claim {
        epoch: Epoch::new(7),
        log_head: Seq::new(1520),
    };
    assert_line(
        FromPredecessor::SnapshotAt { claim, rooms: None },
        r#"{"snapshot_at":{"epoch":7,"seq":1520}}"#,
    );
    assert_line(FromPredecessor::Abort, r#"{"abort":{}}"#);
    assert_line(FromSuccessor::Ready, r#"{"ready":{}}"#);
    assert_line(FromSuccessor::TookOver, r#"{"took_over":{}}"#);
    assert_line(FromSuccessor::Abort, r#"{"abort":{}}"#);
}

#[test]
fn version_two_lines_never_change() {
    let claim = Claim {
        epoch: Epoch::new(7),
        log_head: Seq::new(1520),
    };
    assert_line(
        FromPredecessor::SwitchAt { claim, rooms: None },
        r#"{"switch_at":{"epoch":7,"seq":1520}}"#,
    );
    assert_line(FromSuccessor::ReadyToSwitch, r#"{"ready_to_switch":{}}"#);
}

#[test]
fn version_three_lines_never_change() {
    let sha256 = SnapshotHash::new([0x5a; 32]);
    assert_line(
        FromPredecessor::Fingerprint {
            seq: Seq::new(1520),
            sha256,
        },
        &format!(r#"{{"fingerprint":{{"seq":1520,"sha256":"{sha256}"}}}}"#),
    );
    assert_line(FromSuccessor::AskFingerprint, r#"{"ask_fingerprint":{}}"#);
}

#[test]
fn snapshot_and_switch_lines_encode_room_handover_as_compact_hex() {
    let claim = Claim {
        epoch: Epoch::new(7),
        log_head: Seq::new(1520),
    };
    let rooms = Some(RoomHandover::new(vec![0x01, 0x23, 0xab, 0xef]));
    assert_line(
        FromPredecessor::SnapshotAt {
            claim,
            rooms: rooms.clone(),
        },
        r#"{"snapshot_at":{"epoch":7,"seq":1520,"rooms":"0123abef"}}"#,
    );
    assert_line(
        FromPredecessor::SwitchAt { claim, rooms },
        r#"{"switch_at":{"epoch":7,"seq":1520,"rooms":"0123abef"}}"#,
    );
}

#[test]
fn the_lower_version_wins_and_new_fields_are_ignored() {
    let mut decoder = Decoder::default();
    let received = decoder.receive(b"{\"hello\":9}\n{\"ready\":{\"since\":3}}\n");
    assert_eq!(decoder.version(), Some(VERSION));
    assert_eq!(
        received,
        Received {
            messages: vec![FromSuccessor::Ready],
            error: None
        }
    );
}

#[test]
fn a_broken_peer_is_an_error() {
    let hello = String::from_utf8(hello()).expect("utf-8");
    let cases = [
        (r#"{"ready":{}}"#.to_owned() + "\n", Error::NoHello),
        (format!("{hello}{hello}"), Error::SecondHello),
        ("{\"hello\":0}\n".to_owned(), Error::VersionZero),
        (
            format!("{hello}{{\"snapshot_at\":{{\"epoch\":1,\"seq\":2}}}}\n"),
            Error::WrongSide,
        ),
    ];
    for (input, expected) in cases {
        assert_eq!(
            decode::<FromSuccessor>(input.as_bytes()),
            Err(expected),
            "{input}"
        );
    }
    let took_over = format!("{hello}{{\"took_over\":{{}}}}\n");
    assert_eq!(
        decode::<FromPredecessor>(took_over.as_bytes()),
        Err(Error::WrongSide)
    );
    for invalid in ["{\"resign\":{}}\n", "ready\n", "\n"] {
        let input = format!("{hello}{invalid}");
        assert!(
            matches!(
                decode::<FromSuccessor>(input.as_bytes()),
                Err(Error::Invalid(_))
            ),
            "{invalid}"
        );
    }
    let long = vec![b' '; MAX_LINE.get() + 1];
    assert_eq!(decode::<FromSuccessor>(&long), Err(Error::TooLong));

    let mut poisoned = Decoder::<FromSuccessor>::default();
    assert_eq!(poisoned.receive(&long).error, Some(Error::TooLong));
    assert_eq!(
        poisoned.receive(hello.as_bytes()),
        Received {
            messages: Vec::new(),
            error: Some(Error::Poisoned),
        }
    );
}

#[test]
fn oversized_room_handover_falls_back_to_empty_rooms_within_line_limit() {
    let claim = Claim {
        epoch: Epoch::new(4),
        log_head: Seq::new(99),
    };
    let huge = Some(RoomHandover::new(vec![0xaa; MAX_LINE.get()]));
    for (encoded, expected) in [
        (
            encode(FromPredecessor::SnapshotAt {
                claim,
                rooms: huge.clone(),
            }),
            FromPredecessor::SnapshotAt { claim, rooms: None },
        ),
        (
            encode(FromPredecessor::SwitchAt { claim, rooms: huge }),
            FromPredecessor::SwitchAt { claim, rooms: None },
        ),
    ] {
        assert!(encoded.len() <= MAX_LINE.get() + 1);
        let mut wire = hello();
        wire.extend(encoded);
        assert_eq!(decode::<FromPredecessor>(&wire), Ok(vec![expected]));
    }
}

fn optional_rooms() -> impl Strategy<Value = Option<RoomHandover>> {
    prop_oneof![
        Just(None),
        proptest::collection::vec(any::<u8>(), 0..128)
            .prop_map(|bytes| Some(RoomHandover::new(bytes))),
    ]
}

fn message() -> impl Strategy<Value = FromPredecessor> {
    prop_oneof![
        (any::<u64>(), any::<u64>(), optional_rooms()).prop_map(|(epoch, seq, rooms)| {
            FromPredecessor::SnapshotAt {
                claim: Claim {
                    epoch: Epoch::new(epoch),
                    log_head: Seq::new(seq),
                },
                rooms,
            }
        }),
        (any::<u64>(), any::<[u8; 32]>()).prop_map(|(seq, bytes)| FromPredecessor::Fingerprint {
            seq: Seq::new(seq),
            sha256: SnapshotHash::new(bytes),
        }),
        (any::<u64>(), any::<u64>(), optional_rooms()).prop_map(|(epoch, seq, rooms)| {
            FromPredecessor::SwitchAt {
                claim: Claim {
                    epoch: Epoch::new(epoch),
                    log_head: Seq::new(seq),
                },
                rooms,
            }
        }),
        Just(FromPredecessor::Abort),
    ]
}

proptest! {
    /// Also the messages before a broken line, so a predecessor learns of a
    /// takeover however the bytes arrive.
    #[test]
    fn messages_survive_any_chunking(
        messages in proptest::collection::vec(message(), 0..8),
        broken in any::<bool>(),
        cuts in proptest::collection::vec(any::<prop::sample::Index>(), 0..8),
    ) {
        let mut bytes = hello();
        for message in &messages {
            bytes.extend(encode(message.clone()));
        }
        if broken {
            bytes.extend(b"{\"resign\":{}}\n");
            bytes.extend(encode(FromPredecessor::Abort));
        }
        let mut cuts: Vec<usize> = cuts.iter().map(|i| i.index(bytes.len() + 1)).collect();
        cuts.push(0);
        cuts.push(bytes.len());
        cuts.sort_unstable();
        let mut decoder = Decoder::<FromPredecessor>::default();
        let mut received = Vec::new();
        let mut errors = 0;
        for pair in cuts.windows(2) {
            let Received { messages, error } = decoder.receive(&bytes[pair[0]..pair[1]]);
            received.extend(messages);
            if error.is_some() {
                errors += 1;
                break;
            }
        }
        prop_assert_eq!(received, messages);
        prop_assert_eq!(errors, usize::from(broken));
    }
}
