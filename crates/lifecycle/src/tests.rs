use super::*;

/// `value` displays and serializes as `hex`, and reads back from it.
fn assert_reads_as_hex<T>(value: &T, hex: &str)
where
    T: fmt::Display + fmt::Debug + PartialEq + Serialize + serde::de::DeserializeOwned,
{
    assert_eq!(value.to_string(), hex);
    let encoded = serde_json::to_string(value).expect("serialize");
    assert_eq!(encoded, format!("\"{hex}\""));
    let decoded: T = serde_json::from_str(&encoded).expect("deserialize");
    assert_eq!(decoded, *value);
}

fn assert_refuses<T: fmt::Debug + serde::de::DeserializeOwned>(json: &str) {
    let decoded = serde_json::from_str::<T>(json);
    assert!(decoded.is_err(), "{json} read as {decoded:?}");
}

#[test]
fn snapshot_hashes_format_and_serialize_as_64_lowercase_hex_characters() {
    let mut raw = [0_u8; 32];
    for (i, slot) in raw.iter_mut().enumerate() {
        *slot = u8::try_from(i * 7 + 10).expect("byte");
    }
    let hash = SnapshotHash::new(raw);
    assert_eq!(hash.as_bytes(), &raw);
    let hex = "0a11181f262d343b424950575e656c737a81888f969da4abb2b9c0c7ced5dce3";
    assert_reads_as_hex(&hash, hex);

    for invalid in [
        "\"\"",
        "\"0123\"",
        &format!("\"{}\"", hex.to_ascii_uppercase()),
        &format!("\"{}g\"", &hex[..63]),
        "123",
    ] {
        assert_refuses::<SnapshotHash>(invalid);
    }
}

#[test]
fn room_handover_formats_and_serializes_as_even_length_lowercase_hex() {
    for (bytes, hex) in [(&[] as &[u8], ""), (&[0x00, 0x0f, 0xa5, 0xff], "000fa5ff")] {
        let rooms = RoomHandover::new(bytes);
        assert_eq!(rooms.as_bytes(), bytes);
        assert_reads_as_hex(&rooms, hex);
    }

    for invalid in ["\"0\"", "\"00f\"", "\"00FF\"", "\"00ag\"", "123"] {
        assert_refuses::<RoomHandover>(invalid);
    }
}

#[test]
fn fallback_reasons_format_as_snake_case_labels() {
    for (reason, label) in [
        (FallbackReason::FingerprintMismatch, "fingerprint_mismatch"),
        (FallbackReason::ReplayFailed, "replay_failed"),
        (FallbackReason::FellBehind, "fell_behind"),
        (FallbackReason::FollowTimeout, "follow_timeout"),
    ] {
        assert_eq!(reason.as_str(), label);
        assert_eq!(reason.to_string(), label);
    }
}
