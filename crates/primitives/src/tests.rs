use std::os::unix::process::ExitStatusExt;
use std::process::Command;

use rustix::process::{DumpableBehavior, set_dumpable_behavior};

use super::*;

const PANICKING_CHILD_ENV: &str = "PRIMITIVES_TEST_PANICKING_CHILD";
const SIGABRT: i32 = 6;

#[test]
fn timestamps_stop_at_what_sqlite_can_store() {
    assert_eq!(Timestamp::since_unix_epoch(Duration::MAX), Timestamp::MAX);
    assert_eq!(Timestamp::MAX.get(), MAX_STORED);
    assert_eq!(Timestamp::MAX.saturating_add(Duration::MAX), Timestamp::MAX);
    assert_eq!(
        Timestamp::since_unix_epoch(Duration::from_secs(10))
            .saturating_sub(Duration::from_secs(3))
            .as_since_unix_epoch(),
        Duration::from_secs(7)
    );
    assert!(serde_json::from_str::<Timestamp>(&(MAX_STORED + 1).to_string()).is_err());
}

#[test]
fn a_caller_id_fits_in_sqlite() {
    assert_eq!(CallerId::new(MAX_STORED), Some(CallerId::MAX));
    assert_eq!(CallerId::new(MAX_STORED + 1), None);
    assert_eq!(u64::from(CallerId::from(7_u32)), 7);
    assert_eq!(CallerId::from(7_u32).get(), 7);
    assert!(serde_json::from_str::<CallerId>(&u64::MAX.to_string()).is_err());
}

#[test]
fn a_caller_id_has_one_spelling() {
    assert_eq!("7".parse(), Ok(CallerId::from(7)));
    assert_eq!(MAX_STORED.to_string().parse(), Ok(CallerId::MAX));
    for other in ["+7", "07", " 7", "7 ", "", "-1", "9223372036854775808"] {
        assert_eq!(other.parse::<CallerId>(), Err(OutOfRange), "{other:?}");
    }
}

#[test]
fn a_change_seq_fits_in_sqlite() {
    assert_eq!(ChangeSeq::ZERO.get(), 0);
    assert_eq!(ChangeSeq::new(MAX_STORED), Some(ChangeSeq::MAX));
    assert_eq!(ChangeSeq::new(MAX_STORED + 1), None);
    let seq = ChangeSeq::try_from(42_u64).expect("in range");
    assert_eq!(u64::from(seq), 42);
    assert_eq!(seq.to_string(), "42");
}

#[test]
fn a_seq_counts_entries_and_never_negative_ones() {
    let at = Seq::new(40);
    let two = Entries::new(2);
    assert_eq!(at.advance(two), Seq::new(42));
    assert_eq!(at.next(), at.advance(Entries::new(1)));
    assert_eq!(at.advance(two).since(at), two);
    assert_eq!(at.since(at.advance(two)), Entries::new(0));
    assert_eq!(Seq::ZERO.since(Seq::ZERO), Entries::new(0));
}

#[test]
#[should_panic(expected = "seq overflow")]
fn advancing_a_seq_past_u64_max_panics() {
    let _ = Seq::new(u64::MAX).next();
}

#[test]
#[should_panic(expected = "epoch overflow")]
fn advancing_an_epoch_past_u64_max_panics() {
    let _ = Epoch::new(u64::MAX).next();
}

#[test]
fn seqs_and_epochs_read_as_their_numbers() {
    assert_eq!(Seq::new(7).to_string(), "7");
    assert_eq!(u64::from(Seq::new(7)), Seq::new(7).get());
    assert_eq!(Epoch::ZERO.next().to_string(), "1");
    assert_eq!(u64::from(Epoch::new(3)), Epoch::new(3).get());
    assert_eq!(
        serde_json::to_string(&Seq::new(7)).ok(),
        Some("7".to_owned())
    );
}

#[test]
#[should_panic(expected = "a limit of zero")]
fn a_zero_limit_is_refused() {
    let _ = Limit::new(0);
}

#[test]
fn only_a_version_7_uuid_is_a_key() {
    let key: [u8; 16] = IdempotencyKey::v7(Timestamp(5), [0xab; 10]).into();
    assert!(IdempotencyKey::try_from(key).is_ok());
    let mut v4 = key;
    v4[6] = 0x4b;
    assert_eq!(
        IdempotencyKey::try_from(v4)
            .expect_err("not v7")
            .to_string(),
        "not a version 7 UUID"
    );
    let mut other_variant = key;
    other_variant[8] = 0xcb;
    assert!(IdempotencyKey::try_from(other_variant).is_err());
    assert_eq!(OutOfRange.to_string(), "out of range");
}

#[test]
fn a_key_carries_its_time() {
    let at = Timestamp::since_unix_epoch(Duration::from_hours(500_000));
    let key = IdempotencyKey::v7(at, [7; 10]);
    assert_eq!(key.created(), at);
    assert_ne!(key, IdempotencyKey::v7(at, [8; 10]));
}

#[test]
fn a_key_created_after_its_latest_time_carries_the_latest() {
    for at in [IdempotencyKey::LATEST, Timestamp(1 << 48), Timestamp::MAX] {
        assert_eq!(
            IdempotencyKey::v7(at, [7; 10]).created(),
            IdempotencyKey::LATEST
        );
    }
}

#[test]
fn a_token_never_shows_in_debug_output() {
    let token = Token::new("secret.claims.signature".to_owned());
    assert_eq!(token.as_str(), "secret.claims.signature");
    assert_eq!(format!("{token:?}"), "Token(..)");
    assert_eq!(
        serde_json::to_string(&token).expect("serializes"),
        r#""secret.claims.signature""#
    );
}

#[test]
fn shows_sizes_in_megabytes() {
    assert_eq!(Bytes::new(6_140_000).to_string(), "6.1 MB");
    assert_eq!(Bytes::new(0).to_string(), "0.0 MB");
}

#[test]
fn a_rate_takes_its_size_a_second() {
    let rate = BytesPerSecond::new(32 * 1024);
    assert_eq!(rate.get(), 32 * 1024);
    assert_eq!(rate.time_for(Bytes::new(32 * 1024)), Duration::from_secs(1));
    assert_eq!(
        rate.time_for(Bytes::new(16 * 1024)),
        Duration::from_millis(500)
    );
    assert_eq!(rate.time_for(Bytes::new(0)), Duration::ZERO);
    // Large byte counts must not prematurely saturate at `u64::MAX / 1000`.
    let gigabit = BytesPerSecond::new(1_000_000_000);
    assert_eq!(
        gigabit.time_for(Bytes::new(u64::MAX)),
        Duration::from_millis(u64::MAX / 1_000_000)
    );
}

#[test]
#[should_panic(expected = "a rate of zero bytes a second")]
fn a_zero_byte_rate_is_refused() {
    let _ = BytesPerSecond::new(0);
}

#[test]
fn byte_arithmetic_saturates() {
    let mut sum = [Bytes::new(3), Bytes::new(5)].into_iter().sum::<Bytes>();
    sum += Bytes::new(2);
    assert_eq!(sum.get(), 10);
    assert_eq!(sum.as_usize(), 10);
    assert_eq!(Bytes::new(u64::MAX) + Bytes::new(1), Bytes::new(u64::MAX));
    assert_eq!(Bytes::new(4).saturating_sub(Bytes::new(10)), Bytes::ZERO);
}

#[test]
fn a_freeze_reads_as_serde_names_it() {
    for freeze in [Freeze::Unfrozen, Freeze::Frozen] {
        assert_eq!(
            serde_json::to_string(&freeze).ok(),
            Some(format!("\"{}\"", freeze.as_str()))
        );
    }
}

#[test]
fn a_u53_holds_exactly_what_a_browser_reads_exactly() {
    assert_eq!(U53::new(9_007_199_254_740_991), Some(U53::MAX));
    assert_eq!(U53::new(9_007_199_254_740_992), None);
    assert_eq!(U53::MAX.saturating_add(U53::from(1)), U53::MAX);
    assert_eq!(U53::saturating(u64::MAX), U53::MAX);
    assert_eq!(U53::saturating(7), U53::from(7));
}

#[test]
fn a_u53_reads_and_writes_as_a_number() {
    assert_eq!(serde_json::to_string(&U53::from(7)).expect("writes"), "7");
    assert_eq!(
        serde_json::from_str::<U53>("7").expect("reads"),
        U53::from(7)
    );
    assert!(serde_json::from_str::<U53>("9007199254740992").is_err());
}

#[test]
fn a_u53_converts_from_a_usize_and_describes_its_range() {
    assert_eq!(U53::try_from(7_usize), Ok(U53::from(7)));
    let too_large = U53::try_from(usize::MAX).map_err(|e| e.to_string());
    assert_eq!(too_large, Err("larger than 2^53 - 1".to_owned()));
    let schema = schemars::schema_for!(U53);
    assert_eq!(
        schema.get("maximum"),
        Some(&serde_json::json!(9_007_199_254_740_991_u64))
    );
}

#[test]
fn a_panic_on_another_thread_is_printed_and_aborts_the_process() {
    if std::env::var_os(PANICKING_CHILD_ENV).is_some() {
        // A core dump would start the host's crash handler on every run.
        set_dumpable_behavior(DumpableBehavior::NotDumpable).expect("no core dump");
        abort_on_panic();
        let joined = std::thread::spawn(|| panic!("a lost thread")).join();
        assert!(joined.is_err());
        return;
    }

    let output = Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "tests::a_panic_on_another_thread_is_printed_and_aborts_the_process",
            // A captured message would be lost with the process.
            "--nocapture",
        ])
        .env(PANICKING_CHILD_ENV, "set")
        .output()
        .expect("run child test");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.signal(),
        Some(SIGABRT),
        "{}: {stderr}",
        output.status
    );
    assert!(stderr.contains("a lost thread"), "{stderr}");
}
