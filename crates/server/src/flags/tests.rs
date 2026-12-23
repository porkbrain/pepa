use pepa_lifecycle::Intake;
use pepa_primitives::Freeze;

use super::IntakeFlags;

#[test]
fn starts_rejecting_with_retry_and_unfrozen() {
    let flags = IntakeFlags::default();
    assert_eq!(flags.intake(), Intake::RejectRetry);
    assert_eq!(flags.freeze(), Freeze::Unfrozen);
}

#[test]
fn intake_and_freeze_round_trip_independently() {
    let flags = IntakeFlags::new();
    for intake in [Intake::Accept, Intake::RejectFrozen, Intake::RejectRetry] {
        flags.set_intake(intake);
        assert_eq!(flags.intake(), intake);
        assert_eq!(flags.freeze(), Freeze::Unfrozen);
    }
    flags.set_freeze(Freeze::Frozen);
    assert_eq!(flags.freeze(), Freeze::Frozen);
    assert_eq!(flags.intake(), Intake::RejectRetry);
    flags.set_intake(Intake::Accept);
    assert_eq!(flags.intake(), Intake::Accept);
    assert_eq!(flags.freeze(), Freeze::Frozen);
    flags.set_freeze(Freeze::Unfrozen);
    assert_eq!(flags.freeze(), Freeze::Unfrozen);
}
