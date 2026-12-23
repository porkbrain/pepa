use pepa_store::FactNumber;

use super::{InboxFrame, InboxReceiver, InboxSlot, TooSlow};
use crate::conf::MAX_PENDING_INBOX_MARKS;
use crate::ws::WireMessage;

#[tokio::test]
async fn newer_snapshot_preserves_queued_marks_with_updated_summary_and_caps_pending_marks() {
    let slot = InboxSlot::<u32, u64>::new();
    let receiver = InboxReceiver::new(std::sync::Arc::clone(&slot));

    slot.push_mark(1, 5).expect("mark 1");
    slot.push_snapshot(FactNumber::new(10), WireMessage::from("snap".to_owned()), 2);

    let frames = receiver.next().await;
    assert_eq!(frames.len(), 2);
    assert!(matches!(
        &frames[0],
        InboxFrame::Snapshot { through, .. } if *through == FactNumber::new(10)
    ));
    match &frames[1] {
        InboxFrame::Marks(pending) => {
            assert_eq!(pending.marks, [1]);
            assert_eq!(pending.summary, 2);
        }
        InboxFrame::Snapshot { .. } => panic!("expected queued marks"),
    }

    for i in 0..MAX_PENDING_INBOX_MARKS.get() {
        slot.push_mark(u32::try_from(i).expect("fits"), 0)
            .expect("within cap");
    }
    assert_eq!(slot.push_mark(999, 0), Err(TooSlow));
}
