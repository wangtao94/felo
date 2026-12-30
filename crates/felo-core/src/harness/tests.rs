use super::*;
use felo_protocol::{CommittedInput, Event};

#[tokio::test]
async fn shutdown_requires_an_acknowledgement_even_after_the_actor_closes() {
    for done in [false, true] {
        let (request_tx, request_rx) = mpsc::channel(1);
        let (shutdown_done_tx, shutdown_done_rx) = watch::channel(done);
        let handle = Harness {
            request_tx,
            shutdown_done_rx,
        };
        drop(request_rx);
        drop(shutdown_done_tx);
        if done {
            handle.shutdown().await.unwrap();
            handle.shutdown().await.unwrap();
        } else {
            assert!(matches!(
                handle.shutdown().await,
                Err(CoreError::HarnessClosed)
            ));
        }
    }
}

#[test]
fn stale_events_do_not_change_the_runtime_or_reach_subscribers() {
    let session = Session {
        id: "session".into(),
        workspace_path: ".".into(),
        provider: "test".into(),
        model: "test".into(),
        created_at_ms: 0,
        updated_at_ms: 0,
    };
    let mut runtime = SessionRuntime {
        stream_epoch: 2,
        last_event_seq: 0,
        projector: SnapshotProjector::from_records(&session, &[]).unwrap(),
        queued_inputs: VecDeque::new(),
        background_tasks: Default::default(),
        task_fault: None,
        queue_paused: false,
        base_instructions: Arc::from([]),
        event_broadcast_tx: broadcast::channel(EVENT_CAPACITY).0,
    };
    let (before, mut receiver) = runtime.subscribe();
    let turn_id = TurnId::from("current");
    let mut event = EventEnvelope {
        session_id: session.id,
        turn_id: Some(turn_id.clone()),
        stream_epoch: 1,
        event_seq: 0,
        payload: Event::TurnStarted {
            inputs: vec![CommittedInput {
                input_id: None,
                item_id: "item".into(),
                source: InputSource::User,
                text: "hello".into(),
            }],
        },
    };
    runtime.publish(&turn_id, event.clone());
    assert_eq!(runtime.subscribe().0, before);
    assert_eq!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    );

    event.stream_epoch = 2;
    event.turn_id = Some("previous".into());
    runtime.publish(&turn_id, event.clone());
    assert_eq!(runtime.subscribe().0, before);
    assert_eq!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    );

    event.turn_id = Some(turn_id.clone());
    runtime.publish(&turn_id, event.clone());
    event.event_seq = 1;
    assert_eq!(receiver.try_recv(), Ok(event));
    let (after, _) = runtime.subscribe();
    assert_eq!(after.last_event_seq, 1);
    assert_eq!(after.active_turn.unwrap().id, turn_id);
}
