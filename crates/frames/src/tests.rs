use std::collections::BTreeSet;

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum CounterCommand {
    Increment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum CounterAnswer {
    Count(u32),
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum CounterPush {
    Count { value: u32 },
}

#[test]
fn generic_requests_replies_and_frames_encode_and_decode() {
    let request: Request<CounterCommand> = serde_json::from_str(
        r#"{"req_id":4,"idempotency_key":"01890a5d-ac96-774b-bcce-b302099a8057","command":"increment"}"#,
    )
    .expect("parses");
    assert_eq!(request.req_id, ReqId(U53::from(4)));
    assert_eq!(request.idempotency_key.get_version_num(), 7);
    assert_eq!(request.command, CounterCommand::Increment);

    let req_id = |n| ReqId(U53::from(n));
    assert_eq!(
        reply(req_id(4), Outcome::Ok(CounterAnswer::Count(9))).as_str(),
        r#"{"reply":{"req_id":4,"ok":{"count":9}}}"#
    );
    assert_eq!(
        reply::<CounterAnswer>(
            req_id(5),
            Outcome::Error(ErrorCode::from(Rejection::Frozen))
        )
        .as_str(),
        r#"{"reply":{"req_id":5,"error":"frozen"}}"#
    );
    assert_eq!(ErrorCode::from(Rejection::Retry), ErrorCode::Retry);
    assert_eq!(ErrorCode::from(Rejection::Expired), ErrorCode::Expired);
    assert_eq!(ErrorCode::from(Rejection::TooFast), ErrorCode::TooFast);

    let now = Timestamp::since_unix_epoch(Duration::from_millis(1_790_000_000_123));
    assert_eq!(
        Timestamp::from(UnixMillis::from(now)),
        now,
        "UnixMillis round-trips"
    );
    assert_eq!(
        welcome(WelcomeArgs {
            now,
            caller: pepa_primitives::CallerId::from(7_u32),
            extra: NoExtra {},
        })
        .into_string(),
        r#"{"welcome":{"now":1790000000123,"caller":"7"}}"#
    );
    assert_eq!(
        service(Freeze::Unfrozen).as_str(),
        r#"{"service":{"freeze":"unfrozen"}}"#
    );
    assert_eq!(
        notice(ClientNotice::Draining).as_str(),
        r#"{"notice":"draining"}"#
    );
    assert_eq!(
        notice(ClientNotice::Resumed).as_str(),
        r#"{"notice":"resumed"}"#
    );
    assert_eq!(heartbeat().as_str(), r#"{"heartbeat":{}}"#);
    assert_eq!(
        Encoded::<CounterPush>::encode(&CounterPush::Count { value: 3 }).as_str(),
        r#"{"count":{"value":3}}"#
    );
}

#[test]
fn close_codes_reasons_and_reopen_waits_stay_distinct_and_valid() {
    let codes: BTreeSet<u16> = Close::ALL.iter().map(|close| close.code()).collect();
    assert_eq!(codes.len(), Close::ALL.len());
    let reasons: BTreeSet<&str> = Unauthorized::ALL.iter().map(|u| u.reason()).collect();
    assert_eq!(reasons.len(), Unauthorized::ALL.len());
    assert!(reasons.iter().all(|reason| reason.len() <= 123));

    assert_eq!(Close::from(CloseReason::Handoff), Close::Restart);
    assert_eq!(Close::from(CloseReason::Shutdown), Close::Away);

    let reason = ReopenIn(Duration::from_nanos(7_300_000_001)).reason();
    assert_eq!(reason, "7301");
    assert_eq!(
        ReopenIn::from_reason(&reason),
        Some(ReopenIn(Duration::from_millis(7301)))
    );
    let max_reason = ReopenIn(Duration::MAX).reason();
    assert_eq!(
        ReopenIn::from_reason(&max_reason),
        Some(ReopenIn(Duration::from_millis(u64::MAX)))
    );
    for invalid in ["", "+7", "07", " 7", "7 "] {
        assert_eq!(ReopenIn::from_reason(invalid), None, "{invalid:?}");
    }
}

#[test]
fn schemas_and_hash_cover_both_framework_frames_and_app_pushes() {
    let schema = json!({
        "title": "Heading",
        "description": "a",
        "properties": {
            "title": {"title": "Nested", "type": "string"},
            "description": {"description": "b", "type": "string"}
        }
    });
    assert_eq!(
        without_docs(schema),
        json!({
            "properties": {
                "title": {"type": "string"},
                "description": {"type": "string"}
            }
        })
    );

    let schemas = sent_and_read(
        |sent| {
            sent.subschema_for::<Push<CounterAnswer, NoExtra, CounterPush>>();
        },
        |read| {
            read.subschema_for::<Request<CounterCommand>>();
        },
    );
    for expected in [
        "Frame",
        "CounterPush",
        "Push",
        "Welcome",
        "ServiceView",
        "Notice",
        "Heartbeat",
        "Reply",
        "ErrorCode",
        "Request",
    ] {
        assert!(schemas.contains_key(expected), "missing schema {expected}");
    }

    let mut app = Map::new();
    app.insert("app_version".to_owned(), json!(1));
    let input = hash_input(&schemas, app);
    let close: Vec<_> = Close::ALL.iter().map(|c| (c.name(), c.code())).collect();
    let unauthorized: Vec<_> = Unauthorized::ALL
        .iter()
        .map(|u| (u.name(), u.reason()))
        .collect();
    for (key, value) in [
        ("close", json!(close)),
        ("unauthorized", json!(unauthorized)),
        ("max_message", json!(MAX_MESSAGE.get())),
        ("in_flight", json!(IN_FLIGHT.get())),
        ("heartbeat_ms", json!(HEARTBEAT.as_millis())),
        ("silence_ms", json!(SILENCE.as_millis())),
        ("key_expiry_ms", json!(KEY_EXPIRY.as_millis())),
        ("key_ahead_ms", json!(KEY_AHEAD.as_millis())),
        ("protocol_param", json!(PROTOCOL_PARAM)),
        ("app_version", json!(1)),
    ] {
        assert_eq!(input[key], value, "{key}");
    }
    for name in schemas.keys() {
        assert_eq!(
            input["schemas"][name],
            without_docs(schemas[name].clone()),
            "schema {name}"
        );
    }
    let hash = digest(&input);
    assert_eq!(hash.as_str().len(), 16);
    assert_eq!(hash.to_string(), hash.as_str());
    let mut changed = input.clone();
    changed["max_message"] = json!(MAX_MESSAGE.get() + 1);
    assert_ne!(digest(&changed), hash);
}

#[test]
#[should_panic(expected = "zero requests")]
fn zero_requests_limit_panics() {
    let _ = Requests::new(0);
}

#[test]
#[should_panic(expected = "collides with framework input")]
fn hash_input_rejects_app_key_colliding_with_framework_key() {
    let mut app = Map::new();
    app.insert("max_message".to_owned(), json!(1));
    let _ = hash_input(&Map::new(), app);
}

#[cfg(feature = "testing")]
#[test]
fn service_marked_tags_an_unfrozen_service_frame() {
    let mark = ServiceMark::new(7);
    assert_eq!(mark.get(), 7);
    assert_eq!(
        service_marked(mark).as_str(),
        r#"{"service":{"freeze":"unfrozen","mark":7}}"#
    );
}

#[test]
fn encode_as_serializes_a_tagged_wrapper_while_keeping_the_payload_phantom_type() {
    #[derive(Serialize)]
    struct CounterView {
        value: u64,
    }

    #[derive(Serialize)]
    #[serde(rename_all = "snake_case")]
    enum AppPush {
        Counter(CounterView),
    }

    let encoded: Encoded<CounterView> =
        Encoded::encode_as(&AppPush::Counter(CounterView { value: 42 }));
    assert_eq!(encoded.as_str(), r#"{"counter":{"value":42}}"#);
    assert_eq!(encoded.into_string(), r#"{"counter":{"value":42}}"#);
}
