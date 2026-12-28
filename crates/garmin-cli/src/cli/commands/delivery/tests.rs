//! Offline replay of the gccli queue envelope and garminconnect-js FIT
//! request/reply, with synthetic registrations, profile and workout IDs.
use super::*;
use clap::Parser;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: DeliveryCommands,
}

#[test]
fn explicit_positive_numeric_ids_required() {
    for argv in [
        vec!["workouts", "pending"],
        vec!["workouts", "pending", "--device", "Twin"],
        vec!["workouts", "send", "--device", "7"],
        vec!["workouts", "send", "2", "--device", "0"],
        vec!["workouts", "cancel", "--device", "7", "--yes"],
        vec!["workouts", "cancel", "2", "3", "--device", "7", "--yes"],
    ] {
        assert!(Cli::try_parse_from(argv).is_err());
    }
    Cli::try_parse_from([
        "workouts",
        "send",
        "2",
        "3",
        "--device",
        "7",
        "--dry-run",
        "--json",
    ])
    .unwrap();
    Cli::try_parse_from(["workouts", "pending", "--device", "7", "--json"]).unwrap();
    Cli::try_parse_from(["workouts", "cancel", "3", "--device", "7", "--yes"]).unwrap();
}

fn token() -> OAuth2Token {
    OAuth2Token {
        token_type: "Bearer".into(),
        access_token: "mock".into(),
        jti: String::new(),
        scope: String::new(),
        refresh_token: String::new(),
        expires_in: 3600,
        expires_at: i64::MAX,
        refresh_token_expires_in: 3600,
        refresh_token_expires_at: i64::MAX,
    }
}

fn get(url: &str, data: Value) -> Mock {
    Mock::given(method("GET"))
        .and(path(url))
        .and(header("authorization", "Bearer mock"))
        .respond_with(ResponseTemplate::new(200).set_body_json(data))
}

async fn server() -> MockServer {
    let server = MockServer::start().await;
    get(PROFILE, json!({"id":123,"profileId":5}))
        .mount(&server)
        .await;
    get(REGISTRATIONS, json!([
        {"deviceId":6,"displayName":"Twin","workoutCapable":true,"cyclingWorkoutCapable":true},
        {"deviceId":"7","deviceTypePk":8,"displayName":"Twin","workoutCapable":true,"workoutFileType":"FIT","runningWorkoutCapable":true},
        {"deviceId":9,"workoutCapable":false,"runningWorkoutCapable":true}
    ])).mount(&server).await;
    server
}

async fn target(server: &MockServer) -> Target {
    Target::load(GLOBAL_DOMAIN.into(), server.uri(), token(), 7, |_| Ok(()))
        .await
        .unwrap()
}

fn workout(n: u64) -> Value {
    json!({"workoutId":n,"ownerId":5,"workoutName":"Run","sportType":{"sportTypeKey":"running"},
        "workoutSegments":[{"workoutSteps":[{"type":"ExecutableStepDTO","stepType":{"stepTypeKey":"interval"}}]}]})
}

async fn saved(server: &MockServer, ids: &[u64]) {
    for &n in ids {
        get(&format!("/workout-service/workout/{n}"), workout(n))
            .expect(1)
            .mount(server)
            .await;
    }
}

fn message(n: u64) -> Value {
    json!({"messageId":n+20,"deviceId":7,"messageType":"workouts","messageStatus":"new",
        "metaDataId":n,"fileType":"FIT","groupName":null,"messageName":"Run",
        "messageUrl":format!("workout-service/workout/FIT/{n}")})
}

fn queue(rows: Value) -> Mock {
    get(
        MESSAGES,
        json!({"numOfMessages":rows.as_array().unwrap().len(),"messages":rows,"serviceHost":"https://example.invalid"}),
    )
}

fn post(n: u64, reply: ResponseTemplate) -> Mock {
    Mock::given(method("POST")).and(path(MESSAGES)).and(header("authorization","Bearer mock"))
        .and(body_json(json!([{"deviceId":7, "messageUrl":format!("workout-service/workout/FIT/{n}"),
        "messageName":"Run","messageType":"workouts","fileType":"FIT","priority":1,"groupName":null,"metaDataId":n}])))
        .respond_with(reply).expect(1)
}

async fn writes(server: &MockServer) -> usize {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method != Method::GET)
        .count()
}

#[tokio::test]
async fn registration_scope_and_mixed_queue() {
    let server = server().await;
    for device in [8, 9] {
        assert!(
            Target::load(GLOBAL_DOMAIN.into(), server.uri(), token(), device, |_| Ok(
                ()
            ))
            .await
            .is_err()
        );
    }
    let mut other = message(3);
    other["deviceId"] = json!(6);
    queue(json!([other,{"messageId":31,"messageType":"courses"},{"messageId":32,"messageType":"settings-change"},
        {"messageId":22,"deviceId":7,"messageStatus":"new","messageType":"workouts","metaData":{"messageName":"Run","messageUrl":"workout-service/workout/FIT/2"}}]))
        .mount(&server).await;
    let target = target(&server).await;
    let list = target.queue().await.unwrap();
    assert_eq!(
        json!(list),
        json!([{"deviceId":7,"workoutId":2,"messageId":22,"name":"Run"}])
    );
    for n in [23, 31, 32] {
        assert!(target.cancel(n, |_| panic!()).await.is_err());
    }
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn partial_pages_bad_counts_and_shared_messages_block_mutation() {
    let server = server().await;
    let target = target(&server).await;
    for data in [
        json!({"messages":[]}),
        json!({"messages":[message(2)],"numOfMessages":2}),
        json!({"messages":[message(2)],"numOfMessages":1,"nextPage":2}),
        json!({"messages":[message(2),{"messageId":22,"messageType":"courses"}],"numOfMessages":2}),
    ] {
        get(MESSAGES, data).up_to_n_times(1).mount(&server).await;
        assert!(target.cancel(22, |_| panic!()).await.is_err());
    }
    for (field, value) in [
        ("ownerId", json!(6)),
        ("messageStatus", json!("delivered")),
        ("messageUrl", json!("workout-service/workout/FIT/3")),
        ("groupName", json!("group")),
        ("metaDataId", json!([2, 3])),
    ] {
        let mut row = message(2);
        row[field] = value;
        queue(json!([row])).up_to_n_times(1).mount(&server).await;
        assert!(target.cancel(22, |_| panic!()).await.is_err());
    }
    Mock::given(path(MESSAGES))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Link", "</more>; rel=next")
                .set_body_json(json!({"messages":[],"numOfMessages":0})),
        )
        .mount(&server)
        .await;
    saved(&server, &[2]).await;
    assert!(target.send(&[2], false, false).await.is_err());
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn dry_run_and_failed_preflight_are_read_only() {
    let server = server().await;
    let target = target(&server).await;
    queue(json!([])).expect(1).mount(&server).await;
    get("/workout-service/workout/2", workout(2))
        .expect(2)
        .mount(&server)
        .await;
    target.send(&[2, 2], true, true).await.unwrap();
    let mut wrong = workout(3);
    wrong["ownerId"] = json!(6);
    get("/workout-service/workout/3", wrong)
        .mount(&server)
        .await;
    let mut long = workout(4);
    long["workoutSegments"][0]["workoutSteps"] = json!([{"type":"RepeatGroupDTO","numberOfIterations":51,"workoutSteps":[{"type":"ExecutableStepDTO","stepType":{"stepTypeKey":"interval"}}]}]);
    get("/workout-service/workout/4", long)
        .expect(1)
        .mount(&server)
        .await;
    let mut unsupported = workout(5);
    unsupported["sportType"]["sportTypeKey"] = json!("cycling");
    get("/workout-service/workout/5", unsupported)
        .expect(1)
        .mount(&server)
        .await;
    assert!(target.send(&[2, 3, 4, 5], false, false).await.is_err());
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn deduplicates_before_posting_independent_fit_references() {
    let server = server().await;
    saved(&server, &[2, 3, 4]).await;
    queue(json!([message(2)])).expect(1).mount(&server).await;
    for n in [3, 4] {
        post(
            n,
            ResponseTemplate::new(200).set_body_json(json!([message(n)])),
        )
        .mount(&server)
        .await;
    }
    target(&server)
        .await
        .send(&[2, 3, 3, 4], false, true)
        .await
        .unwrap();
    assert_eq!(writes(&server).await, 2);
}

#[tokio::test]
async fn partial_failure_stops_writes_and_returns_error() {
    for status in [401, 429] {
        let server = server().await;
        saved(&server, &[2, 3, 4]).await;
        queue(json!([])).expect(1).mount(&server).await;
        post(
            2,
            ResponseTemplate::new(200).set_body_json(json!([message(2)])),
        )
        .mount(&server)
        .await;
        post(3, ResponseTemplate::new(status)).mount(&server).await;
        assert!(target(&server)
            .await
            .send(&[2, 3, 4], false, false)
            .await
            .is_err());
        assert_eq!(writes(&server).await, 2);
    }
}

#[tokio::test]
async fn ambiguous_post_reconciles_once_never_replays_even_for_duplicates() {
    for found in [true, false] {
        let server = server().await;
        saved(&server, &[2]).await;
        queue(json!([]))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        queue(if found {
            json!([message(2)])
        } else {
            json!([])
        })
        .expect(1)
        .mount(&server)
        .await;
        let mut target = target(&server).await;
        let reply = if found {
            ResponseTemplate::new(200).set_body_json(json!([]))
        } else {
            target.writer = Client::builder()
                .timeout(Duration::from_millis(100))
                .build()
                .unwrap();
            ResponseTemplate::new(204).set_delay(Duration::from_secs(2))
        };
        post(2, reply).mount(&server).await;
        assert_eq!(target.send(&[2, 2], false, true).await.is_ok(), found);
        assert_eq!(writes(&server).await, 1);
    }
}

#[tokio::test]
async fn expired_auth_and_unverified_region_do_not_write() {
    assert!(devices::check_domain("garmin.cn", "garmin.com").is_err());
    assert!(devices::check_domain("garmin.cn", "garmin.cn").is_ok());
    let server = server().await;
    let china = Target::load("garmin.cn".into(), server.uri(), token(), 7, |_| Ok(()))
        .await
        .unwrap();
    queue(json!([message(2)]))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    assert_eq!(china.queue().await.unwrap()[0].message_id, 22);
    assert!(china.send(&[2], false, false).await.is_err());
    assert!(china.cancel(22, |_| panic!()).await.is_err());
    Mock::given(path(MESSAGES))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    let global = target(&server).await;
    assert!(matches!(
        global.queue().await,
        Err(GarminError::NotAuthenticated)
    ));
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn cancellation_requires_approval_and_rechecks_after_prompt() {
    let server = server().await;
    let target = target(&server).await;
    queue(json!([message(2)]))
        .up_to_n_times(2)
        .expect(2)
        .mount(&server)
        .await;
    let mut reused = message(3);
    reused["messageId"] = json!(22);
    queue(json!([reused])).expect(1).mount(&server).await;
    assert!(target.cancel(22, |_| Ok(false)).await.is_err());
    assert!(target.cancel(22, |_| Ok(true)).await.is_err());
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn account_switch_with_same_registration_and_message_blocks_delete() {
    let server = server().await;
    let target = target(&server).await;
    queue(json!([message(2)])).expect(1).mount(&server).await;
    get(PROFILE, json!({"userProfilePK":6}))
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    assert!(matches!(
        target.cancel(22, |_| Ok(true)).await,
        Err(GarminError::Authentication(_))
    ));
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn only_acknowledged_cancellation_leaves_the_other_transfer_pending() {
    for reply in [Some(true), Some(false), None] {
        let server = server().await;
        let target = target(&server).await;
        queue(json!([message(2), message(3)]))
            .up_to_n_times(2)
            .expect(2)
            .mount(&server)
            .await;
        queue(json!([message(3)])).mount(&server).await;
        let response = match reply {
            Some(value) => ResponseTemplate::new(200).set_body_json(value),
            None => ResponseTemplate::new(404),
        };
        Mock::given(method("DELETE"))
            .and(path("/device-service/devicemessage/message/22"))
            .and(header("authorization", "Bearer mock"))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let result = target.cancel(22, |_| Ok(true)).await;
        if reply == Some(true) {
            result.unwrap();
        } else {
            assert!(result.unwrap_err().to_string().contains("unknown"));
        }
        let remaining = target.queue().await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].message_id, 23);
        assert_eq!(writes(&server).await, 1);
    }
}

#[tokio::test]
async fn stale_local_credentials_block_both_mutations() {
    let server = server().await;
    let target = Target::load(GLOBAL_DOMAIN.into(), server.uri(), token(), 7, |_| {
        Err(GarminError::config("Account credentials changed"))
    })
    .await
    .unwrap();
    saved(&server, &[3]).await;
    queue(json!([message(2)])).mount(&server).await;
    assert!(matches!(
        target.cancel(22, |_| Ok(true)).await,
        Err(GarminError::Config(_))
    ));
    assert!(target.send(&[3], false, false).await.is_err());
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn concurrent_sync_before_delete_and_empty_acknowledgement_are_unknown() {
    for synced in [true, false] {
        let server = server().await;
        let target = target(&server).await;
        queue(json!([message(2)]))
            .up_to_n_times(if synced { 1 } else { 2 })
            .mount(&server)
            .await;
        queue(json!([])).mount(&server).await;
        Mock::given(method("DELETE"))
            .and(path("/device-service/devicemessage/message/22"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;
        let error = target.cancel(22, |_| Ok(true)).await.unwrap_err();
        assert!(error.to_string().contains("unknown"));
        assert_eq!(writes(&server).await, usize::from(!synced));
    }
}

#[tokio::test]
async fn reconciled_queue_also_protects_later_batch_items() {
    let server = server().await;
    saved(&server, &[2, 3]).await;
    queue(json!([])).up_to_n_times(1).mount(&server).await;
    queue(json!([message(2), message(3)])).mount(&server).await;
    post(2, ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&server)
        .await;
    target(&server)
        .await
        .send(&[2, 3], false, true)
        .await
        .unwrap();
    assert_eq!(writes(&server).await, 1);
}

#[tokio::test]
async fn preflight_and_reconciliation_do_not_follow_redirects() {
    for preflight in [true, false] {
        let server = server().await;
        saved(&server, &[2]).await;
        if !preflight {
            queue(json!([])).up_to_n_times(1).mount(&server).await;
            post(2, ResponseTemplate::new(200).set_body_json(json!([])))
                .mount(&server)
                .await;
        }
        Mock::given(method("GET"))
            .and(path(MESSAGES))
            .respond_with(ResponseTemplate::new(307).insert_header("Location", "/moved"))
            .mount(&server)
            .await;
        get("/moved", json!({})).expect(0).mount(&server).await;
        assert!(target(&server).await.send(&[2], false, true).await.is_err());
        assert_eq!(writes(&server).await, usize::from(!preflight));
    }
}

#[tokio::test]
async fn swim_and_multisport_device_checks() {
    let server = server().await;
    let mut device = target(&server).await;
    let mut swim = workout(1);
    swim["sportType"]["sportTypeKey"] = json!("swimming");
    get("/workout-service/workout/1", swim).mount(&server).await;
    device.registration["swimWorkoutCapable"] = json!(true);
    queue(json!([])).mount(&server).await;
    post(
        2,
        ResponseTemplate::new(200).set_body_json(json!([message(2)])),
    )
    .mount(&server)
    .await;
    for (capable, url) in [
        (false, "workout-service/workout/FIT/1?deviceId=7"),
        (true, "workout-service/workout/FIT/1"),
    ] {
        device.registration["swimWorkout2Capable"] = json!(capable);
        Mock::given(method("POST")).and(path(MESSAGES))
            .and(body_json(json!([{"deviceId":7,"messageUrl":url,"messageType":"workouts","messageName":"Run","groupName":null,"fileType":"FIT","priority":1,"metaDataId":1}])))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([message(1)])))
            .expect(1).mount(&server).await;
        device.send(&[1], false, true).await.unwrap();
    }
    let mut multi = workout(2);
    multi["sportType"]["sportTypeKey"] = json!("multi_sport");
    multi["workoutSegments"][0]["sportType"] = json!({"sportTypeKey":"cycling"});
    get("/workout-service/workout/2", multi)
        .mount(&server)
        .await;
    device.registration["multisportWorkoutCapable"] = json!(true);
    assert!(device.send(&[2], false, true).await.is_err());
    assert_eq!(writes(&server).await, 2);
    device.registration["cyclingWorkoutCapable"] = json!(true);
    device.send(&[2], false, true).await.unwrap();
    assert_eq!(writes(&server).await, 3);
}
