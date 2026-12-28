use super::*;
use serde_json::json;
use std::collections::VecDeque;
use std::sync::Mutex;
use wiremock::matchers::header;
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const PROFILE: &str = "/userprofile-service/socialProfile";
const SCHEDULE: &str = "/workout-service/schedule/1796139812";
const TEMPLATE: &str = "/workout-service/workout/1716988795";
const SEPT: &str = "/calendar-service/year/2026/month/8";
const OCT: &str = "/calendar-service/year/2026/month/9";
const NOV: &str = "/calendar-service/year/2026/month/10";
const ID: u64 = 1796139812;
const OWNER: u64 = 11223344;

fn schedule() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/workout_schedule.json"
    ))
    .unwrap()
}

fn workout() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/workout_detail.json"
    ))
    .unwrap()
}

fn row(schedule_id: u64, date: &str) -> Value {
    json!({
        "itemType": "workout", "id": schedule_id, "workoutId": 1716988795,
        "date": date, "title": "CLI Sample: Z2/3xZ4", "sportTypeKey": "running",
        "protectedWorkoutSchedule": false, "recurrenceId": null, "trainingPlanId": 0,
        "shareableEvent": false, "phasedTrainingPlan": false
    })
}

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

fn month(items: Vec<Value>) -> ResponseTemplate {
    ok(json!({"calendarItems": items}))
}

// Replay an exact sequence. Checking the complete request history also catches
// a fallback library DELETE, an automatic retry or a write after refusal.
type Step = (&'static str, &'static str, ResponseTemplate);

async fn replay(steps: Vec<Step>) -> (Calendar, MockServer, Vec<Step>) {
    let server = MockServer::start().await;
    let responses = Mutex::new(VecDeque::from(steps.clone()));
    Mock::given(header("authorization", "Bearer replay"))
        .respond_with(move |_: &Request| {
            responses
                .lock()
                .unwrap()
                .pop_front()
                .map(|(_, _, response)| response)
                .unwrap_or_else(|| ResponseTemplate::new(500))
        })
        .mount(&server)
        .await;
    (
        Calendar::new(server.uri(), "Bearer replay".into()).unwrap(),
        server,
        steps,
    )
}

async fn verify(server: MockServer, expected: Vec<Step>) {
    let requests = server.received_requests().await.unwrap();
    let actual = requests
        .iter()
        .map(|r| {
            assert!(r.body.is_empty());
            assert!(r.url.query().is_none());
            (r.method.as_str(), r.url.path())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        expected
            .into_iter()
            .map(|(method, path, _)| (method, path))
            .collect::<Vec<_>>()
    );
}

fn account(owner: u64) -> Step {
    ("GET", PROFILE, ok(json!({"userProfilePK":owner})))
}

fn preview() -> Vec<Step> {
    vec![
        account(OWNER),
        ("GET", SCHEDULE, ok(schedule())),
        ("GET", OCT, month(vec![row(ID, "2026-10-04")])),
    ]
}

fn before_write() -> Vec<Step> {
    let mut steps = preview();
    steps.extend([
        ("GET", SEPT, month(vec![row(10, "2026-09-30")])),
        (
            "GET",
            OCT,
            month(vec![row(ID, "2026-10-04"), row(11, "2026-10-04")]),
        ),
        ("GET", NOV, month(vec![row(12, "2026-11-02")])),
        ("GET", TEMPLATE, ok(workout())),
        account(OWNER),
        ("GET", SCHEDULE, ok(schedule())),
    ]);
    steps
}

fn full_replay() -> Vec<Step> {
    let mut steps = before_write();
    steps.extend([
        ("DELETE", SCHEDULE, ResponseTemplate::new(204)),
        ("GET", SCHEDULE, ResponseTemplate::new(404)),
        ("GET", SEPT, month(vec![row(10, "2026-09-30")])),
        ("GET", OCT, month(vec![row(11, "2026-10-04")])),
        ("GET", NOV, month(vec![row(12, "2026-11-02")])),
        account(OWNER),
        ("GET", TEMPLATE, ok(workout())),
    ]);
    steps
}

async fn run_replay(steps: Vec<Step>) -> Result<()> {
    let (api, server, expected) = replay(steps).await;
    let outcome = api.unschedule(ID, |_| Ok(true), || Ok(())).await;
    verify(server, expected).await;
    outcome.map(|_| ())
}

#[tokio::test]
async fn local_dates_across_dst_and_overlapping_month_pages() {
    let mut dst = row(9, "2026-10-25");
    dst["startTimestampGMT"] = json!("2026-10-24T22:30:00Z");
    let other = row(11, "2026-11-01");
    let (api, server, expected) = replay(vec![
        (
            "GET",
            OCT,
            month(vec![
                row(8, "2026-10-24"),
                dst.clone(),
                other.clone(),
                json!({"itemType":"activity","workoutId":1716988795,"id":6}),
            ]),
        ),
        ("GET", NOV, month(vec![dst, other, row(12, "2026-11-02")])),
    ])
    .await;
    let rows = api
        .list(
            local_date("2026-10-25").unwrap(),
            local_date("2026-11-01").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(Entry::id).collect::<Vec<_>>(),
        [Some(9), Some(11)]
    );
    assert_eq!(rows[0].day.to_string(), "2026-10-25");
    verify(server, expected).await;
}

#[tokio::test]
async fn removes_only_one_occurrence_preserving_siblings_and_library() {
    run_replay(full_replay()).await.unwrap();
}

#[tokio::test]
async fn refusal_stops_after_preview() {
    let (api, server, expected) = replay(preview()).await;
    api.unschedule(
        ID,
        |selected| {
            assert_eq!(selected.day.to_string(), "2026-10-04");
            assert_eq!(selected.sport, "running");
            assert_eq!(selected.title, "CLI Sample: Z2/3xZ4");
            Ok(false)
        },
        || panic!("refused"),
    )
    .await
    .unwrap();
    verify(server, expected).await;
}

#[tokio::test]
async fn refuses_plan_recurrence_duplicates_and_incomplete_calendar() {
    let target = row(ID, "2026-10-04");
    let mut recurring = target.clone();
    recurring["recurrenceId"] = json!(17);
    let mut plan = target.clone();
    plan["trainingPlanId"] = json!(123);
    for response in [
        month(vec![target.clone(), target.clone()]),
        month(vec![recurring]),
        month(vec![plan]),
        month(vec![]),
        ok(json!({"calendarItems":[target],"hasMore":true})),
    ] {
        let mut steps = preview();
        steps.last_mut().unwrap().2 = response;
        assert!(run_replay(steps).await.is_err());
    }
}

#[tokio::test]
async fn refuses_protected_or_foreign_schedules() {
    for (field, value) in [
        ("protected", json!(true)),
        ("ownerId", json!(999)),
        ("itp", json!(true)),
        ("workoutScheduleId", json!(10)),
    ] {
        let mut invalid = schedule();
        invalid[field] = value;
        assert!(
            run_replay(vec![account(OWNER), ("GET", SCHEDULE, ok(invalid))])
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn stale_or_missing_schedule_after_confirmation_is_uncertain() {
    let mut moved = schedule();
    moved["calendarDate"] = json!("2026-10-05");
    let mut replaced = schedule();
    replaced["workout"]["workoutId"] = json!(99);
    for response in [ok(moved), ok(replaced), ResponseTemplate::new(404)] {
        let mut steps = before_write();
        steps.last_mut().unwrap().2 = response;
        assert!(run_replay(steps)
            .await
            .unwrap_err()
            .to_string()
            .contains("uncertain"));
    }
}

#[tokio::test]
async fn reused_schedule_id_cannot_cross_accounts_or_regions() {
    let mut steps = before_write();
    steps.pop();
    *steps.last_mut().unwrap() = account(999);
    assert!(run_replay(steps)
        .await
        .unwrap_err()
        .to_string()
        .contains("account changed"));
    let (api, server, expected) = replay(before_write()).await;
    assert!(api
        .unschedule(
            ID,
            |_| Ok(true),
            || Err(GarminError::config("region changed"))
        )
        .await
        .is_err());
    verify(server, expected).await;
}

#[tokio::test]
async fn unexpected_delete_response_is_uncertain_without_retry() {
    for response in [
        ResponseTemplate::new(404),
        ResponseTemplate::new(500),
        ResponseTemplate::new(307).insert_header("Location", TEMPLATE),
        ok(json!({"success": false})),
    ] {
        let mut steps = before_write();
        steps.push(("DELETE", SCHEDULE, response));
        assert!(run_replay(steps)
            .await
            .unwrap_err()
            .to_string()
            .contains("uncertain"));
    }
}

#[tokio::test]
async fn failed_readback_or_lost_sibling_is_uncertain() {
    for (path, response) in [
        (SCHEDULE, ok(schedule())),
        (NOV, month(vec![])),
        (TEMPLATE, ResponseTemplate::new(500)),
    ] {
        let mut steps = full_replay();
        let last = steps.iter().rposition(|(_, p, _)| *p == path).unwrap();
        steps.truncate(last + 1);
        steps[last].2 = response;
        assert!(run_replay(steps)
            .await
            .unwrap_err()
            .to_string()
            .contains("uncertain"));
    }
}

#[test]
fn rejects_noninteractive_removal_without_yes_and_unsupported_region() {
    let prompted = CalendarCommands::Unschedule {
        schedule_id: ID,
        json: false,
        yes: false,
    };
    let confirmed = CalendarCommands::Unschedule {
        schedule_id: ID,
        json: false,
        yes: true,
    };
    assert!(validate(&prompted, GLOBAL_DOMAIN, false).is_err());
    assert!(validate(&prompted, GLOBAL_DOMAIN, true).is_ok());
    assert!(validate(&confirmed, GLOBAL_DOMAIN, false).is_ok());
    assert!(validate(&confirmed, "garmin.cn", false).is_err());
}

#[test]
fn dates_must_be_canonical_and_ordered() {
    assert!(local_date("2026-2-2").is_err());
    assert!(local_date("2026-02-29").is_err());
    let reversed = CalendarCommands::Scheduled {
        json: false,
        from: local_date("2026-10-25").unwrap(),
        to: local_date("2026-10-23").unwrap(),
    };
    assert!(validate(&reversed, GLOBAL_DOMAIN, false).is_err());
}

#[tokio::test]
async fn refuses_paginated_month_before_and_after_removal() {
    for index in [2, 12] {
        let mut steps = full_replay();
        steps.truncate(index + 1);
        let response = steps.pop().unwrap();
        steps.push((
            response.0,
            response.1,
            response.2.insert_header("Link", "</more>; rel=next"),
        ));
        assert!(run_replay(steps).await.is_err());
    }
}

#[tokio::test]
async fn incomplete_totals_stop_calendar_preflight_and_readback() {
    for index in [2, 12] {
        for total in ["2", "invalid"] {
            let mut steps = full_replay();
            steps.truncate(index + 1);
            let (method, path, response) = steps.pop().unwrap();
            steps.push((method, path, response.insert_header("X-Total-Count", total)));
            assert!(run_replay(steps).await.is_err());
        }
    }
}
