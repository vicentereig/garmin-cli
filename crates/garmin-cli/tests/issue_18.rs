use garmin_cli::client::{GarminClient, OAuth2Token};
use garmin_cli::db::models::{SyncPipeline, SyncTask, SyncTaskType};
use garmin_cli::sync::progress::SyncMode;
use garmin_cli::{Storage, SyncDb, SyncEngine, SyncOptions};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Create a test OAuth2 token
fn test_token() -> OAuth2Token {
    OAuth2Token {
        scope: "test".to_string(),
        jti: "test-jti".to_string(),
        token_type: "Bearer".to_string(),
        access_token: "test-access-token".to_string(),
        refresh_token: "test-refresh-token".to_string(),
        expires_in: 3600,
        expires_at: chrono::Utc::now().timestamp() + 3600,
        refresh_token_expires_in: 86400,
        refresh_token_expires_at: chrono::Utc::now().timestamp() + 86400,
    }
}

async fn mock_server(expected_pages: u64) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/userprofile-service/socialProfile"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"displayName":"Runner"})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/activitylist-service/activities/search/activities"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .expect(expected_pages)
        .mount(&server)
        .await;
    server
}

fn restart(dir: &tempfile::TempDir, server: &MockServer) -> SyncEngine {
    SyncEngine::with_storage(
        Storage::open(dir.path().to_owned()).unwrap(),
        GarminClient::new_with_base_url(&server.uri()),
        test_token(),
    )
    .unwrap()
}

fn assert_no_sync_time(conn: &rusqlite::Connection, profile: i32) {
    let last: Option<String> = conn
        .query_row(
            "SELECT last_sync_at FROM profiles WHERE profile_id = ?1",
            [profile],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(last, None);
}

#[tokio::test]
async fn immediate_restart_then_expired_restart() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("sync.db");
    let server = mock_server(1).await;
    let db = SyncDb::open(file.clone()).unwrap();
    let profile = db.get_or_create_profile("Runner").unwrap();
    let pipeline = Some(SyncPipeline::Backfill);
    let id = db
        .push_task(&SyncTask::new(
            profile,
            SyncPipeline::Backfill,
            SyncTaskType::Activities {
                start: 0,
                limit: 50,
                min_date: chrono::NaiveDate::from_ymd_opt(2014, 12, 1),
                max_date: chrono::NaiveDate::from_ymd_opt(2024, 12, 1),
            },
        ))
        .unwrap();
    db.set_backfill_state(
        profile,
        "activities",
        "2024-12-01".parse().unwrap(),
        "2014-12-01".parse().unwrap(),
        false,
    )
    .unwrap();
    let claim = db.claim_next_task(profile, pipeline).unwrap().unwrap();
    assert_eq!(claim.id, Some(id));
    drop(db); // A killed worker never records success or failure.
    let opts = SyncOptions {
        sync_activities: true,
        concurrency: 1,
        mode: SyncMode::Backfill,
        ..Default::default()
    };
    let immediate = restart(&dir, &server)
        .run(opts.clone())
        .await
        .unwrap_err()
        .to_string();
    assert!(immediate.contains("Sync incomplete"), "{immediate}");
    assert!(
        immediate.contains("Ready: 0, In progress: 1"),
        "{immediate}"
    );
    assert!(immediate.contains("Next claim recovery"), "{immediate}");
    assert!(immediate.contains("30 minutes"), "{immediate}");
    assert!(
        immediate.contains("2014-12-01 -> 2024-12-01"),
        "{immediate}"
    );
    let db = SyncDb::open(file.clone()).unwrap();
    assert!(!db.is_backfill_complete(profile, "activities").unwrap());
    assert_eq!(db.count_tasks_by_status(profile).unwrap(), (0, 1, 0, 0));
    assert_eq!(db.count_pending_tasks(profile, pipeline).unwrap(), 1);
    let conn = rusqlite::Connection::open(file).unwrap();
    assert_no_sync_time(&conn, profile);
    assert_eq!(
        conn.execute(
            "UPDATE sync_tasks SET in_progress_at = datetime('now','-31 minutes') WHERE id = ?1",
            [id]
        )
        .unwrap(),
        1
    );
    let later = restart(&dir, &server).run(opts).await.unwrap();
    assert_eq!((later.completed, later.failed, later.recovered), (1, 0, 1));
    assert!(db.is_backfill_complete(profile, "activities").unwrap());
    assert_eq!(db.count_pending_tasks(profile, pipeline).unwrap(), 0);
    assert!(db.mark_task_completed(id, claim.attempts).is_err());
    assert_eq!(db.count_tasks_by_status(profile).unwrap(), (0, 0, 1, 0));
    server.verify().await;
}

#[tokio::test]
async fn partial_latest_sync_waits_for_retry_before_advancing_state() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("sync.db");
    let server = mock_server(2).await;
    let db = SyncDb::open(&file).unwrap();
    let profile = db.get_or_create_profile("Runner").unwrap();
    let latest = SyncPipeline::Frontier;
    let end = "2024-12-01".parse().unwrap();
    for start in [0, 50] {
        db.push_task(&SyncTask::new(
            profile,
            latest,
            SyncTaskType::Activities {
                start,
                limit: 50,
                min_date: Some("2024-11-01".parse().unwrap()),
                max_date: Some(end),
            },
        ))
        .unwrap();
    }
    let claim = db.claim_next_task(profile, Some(latest)).unwrap().unwrap();
    let id = claim.id.unwrap();
    db.mark_task_failed(id, claim.attempts, "retry later", 3600)
        .unwrap();
    // Work for other pipelines must not hold up the latest checkpoint.
    db.push_task(&SyncTask::new(
        profile,
        SyncPipeline::Backfill,
        SyncTaskType::Activities {
            start: 0,
            limit: 50,
            min_date: None,
            max_date: None,
        },
    ))
    .unwrap();

    let opts = SyncOptions {
        sync_activities: true,
        sync_health: true,
        concurrency: 1,
        ..Default::default()
    };
    let conn = rusqlite::Connection::open(file).unwrap();
    for completed in [1, 0] {
        let err = restart(&dir, &server)
            .run(opts.clone())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&format!("This run: Completed: {completed}")),
            "{err}"
        );
        assert!(
            err.contains("Ready: 0, In progress: 0, Delayed retries: 1"),
            "{err}"
        );
        assert!(err.contains("Next retry:"), "{err}");
        assert!(err.contains("Completed (retained history): 1"), "{err}");
        assert_no_sync_time(&conn, profile);
        assert!(db.get_sync_state(profile, "activities").unwrap().is_none());
    }
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_garmin"))
        .args([
            "--domain",
            "com",
            "--profile",
            "Runner",
            "sync",
            "status",
            "--storage",
        ])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(status.status.success(), "{status:?}");
    let output = String::from_utf8(status.stdout).unwrap();
    assert!(
        output.contains("Outstanding task range: unknown"),
        "{output}"
    );
    assert!(output.contains("2024-11-01 -> 2024-12-01"), "{output}");
    assert!(output.contains("Next retry:"), "{output}");

    conn.execute(
        "UPDATE sync_tasks SET next_retry_at = datetime('now','-1 minute') WHERE id = ?1",
        [id],
    )
    .unwrap();
    let later = restart(&dir, &server).run(opts).await.unwrap();
    assert_eq!(later.completed, 1);
    assert_eq!(
        db.get_sync_state(profile, "activities")
            .unwrap()
            .unwrap()
            .last_sync_date,
        Some(end)
    );
    assert!(db.get_sync_state(profile, "health").unwrap().is_none());
    assert_eq!(db.count_pending_tasks(profile, Some(latest)).unwrap(), 0);
    assert_eq!(
        db.count_pending_tasks(profile, Some(SyncPipeline::Backfill))
            .unwrap(),
        1
    );
    server.verify().await;
}
