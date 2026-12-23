use serde_json::Value;
use std::process::{Command, Output};

fn workouts(args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_garmin"))
        .env_clear()
        .env("HOME", home.path())
        .arg("workouts")
        .args(args)
        .output()
        .unwrap();
    if args.contains(&"--dry-run") {
        assert!(home.path().read_dir().unwrap().next().is_none());
    }
    output
}

fn dry_run(args: &[&str]) -> Value {
    let output = workouts(&[&["create", "--dry-run"][..], args].concat());
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn workout_steps_match_golden_request() {
    let actual = dry_run(&[
        "--name",
        "CLI Sample: Z2/3xZ4",
        "--steps",
        "wu 10m @z2; 3x(int 4m @z4, rec 3m @z3); cd 10m @z1",
        "--schedule",
        "2028-02-29",
    ]);
    let expected: Value =
        serde_json::from_str(include_str!("fixtures/workout_create_request.json")).unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn workout_file_preserves_unknown_fields_and_applies_overrides() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut body: Value =
        serde_json::from_str(include_str!("fixtures/workout_create_request.json")).unwrap();
    body["custom"] = serde_json::json!({"value": 7});
    std::fs::write(file.path(), body.to_string()).unwrap();
    let path = file.path().to_str().unwrap();
    assert_eq!(dry_run(&["--file", path]), body);
    body["workoutName"] = "Long run".into();
    body["description"] = "Sunday".into();
    assert_eq!(
        dry_run(&[
            "--file",
            path,
            "--name",
            "Long run",
            "--description",
            "Sunday"
        ]),
        body
    );
}

#[test]
fn workout_invalid_inputs_fail_with_actionable_errors() {
    for (args, message) in [
        (vec!["--steps", "wu 1:99", "--name", "Tempo"], "00 to 59"),
        (
            vec!["--steps", "wu 71582788:20", "--name", "Tempo"],
            "too large",
        ),
        (vec!["--steps", "wu 1m", "--name", "  "], "workout name"),
        (vec!["--steps", "wu 1m"], "--name"),
        (vec!["--name", "Tempo"], "--steps"),
        (
            vec!["--file", "unused", "--steps", "wu 1m"],
            "cannot be used",
        ),
        (
            vec![
                "--steps",
                "wu 1m",
                "--name",
                "Tempo",
                "--schedule",
                "2026-02-29",
            ],
            "YYYY-MM-DD",
        ),
        (
            vec![
                "--steps",
                "wu 1m",
                "--name",
                "Tempo",
                "--schedule",
                "2026-2-01",
            ],
            "YYYY-MM-DD",
        ),
    ] {
        let output = workouts(&[&["create", "--dry-run"][..], &args].concat());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && output.stdout.is_empty() && stderr.contains(message),
            "{args:?}: {stderr}"
        );
    }
}

#[test]
fn workout_delete_defaults_to_abort() {
    let output = workouts(&["delete", "555"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("Aborted."));
}

#[test]
fn both_command_names_preview_the_same_workout() {
    let args = [
        "create",
        "--dry-run",
        "--name",
        "Easy",
        "--steps",
        "wu 20m @z2",
    ];
    let primary = workouts(&args);
    let fallback = Command::new(env!("CARGO_BIN_EXE_garmin-cli"))
        .env_clear()
        .arg("workouts")
        .args(args)
        .output()
        .unwrap();
    assert!(primary.status.success(), "{primary:?}");
    assert_eq!(primary, fallback);
}
