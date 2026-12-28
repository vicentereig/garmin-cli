use std::process::{Command, Output};

const BINS: [&str; 2] = [
    env!("CARGO_BIN_EXE_garmin"),
    env!("CARGO_BIN_EXE_garmin-cli"),
];

fn cli(bin: &str, args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    Command::new(bin)
        .env_clear()
        .env("HOME", home.path())
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn cloud_and_device_help_and_refusal_are_consistent() {
    for args in [
        &["workouts", "send", "--help"][..],
        &["workouts", "pending", "--help"],
        &["workouts", "cancel", "--help"],
        &["workouts", "scheduled", "--help"],
        &["workouts", "unschedule", "--help"],
        &["workouts", "delete", "--help"],
    ] {
        let outputs = BINS.map(|bin| cli(bin, args));
        assert!(outputs.iter().all(|out| out.status.success()));
        assert_eq!(outputs[0].stdout, outputs[1].stdout);
    }
    for bin in BINS {
        for args in [
            &["workouts", "send", "7"][..],
            &["workouts", "pending"],
            &["workouts", "cancel", "7"],
            &[
                "workouts",
                "scheduled",
                "--from",
                "2026-02-29",
                "--to",
                "2026-03-01",
            ],
        ] {
            assert!(!cli(bin, args).status.success(), "{args:?}");
        }
        let result = cli(bin, &["workouts", "delete", "7"]);
        assert!(result.status.success());
        let text = String::from_utf8(result.stdout).unwrap();
        assert!(
            text.contains("Garmin Connect")
                && text.contains("watch copy")
                && text.contains("Aborted")
        );
    }
}

#[test]
fn noninteractive_cancel_and_unschedule_require_confirmation_before_auth() {
    for bin in BINS {
        for args in [
            &["workouts", "cancel", "2", "--device", "7"][..],
            &["workouts", "unschedule", "2"][..],
        ] {
            let out = cli(bin, args);
            assert_eq!(out.status.code(), Some(1));
            assert!(String::from_utf8_lossy(&out.stderr).contains("--yes"));
        }
    }
}
