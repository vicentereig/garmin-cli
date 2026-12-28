use garmin_cli::watch::Snapshot;
use serde_json::Value;
use std::process::{Command, Output, Stdio};

const BINS: [&str; 2] = [
    env!("CARGO_BIN_EXE_garmin"),
    env!("CARGO_BIN_EXE_garmin-cli"),
];
const SYNTHETIC_SERIAL: &str = "000001020304";
const SYNTHETIC_KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn cli(bin: &str, args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    Command::new(bin)
        .env_clear()
        .env("HOME", home.path())
        .env("XDG_DATA_HOME", home.path().join("data"))
        .env("XDG_CONFIG_HOME", home.path().join("config"))
        .stdin(Stdio::null())
        .args(args)
        .output()
        .unwrap()
}

fn fit_crc(bytes: &[u8]) -> u16 {
    let mut crc = 0u16;
    for &byte in bytes {
        crc ^= u16::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xa001
            } else {
                crc >> 1
            };
        }
    }
    crc
}

fn synthetic_workout_fit(serial: u32, name: &str) -> Vec<u8> {
    let mut name_bytes = name.as_bytes().to_vec();
    name_bytes.push(0);
    let name_len = u8::try_from(name_bytes.len()).expect("synthetic name fits in u8");

    let mut data = Vec::new();
    // FileId (0): type=workout (5), explicit serial_number (uint32z)
    data.extend_from_slice(&[0x40, 0, 0, 0, 0, 2, 0, 1, 0, 3, 4, 0x8c, 0, 5]);
    data.extend_from_slice(&serial.to_le_bytes());
    // Workout (26): sport=running (1), num_valid_steps=1, wkt_name
    data.extend_from_slice(&[
        0x41, 0, 0, 26, 0, 3, 4, 1, 0, 6, 2, 0x84, 8, name_len, 7, 1, 1, 1, 0,
    ]);
    data.extend_from_slice(&name_bytes);
    // WorkoutStep (27): message_index=0, duration_type=open (5), target_type=open (2)
    data.extend_from_slice(&[
        0x42, 0, 0, 27, 0, 3, 254, 2, 0x84, 1, 1, 0, 3, 1, 0, 2, 0, 0, 5, 2,
    ]);

    let mut bytes = vec![12, 0x10, 0, 0];
    bytes.extend_from_slice(&(data.len() as u32).to_le_bytes());
    bytes.extend_from_slice(b".FIT");
    bytes.extend_from_slice(&data);
    bytes.extend_from_slice(&fit_crc(&bytes).to_le_bytes());
    bytes
}

#[test]
fn recovery_help_matches_for_both_binary_names() {
    for args in [
        &["watch", "workouts", "prune", "--help"][..],
        &["watch", "workouts", "restore", "--help"],
        &["watch", "workouts", "reconcile", "--help"],
        &["watch", "workouts", "keep", "--help"],
        &["watch", "workouts", "keep", "init", "--help"],
        &["watch", "workouts", "keep", "list", "--help"],
        &["watch", "workouts", "keep", "add", "--help"],
        &["watch", "workouts", "keep", "remove", "--help"],
    ] {
        let outputs = BINS.map(|bin| cli(bin, args));
        assert!(
            outputs.iter().all(|out| out.status.success()),
            "help failed for {args:?}"
        );
        assert_eq!(outputs[0].stdout, outputs[1].stdout);
    }
}

#[test]
fn noninteractive_prune_and_restore_apply_refuse_before_usb_for_both_binary_names() {
    let backup_root = tempfile::tempdir().unwrap();
    let backup_dir = Snapshot {
        device: SYNTHETIC_SERIAL.into(),
        storage: "synthetic-storage".into(),
        files: vec![(
            "GARMIN/Workouts/1.fit".into(),
            synthetic_workout_fit(1001, "Easy"),
        )],
    }
    .backup(&backup_root.path().canonicalize().unwrap())
    .unwrap();
    let backup_arg = backup_dir.to_str().unwrap();

    for bin in BINS {
        for args in [
            vec![
                "watch",
                "workouts",
                "prune",
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--apply",
                "--disposable",
                "--test-id",
                "1001",
            ],
            vec![
                "watch",
                "workouts",
                "prune",
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--apply",
                "--disposable",
                "--test-id",
                "1001",
                "--json",
            ],
            vec![
                "watch",
                "workouts",
                "restore",
                backup_arg,
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--apply",
                "--disposable",
                "--test-id",
                "1001",
            ],
            vec![
                "watch",
                "workouts",
                "restore",
                backup_arg,
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--apply",
                "--disposable",
                "--test-id",
                "1001",
                "--json",
            ],
        ] {
            let out = cli(bin, &args);
            assert_eq!(out.status.code(), Some(1), "expected refusal for {args:?}");
            assert!(out.stdout.is_empty(), "unexpected stdout for {args:?}");
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                stderr.to_ascii_lowercase().contains("interactive terminal"),
                "expected interactive terminal refusal for {args:?}, got: {stderr}"
            );
        }
    }
}

#[test]
fn apply_requires_disposable_and_conflicts_with_dry_run_for_both_binary_names() {
    let backup_root = tempfile::tempdir().unwrap();
    let backup_arg = backup_root.path().to_str().unwrap();

    for bin in BINS {
        for args in [
            vec![
                "watch",
                "workouts",
                "prune",
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--apply",
            ],
            vec![
                "watch",
                "workouts",
                "prune",
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--apply",
                "--disposable",
            ],
            vec![
                "watch",
                "workouts",
                "prune",
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--test-id",
                "1001",
            ],
            vec![
                "watch",
                "workouts",
                "prune",
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--disposable",
                "--test-id",
                "0",
            ],
            vec![
                "watch",
                "workouts",
                "prune",
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--dry-run",
                "--apply",
                "--disposable",
                "--test-id",
                "1001",
            ],
            vec![
                "watch",
                "workouts",
                "restore",
                backup_arg,
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--apply",
            ],
            vec![
                "watch",
                "workouts",
                "restore",
                backup_arg,
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--apply",
                "--disposable",
            ],
            vec![
                "watch",
                "workouts",
                "restore",
                backup_arg,
                "--device",
                SYNTHETIC_SERIAL,
                "--key",
                SYNTHETIC_KEY,
                "--dry-run",
                "--apply",
                "--disposable",
                "--test-id",
                "1001",
            ],
            vec![
                "watch",
                "workouts",
                "keep",
                "--device",
                SYNTHETIC_SERIAL,
                "init",
                "0",
            ],
            vec![
                "watch",
                "workouts",
                "keep",
                "--device",
                SYNTHETIC_SERIAL,
                "add",
                "0",
            ],
            vec![
                "watch",
                "workouts",
                "keep",
                "--device",
                SYNTHETIC_SERIAL,
                "remove",
                "0",
            ],
        ] {
            let out = cli(bin, &args);
            assert!(
                !out.status.success(),
                "expected CLI argument refusal for {args:?}"
            );
            assert!(out.stdout.is_empty(), "unexpected stdout for {args:?}");
        }
    }
}

#[test]
fn invalid_serial_refuses_offline_before_usb_or_auth_for_both_binary_names() {
    let backup_root = tempfile::tempdir().unwrap();
    let backup_arg = backup_root.path().to_str().unwrap();

    for bin in BINS {
        for bad_serial in ["bad-serial", "000000000000", "00000102030A"] {
            for args in [
                vec![
                    "watch",
                    "workouts",
                    "prune",
                    "--device",
                    bad_serial,
                    "--key",
                    SYNTHETIC_KEY,
                ],
                vec![
                    "watch",
                    "workouts",
                    "restore",
                    backup_arg,
                    "--device",
                    bad_serial,
                    "--key",
                    SYNTHETIC_KEY,
                ],
                vec!["watch", "workouts", "keep", "--device", bad_serial, "list"],
            ] {
                let out = cli(bin, &args);
                assert_eq!(out.status.code(), Some(1), "expected refusal for {args:?}");
                assert!(out.stdout.is_empty(), "unexpected stdout for {args:?}");
                let stderr = String::from_utf8_lossy(&out.stderr);
                assert!(
                    stderr.contains("serial"),
                    "expected serial format error for {args:?}, got: {stderr}"
                );
            }
        }
    }
}

#[test]
fn reconcile_without_pending_journal_is_offline_for_both_binary_names() {
    for bin in BINS {
        let plain = cli(
            bin,
            &[
                "watch",
                "workouts",
                "reconcile",
                "--device",
                SYNTHETIC_SERIAL,
            ],
        );
        assert!(plain.status.success(), "{:?}", plain.stderr);
        assert!(String::from_utf8_lossy(&plain.stdout).contains("No unresolved operation"));

        let json_out = cli(
            bin,
            &[
                "watch",
                "workouts",
                "reconcile",
                "--device",
                SYNTHETIC_SERIAL,
                "--json",
            ],
        );
        assert!(json_out.status.success(), "{:?}", json_out.stderr);
        let parsed: Value = serde_json::from_slice(&json_out.stdout).unwrap();
        assert_eq!(parsed["pending"], false);
    }
}
