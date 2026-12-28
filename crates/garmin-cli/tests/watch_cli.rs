use garmin_cli::watch::Snapshot;
use serde_json::Value;
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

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

fn verify(bin: &str, dir: &Path) -> Output {
    cli(
        bin,
        &[
            "watch",
            "workouts",
            "verify",
            dir.to_str().unwrap(),
            "--json",
        ],
    )
}

fn snapshot(bytes: Vec<u8>) -> Snapshot {
    Snapshot {
        device: "test-watch".into(),
        storage: "test-store".into(),
        files: vec![("GARMIN/Workouts/1.FIT".into(), bytes)],
    }
}

// Small synthetic FIT with one open running step and no identifying fields.
fn running_fit() -> Vec<u8> {
    let data = [
        0x40, 0, 0, 0, 0, 1, 0, 1, 0, 0, 5, 0x41, 0, 0, 26, 0, 3, 4, 1, 0, 6, 2, 0x84, 8, 5, 7, 1,
        1, 1, 0, b'E', b'a', b's', b'y', 0, 0x42, 0, 0, 27, 0, 3, 254, 2, 0x84, 1, 1, 0, 3, 1, 0,
        2, 0, 0, 5, 2,
    ];
    let mut bytes = vec![12, 0x10, 0, 0];
    bytes.extend((data.len() as u32).to_le_bytes());
    bytes.extend(b".FIT");
    bytes.extend(data);
    let mut crc = 0u16;
    for &byte in &bytes {
        crc ^= u16::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xa001
            } else {
                crc >> 1
            };
        }
    }
    bytes.extend(crc.to_le_bytes());
    bytes
}

#[test]
fn private_archive_round_trip_both_binaries_detect_damage() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    let bytes = running_fit();
    let mut scan = snapshot(bytes.clone());
    scan.files
        .push(("GARMIN/Workouts/Scheduled/1.fit".into(), bytes.clone()));
    scan.files
        .push(("GARMIN/Workouts/broken.fit".into(), vec![1, 2, 3]));
    let dir = scan.backup(&root).unwrap();
    assert_ne!(dir, scan.backup(&root).unwrap());
    assert_eq!(fs::read(dir.join("0.fit")).unwrap(), bytes);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [&dir, &dir.join("0.fit"), &dir.join("manifest.json")] {
            assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o077, 0);
        }
    }
    for bin in BINS {
        let out = verify(bin, &dir);
        assert!(out.status.success(), "{:?}", out.stderr);
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["removable"], false);
        let files = &report["inventory"]["items"];
        assert_eq!(files[0]["workout"]["sport"], "running");
        assert_eq!(files[0]["workout"]["steps"], 1);
        assert_ne!(files[0]["key"], files[1]["key"]);
        assert!(files[2]["workout"].is_null());
    }
    fs::write(dir.join("0.fit"), vec![0; bytes.len()]).unwrap();
    assert!(!verify(BINS[0], &dir).status.success());
}

#[test]
fn reject_paths_outside_workouts_and_unsealed_manifests() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    let mut scan = snapshot(running_fit());
    let dir = scan.backup(&root).unwrap();
    fs::rename(dir.join("manifest.json"), dir.join("manifest.partial")).unwrap();
    assert!(!verify(BINS[0], &dir).status.success());
    for path in [
        "GARMIN/Workouts/../Activity/1.fit",
        "GARMIN/Activity/1.fit",
        "/tmp/file.fit",
    ] {
        scan.files[0].0 = path.into();
        assert!(scan.backup(&root).is_err());
    }
    #[cfg(unix)]
    {
        let link = root.join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        assert!(snapshot(running_fit()).backup(&link).is_err());
    }
}

#[tokio::test]
#[ignore = "Read-only check against an explicitly selected Connect workout and signed-in default profile"]
async fn live_fit_roundtrip() {
    let id = std::env::var("GARMIN_TEST_WORKOUT_ID")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let store = garmin_cli::config::CredentialStore::new(None).unwrap();
    let (auth, token) = garmin_cli::cli::commands::auth::refresh_token(&store)
        .await
        .unwrap();
    assert_eq!(auth.domain, garmin_cli::client::current_domain());
    let client = garmin_cli::client::GarminClient::new();
    let bytes = client
        .download(&token, &format!("/workout-service/workout/FIT/{id}"))
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let dir = snapshot(bytes.to_vec())
        .backup(&root.path().canonicalize().unwrap())
        .unwrap();
    let output = verify(BINS[0], &dir);
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        report["inventory"]["items"][0]["workout"]["steps"]
            .as_u64()
            .unwrap_or_default()
            > 0
    );
}

#[test]
fn rejects_partial_manifest_even_if_remaining_files_match() {
    let root = tempfile::tempdir().unwrap();
    let mut scan = snapshot(running_fit());
    scan.files
        .push(("GARMIN/Workouts/2.fit".into(), running_fit()));
    let dir = scan.backup(&root.path().canonicalize().unwrap()).unwrap();
    let path = dir.join("manifest.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    manifest["items"].as_array_mut().unwrap().pop();
    fs::write(path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(!verify(BINS[0], &dir).status.success());
}
