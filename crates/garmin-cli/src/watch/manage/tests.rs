use super::*;

const SYNTHETIC_SERIAL: &str = "000001020304";
const SYNTHETIC_DEVICE_ID: u64 = 0x0102_0304;
const OTHER_SERIAL: &str = "000001020305";
const OTHER_DEVICE_ID: u64 = 0x0102_0305;
const SYNTHETIC_STORAGE: &str = "synthetic-storage";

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

/// Build a minimal valid synthetic workout FIT with an explicit optional `FileId.serial_number`.
/// `duration_type` varies the single `WorkoutStep` instruction digest (e.g. `5` = open, `0` = time).
fn synthetic_workout_fit(serial: Option<u32>, name: &str, duration_type: u8) -> Vec<u8> {
    let mut name_bytes = name.as_bytes().to_vec();
    name_bytes.push(0);
    let name_len = u8::try_from(name_bytes.len()).expect("synthetic workout name fits in u8");

    let mut data = Vec::new();
    // FileId (global mesg 0): field 0 = type (enum, 1B), optional field 3 = serial_number (uint32z, 4B)
    match serial {
        Some(n) => {
            data.extend_from_slice(&[0x40, 0, 0, 0, 0, 2, 0, 1, 0, 3, 4, 0x8c]);
            data.push(0);
            data.push(5); // workout
            data.extend_from_slice(&n.to_le_bytes());
        }
        None => {
            data.extend_from_slice(&[0x40, 0, 0, 0, 0, 1, 0, 1, 0]);
            data.push(0);
            data.push(5); // workout
        }
    }

    // Workout (global mesg 26): sport (4), num_valid_steps (6), wkt_name (8)
    data.extend_from_slice(&[0x41, 0, 0, 26, 0, 3, 4, 1, 0, 6, 2, 0x84, 8, name_len, 7]);
    data.extend_from_slice(&[1, 1, 1, 0]); // running, 1 valid step
    data.extend_from_slice(&name_bytes);

    // WorkoutStep (global mesg 27): message_index (254), duration_type (1), target_type (3)
    data.extend_from_slice(&[0x42, 0, 0, 27, 0, 3, 254, 2, 0x84, 1, 1, 0, 3, 1, 0]);
    data.extend_from_slice(&[2, 0, 0, duration_type, 2]); // index 0, duration_type, open target

    let mut bytes = vec![12, 0x10, 0, 0];
    bytes.extend_from_slice(&(data.len() as u32).to_le_bytes());
    bytes.extend_from_slice(b".FIT");
    bytes.extend_from_slice(&data);
    bytes.extend_from_slice(&fit_crc(&bytes).to_le_bytes());
    bytes
}

fn snapshot_with(serial: &str, files: Vec<(&str, Vec<u8>)>) -> Snapshot {
    Snapshot {
        device: serial.to_owned(),
        storage: SYNTHETIC_STORAGE.to_owned(),
        files: files
            .into_iter()
            .map(|(path, bytes)| (path.to_owned(), bytes))
            .collect(),
    }
}

#[test]
fn registration_accepts_zero_padded_lowercase_u32_hex_and_rejects_malformed() {
    assert_eq!(registration(SYNTHETIC_SERIAL).unwrap(), SYNTHETIC_DEVICE_ID);
    assert_eq!(registration("000000000001").unwrap(), 1);
    assert_eq!(registration("0000ffffffff").unwrap(), u64::from(u32::MAX));

    for bad in [
        "",
        "000000000000",
        "00000102030A",
        "1020304",
        "0000001020304",
        "000100000000",
        "00000102030g",
        " 000001020304",
        "0x0001020304",
        "test-watch",
    ] {
        assert!(
            registration(bad).is_err(),
            "expected registration to reject {bad:?}"
        );
    }
}

#[test]
fn fit_id_extracts_explicit_serial_and_rejects_missing_sentinel_or_corrupt() {
    let valid = synthetic_workout_fit(Some(1001), "Easy", 5);
    assert!(decode(&valid).is_some());
    assert_eq!(fit_id(&valid), Some(1001));

    let unit = synthetic_workout_fit(Some(SYNTHETIC_DEVICE_ID as u32), "Guided", 5);
    assert_eq!(fit_id(&unit), Some(SYNTHETIC_DEVICE_ID));

    let missing = synthetic_workout_fit(None, "Easy", 5);
    assert!(decode(&missing).is_some());
    assert_eq!(fit_id(&missing), None);

    let zero = synthetic_workout_fit(Some(0), "Easy", 5);
    assert_eq!(fit_id(&zero), None);

    let max = synthetic_workout_fit(Some(u32::MAX), "Easy", 5);
    assert_eq!(fit_id(&max), None);

    assert_eq!(fit_id(b"not-a-fit-file"), None);

    let mut truncated = valid.clone();
    truncated.pop();
    assert_eq!(fit_id(&truncated), None);
}

#[test]
fn direct_allows_only_top_level_workout_fit_files() {
    assert!(direct("GARMIN/Workouts/1.fit"));
    assert!(direct("GARMIN/Workouts/WORKOUT.FIT"));
    assert!(!direct("GARMIN/Workouts/Guided/adc_wrkt.fit"));
    assert!(!direct("GARMIN/Workouts/Scheduled/1.fit"));
    assert!(!direct("GARMIN/Activity/1.fit"));
    assert!(!direct("GARMIN/Workouts/1.txt"));
}

#[test]
fn identity_requires_matching_serial_and_guided_fit_unit_number() {
    let guided = synthetic_workout_fit(Some(SYNTHETIC_DEVICE_ID as u32), "Guided", 5);
    let ok = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![("GARMIN/Workouts/Guided/adc_wrkt.fit", guided.clone())],
    );
    identity(&ok, SYNTHETIC_DEVICE_ID).unwrap();

    // Case-insensitive guided path is accepted when unit number matches.
    let upper = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![("GARMIN/Workouts/Guided/ADC_WRKT.FIT", guided.clone())],
    );
    identity(&upper, SYNTHETIC_DEVICE_ID).unwrap();

    // Mismatched expected device registration fails.
    assert!(identity(&ok, OTHER_DEVICE_ID).is_err());

    // Mismatched snapshot serial fails even if guided FIT has expected unit number.
    let wrong_serial = snapshot_with(
        OTHER_SERIAL,
        vec![("GARMIN/Workouts/Guided/adc_wrkt.fit", guided.clone())],
    );
    assert!(identity(&wrong_serial, SYNTHETIC_DEVICE_ID).is_err());

    // Missing guided file fails.
    let missing_guided = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![(
            "GARMIN/Workouts/1.fit",
            synthetic_workout_fit(Some(1001), "Easy", 5),
        )],
    );
    assert!(identity(&missing_guided, SYNTHETIC_DEVICE_ID).is_err());

    // Guided file in top-level Workouts instead of Guided/ fails.
    let wrong_dir = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![("GARMIN/Workouts/adc_wrkt.fit", guided)],
    );
    assert!(identity(&wrong_dir, SYNTHETIC_DEVICE_ID).is_err());

    // Guided file with wrong unit serial fails.
    let wrong_unit = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![(
            "GARMIN/Workouts/Guided/adc_wrkt.fit",
            synthetic_workout_fit(Some(OTHER_DEVICE_ID as u32), "Guided", 5),
        )],
    );
    assert!(identity(&wrong_unit, SYNTHETIC_DEVICE_ID).is_err());

    // Guided file without serial_number fails.
    let no_serial = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![(
            "GARMIN/Workouts/Guided/adc_wrkt.fit",
            synthetic_workout_fit(None, "Guided", 5),
        )],
    );
    assert!(identity(&no_serial, SYNTHETIC_DEVICE_ID).is_err());
}

#[test]
fn installed_detects_exact_matches_duplicates_and_name_id_or_instruction_conflicts() {
    let selected = synthetic_workout_fit(Some(1001), "Easy", 5);
    let other = synthetic_workout_fit(Some(1002), "Tempo", 5);

    // Single exact match.
    let single = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![
            ("GARMIN/Workouts/a.fit", other.clone()),
            ("GARMIN/Workouts/b.fit", selected.clone()),
        ],
    );
    assert_eq!(installed(&single, &selected, 1001).unwrap(), vec![1]);

    // Absent workout returns empty hit list.
    let absent = snapshot_with(SYNTHETIC_SERIAL, vec![("GARMIN/Workouts/a.fit", other)]);
    assert!(installed(&absent, &selected, 1001).unwrap().is_empty());

    // Duplicate identical copies return every matching index.
    let duplicate = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![
            ("GARMIN/Workouts/a.fit", selected.clone()),
            ("GARMIN/Workouts/b.fit", selected.clone()),
        ],
    );
    assert_eq!(installed(&duplicate, &selected, 1001).unwrap(), vec![0, 1]);

    // Same trimmed case-insensitive name with a different ID is a conflict.
    let name_conflict = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![(
            "GARMIN/Workouts/a.fit",
            synthetic_workout_fit(Some(2002), "  easy  ", 5),
        )],
    );
    assert!(installed(&name_conflict, &selected, 1001).is_err());

    // Same ID with a different name is a conflict.
    let id_conflict = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![(
            "GARMIN/Workouts/a.fit",
            synthetic_workout_fit(Some(1001), "Intervals", 5),
        )],
    );
    assert!(installed(&id_conflict, &selected, 1001).is_err());

    // Same ID and same name with different step instructions is a conflict.
    let step_conflict = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![(
            "GARMIN/Workouts/a.fit",
            synthetic_workout_fit(Some(1001), "Easy", 0),
        )],
    );
    assert!(installed(&step_conflict, &selected, 1001).is_err());

    // Unreadable watch file blocks comparison.
    let unreadable_watch = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![("GARMIN/Workouts/broken.fit", vec![1, 2, 3])],
    );
    assert!(installed(&unreadable_watch, &selected, 1001).is_err());

    // Watch file without FIT serial_number blocks comparison.
    let missing_watch_id = snapshot_with(
        SYNTHETIC_SERIAL,
        vec![(
            "GARMIN/Workouts/no_id.fit",
            synthetic_workout_fit(None, "Other", 5),
        )],
    );
    assert!(installed(&missing_watch_id, &selected, 1001).is_err());

    // Unreadable selected bytes are rejected.
    assert!(installed(&single, b"corrupt", 1001).is_err());
}

#[test]
fn verify_source_rejects_stale_inventory_changes() {
    let fit_a = synthetic_workout_fit(Some(1001), "Easy", 5);
    let fit_b = synthetic_workout_fit(Some(1002), "Tempo", 5);

    let baseline = Inventory::new(&snapshot_with(
        SYNTHETIC_SERIAL,
        vec![("GARMIN/Workouts/1.fit", fit_a.clone())],
    ))
    .unwrap();
    let identical = Inventory::new(&snapshot_with(
        SYNTHETIC_SERIAL,
        vec![("GARMIN/Workouts/1.fit", fit_a.clone())],
    ))
    .unwrap();
    verify_source(&baseline, &identical).unwrap();

    // Device changed.
    let other_device = Inventory::new(&snapshot_with(
        OTHER_SERIAL,
        vec![("GARMIN/Workouts/1.fit", fit_a.clone())],
    ))
    .unwrap();
    assert!(verify_source(&baseline, &other_device).is_err());

    // Storage changed.
    let other_storage = Inventory::new(&Snapshot {
        device: SYNTHETIC_SERIAL.to_owned(),
        storage: "other-storage".to_owned(),
        files: vec![("GARMIN/Workouts/1.fit".to_owned(), fit_a.clone())],
    })
    .unwrap();
    assert!(verify_source(&baseline, &other_storage).is_err());

    // File added.
    let file_added = Inventory::new(&snapshot_with(
        SYNTHETIC_SERIAL,
        vec![
            ("GARMIN/Workouts/1.fit", fit_a.clone()),
            ("GARMIN/Workouts/2.fit", fit_b.clone()),
        ],
    ))
    .unwrap();
    assert!(verify_source(&baseline, &file_added).is_err());

    // File bytes changed at same path.
    let bytes_changed = Inventory::new(&snapshot_with(
        SYNTHETIC_SERIAL,
        vec![("GARMIN/Workouts/1.fit", fit_b)],
    ))
    .unwrap();
    assert!(verify_source(&baseline, &bytes_changed).is_err());

    // File renamed with identical bytes.
    let renamed = Inventory::new(&snapshot_with(
        SYNTHETIC_SERIAL,
        vec![("GARMIN/Workouts/renamed.fit", fit_a)],
    ))
    .unwrap();
    assert!(verify_source(&baseline, &renamed).is_err());
}

#[test]
fn connect_memo_is_part_of_the_required_exact_copy() {
    let mut fit = synthetic_workout_fit(Some(101), "Test", 5);
    fit.truncate(fit.len() - 2);
    // MemoGlob, attached to workout message 26, field 17.
    fit.extend_from_slice(&[
        0x43, 0, 0, 145, 0, 5, 250, 4, 0x86, 1, 2, 0x84, 2, 2, 0x84, 3, 1, 2, 4, 4, 10, 3, 0, 0, 0,
        0, 26, 0, 0, 0, 17, b'a', b'b', b'c', 0,
    ]);
    let len = (fit.len() - 12) as u32;
    fit[4..8].copy_from_slice(&len.to_le_bytes());
    fit.extend_from_slice(&fit_crc(&fit).to_le_bytes());
    assert!(supported_target(&fit));
    let mut changed = fit.clone();
    changed.truncate(changed.len() - 2);
    let at = changed.len() - 4;
    changed[at] = b'X';
    changed.extend_from_slice(&fit_crc(&changed).to_le_bytes());
    let scope = keep::Scope {
        account: 1,
        domain: "garmin.com".into(),
        device: 7,
        profile: "local".into(),
    };
    let evidence = Protection {
        account: 1,
        domain: scope.domain.clone(),
        firmware: "29.52".into(),
        model: "006-B4024-00".into(),
        name: "Test".into(),
        fit: fit.clone(),
        calendar_scope: String::new(),
        reasons: vec![],
        disposable: true,
    };
    let sel = Selection {
        device: "000000000007".into(),
        key: String::new(),
        dry_run: true,
        apply: false,
        disposable: true,
        test_id: Some(101),
    };
    let blocked = |b: &[u8]| {
        protections(&sel, &scope, &evidence, 101, b, false)
            .iter()
            .any(|r| r.contains("identity or instructions differ"))
    };
    assert!(!blocked(&fit));
    assert!(blocked(&changed));
}
