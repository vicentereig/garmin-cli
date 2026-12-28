use super::*;
use std::cell::Cell;

#[derive(Clone, Copy, PartialEq, Default)]
enum Fault {
    #[default]
    None,
    DifferentSerial,
    DifferentStorage,
    ChangedBytes,
    ChangedName,
    BecameFolder,
    Interrupted,
    NoChange,
    CorruptUpload,
    ExtraStaged,
    ChangedInventory,
    LostStorage,
}

// A synthetic unit. Any unexpected directory or file access fails the test.
#[derive(Default)]
struct Fake {
    fault: Fault,
    refreshes: Cell<usize>,
    last_read: Cell<Option<u32>>,
    writes: usize,
    folders: BTreeMap<u32, Vec<(u32, &'static str, bool)>>,
    payloads: BTreeMap<u32, Vec<u8>>,
}

impl Device for Fake {
    fn storage(&self) -> Result<u32> {
        Ok(0x10001)
    }

    fn children(&self, storage: u32, parent: u32) -> Result<Vec<Entry>> {
        assert_eq!(storage, 0x10001);
        self.last_read.set(None);
        let mut entries: Vec<_> = self
            .folders
            .get(&parent)
            .ok_or_else(|| error("incomplete listing"))?
            .iter()
            .map(|&(id, name, folder)| Entry {
                id,
                name: name.into(),
                folder,
                size: 3,
            })
            .collect();
        if self.refreshes.get() == 2 && parent == 2 {
            match self.fault {
                Fault::ChangedName => entries[0].name = "z.FIT".into(),
                Fault::BecameFolder => entries[0].folder = true,
                _ => {}
            }
        }
        Ok(entries)
    }

    fn read(&self, id: u32, size: usize) -> Result<Vec<u8>> {
        assert_eq!(size, 3);
        self.last_read.set(Some(id));
        if self.fault == Fault::ChangedBytes && self.refreshes.get() == 2 && id == 5 {
            return Ok(vec![0, 0, 1]);
        }
        Ok(self.payloads[&id].clone())
    }
}

fn watch(offset: u32) -> Fake {
    Fake {
        folders: BTreeMap::from([
            (ROOT, vec![(offset + 1, "Garmin", true)]),
            (
                offset + 1,
                vec![
                    (offset + 2, "WORKOUTS", true),
                    (offset + 3, "NewFiles", true),
                    (offset + 4, "Activity", true),
                ],
            ),
            (
                offset + 2,
                vec![
                    (offset + 5, "Z.fit", false),
                    (offset + 6, "Scheduled", true),
                    (offset + 7, "file.fit.bak", false),
                ],
            ),
            (offset + 3, vec![]),
            (offset + 6, vec![(offset + 8, "Week 1", true)]),
            (offset + 8, vec![(offset + 9, "Race.FIT", false)]),
        ]),
        payloads: BTreeMap::from([(offset + 5, vec![0, 255, 1]), (offset + 9, vec![2, 3, 4])]),
        ..Fake::default()
    }
}

fn inspect(fake: Fake) -> Result<Snapshot> {
    scan_connected(identify(vec![("unit".into(), fake)])?, "unit")
}

#[test]
fn discovery_and_scan_require_unambiguous_serials() {
    // Invalid selectors must return before loading libmtp or touching USB.
    for target in [None, Some(""), Some(" "), Some("0000"), Some("unknown")] {
        assert!(matches!(
            scan(target),
            Err(GarminError::InvalidParameter(_))
        ));
    }
    assert!(identify::<Fake>(vec![]).is_err());
    assert!(identify(vec![("".into(), watch(0))]).is_err());
    assert!(identify(vec![("A".into(), watch(0)), ("A".into(), watch(20))]).is_err());
    let devices = identify(vec![("A".into(), watch(0))]).unwrap();
    assert!(scan_connected(devices, "B").is_err());
}

#[test]
fn selects_by_serial_and_reacquires_handles_on_reconnect() {
    for offset in [0, 100] {
        let mut other = watch(0);
        other.folders.clear();
        let devices = identify(vec![("A".into(), other), ("B".into(), watch(offset))]).unwrap();
        let snapshot = scan_connected(devices, "B").unwrap();
        assert_eq!(snapshot.device, "B");
        assert_eq!(snapshot.storage, "mtp-00010001");
        assert_eq!(
            snapshot.files,
            vec![
                (
                    "GARMIN/Workouts/Scheduled/Week 1/Race.FIT".to_owned(),
                    vec![2, 3, 4]
                ),
                ("GARMIN/Workouts/Z.fit".to_owned(), vec![0, 255, 1]),
            ]
        );
    }
}

#[test]
fn distinguishes_empty_from_missing_and_incomplete_trees() {
    let mut empty = watch(0);
    empty.folders.insert(2, vec![]);
    assert!(inspect(empty).unwrap().files.is_empty());
    let mut missing = watch(0);
    missing.folders.insert(1, vec![]);
    assert!(inspect(missing).is_err());
    let mut interrupted = watch(0);
    interrupted.folders.remove(&8);
    assert!(inspect(interrupted).is_err());
    let mut truncated = watch(0);
    truncated.payloads.insert(9, vec![1, 2]);
    assert!(inspect(truncated).is_err());
}

#[test]
fn rejects_aliases_cycles_and_unsafe_paths() {
    for entry in [
        (10, "z.FIT", false),
        (2, "cycle", true),
        (10, "..", true),
        (10, "../x.fit", false),
        (10, "x\\y.fit", false),
    ] {
        let mut fake = watch(0);
        fake.folders.get_mut(&2).unwrap().push(entry);
        assert!(inspect(fake).is_err());
    }
    let mut ambiguous = watch(0);
    ambiguous
        .folders
        .get_mut(&1)
        .unwrap()
        .push((10, "Workouts", true));
    assert!(inspect(ambiguous).is_err());
}

impl Writable for Fake {
    fn connection(&self) -> Connection {
        (1, 2, 3)
    }
    fn refresh(&self) -> Result<(String, u32)> {
        let n = self.refreshes.get() + 1;
        self.refreshes.set(n);
        match (self.fault, n) {
            (Fault::DifferentSerial, 2) => Ok(("other".into(), self.storage()?)),
            (Fault::DifferentStorage, 2) | (Fault::LostStorage, 3) => Ok(("unit".into(), 2)),
            _ => Ok(("unit".into(), self.storage()?)),
        }
    }

    fn upload(&mut self, storage: u32, parent: u32, name: &str, data: &[u8]) -> Result<()> {
        assert_eq!((storage, parent, name), (0x10001, 3, "new.FIT"));
        assert!(self.folders[&3].is_empty());
        self.writes += 1;
        if self.fault != Fault::NoChange {
            self.folders
                .get_mut(&3)
                .unwrap()
                .push((10, "new.FIT", false));
            self.payloads.insert(10, data.to_vec());
            if self.fault == Fault::CorruptUpload {
                self.payloads.get_mut(&10).unwrap()[0] ^= 1;
            }
        }
        self.finish()
    }

    fn delete(&mut self, id: u32) -> Result<()> {
        assert_eq!(id, 5);
        assert_eq!(self.last_read.get(), Some(id));
        self.writes += 1;
        if self.fault != Fault::NoChange {
            self.folders.get_mut(&2).unwrap().retain(|e| e.0 != id);
            self.payloads.remove(&id);
        }
        self.finish()
    }
}

impl Fake {
    fn finish(&mut self) -> Result<()> {
        match self.fault {
            Fault::Interrupted => return Err(error("disconnected")),
            Fault::ExtraStaged => self.folders.get_mut(&3).unwrap().push((11, "other", false)),
            Fault::ChangedInventory => self.payloads.get_mut(&9).unwrap()[0] ^= 1,
            _ => {}
        }
        Ok(())
    }

    fn change(&mut self, change: Change<'_>) -> Result<()> {
        let original = inspect(watch(0))?;
        let data = match change {
            Change::Stage(_) => &[5, 6, 7],
            Change::Remove(_) => &[0, 255, 1],
        };
        change.validate("unit", "mtp-00010001", data, &original)?;
        let writes = self.writes;
        let mut calls = 0;
        let result = change.apply(self, data, &original, || {
            calls += 1;
            Ok(())
        });
        assert_eq!(calls, self.writes - writes);
        result
    }
}

const STAGE: Change<'static> = Change::Stage("new.FIT");
const REMOVE: Change<'static> = Change::Remove("Z.fit");

#[test]
fn callback_failure_leaves_the_watch_untouched() {
    let snapshot = inspect(watch(0)).unwrap();
    for (change, bytes) in [(STAGE, [5, 6, 7]), (REMOVE, [0, 255, 1])] {
        let mut fake = watch(0);
        let mut calls = 0;
        let result = change.apply(&mut fake, &bytes, &snapshot, || {
            calls += 1;
            Err(error("journal failed"))
        });
        assert!(matches!(result, Err(GarminError::Other(message)) if message == "journal failed"));
        assert_eq!(calls, 1);
        assert_eq!(fake.writes, 0);
        assert_eq!(fake.refreshes.get(), 2);
        assert!(fake.folders[&3].is_empty());
        assert_eq!(fake.payloads, watch(0).payloads);
    }
}

#[test]
fn preflight_is_read_only_and_writes_repeat_the_checks() {
    let snapshot = inspect(watch(0)).unwrap();
    let mut fake = watch(0);
    STAGE.prepare(&fake, &[5, 6, 7], &snapshot).unwrap();
    assert!(Change::Stage("z.FIT")
        .prepare(&fake, &[5, 6, 7], &snapshot)
        .is_err());
    fake.folders.insert(3, vec![(10, "pending.tmp", false)]);
    assert!(fake.change(STAGE).is_err());
    assert_eq!(fake.writes, 0);

    let mut fake = watch(0);
    REMOVE.prepare(&fake, &[0, 255, 1], &snapshot).unwrap();
    assert_eq!(fake.last_read.get(), Some(5));
    fake.payloads.insert(5, vec![1, 2, 3]);
    assert!(fake.change(REMOVE).is_err());
    assert_eq!(fake.writes, 0);

    let mut fake = watch(0);
    fake.fault = Fault::ChangedBytes;
    assert!(REMOVE.prepare(&fake, &[0, 255, 1], &snapshot).is_err());
    assert_eq!(fake.writes, 0);
}

#[test]
fn stages_one_exact_file_and_removes_only_a_direct_workout() {
    let mut fake = watch(0);
    fake.change(STAGE).unwrap();
    assert_eq!(fake.writes, 1);
    assert_eq!(fake.payloads[&10], [5, 6, 7]);
    assert_eq!(
        staging_names(&fake, "unit", "mtp-00010001").unwrap(),
        ["new.FIT"]
    );
    assert!(fake.change(REMOVE).is_err());
    assert_eq!(fake.writes, 1);

    let mut fake = watch(0);
    fake.change(REMOVE).unwrap();
    assert_eq!(fake.writes, 1);
    assert!(!fake.payloads.contains_key(&5));
    assert_eq!(fake.payloads[&9], [2, 3, 4]);
    assert_eq!(fake.folders[&2].len(), 2);
}

#[test]
fn rejects_unsafe_inputs_before_discovery() {
    let unexpected = |_| -> Result<()> { panic!("unexpected write callback") };
    let snapshot = inspect(watch(0)).unwrap();
    let storage = &snapshot.storage;
    let data = &[0, 255, 1];
    for name in [
        "",
        ".fit",
        "../escape.fit",
        "dir/file.fit",
        "dir\\file.fit",
        "x:alt.fit",
        "bad\0.fit",
        "bad?.fit",
        "bad.fit ",
        " new.fit",
        "bad.fit.bak",
        "AUX.fit",
        "com1.FIT",
        "Workout",
        "foo..fit",
        "é.fit",
    ] {
        assert!(preflight("unit", storage, name, data, &snapshot, true).is_err());
        assert!(stage("unit", storage, name, data, &snapshot, unexpected).is_err());
    }
    for path in [
        "GARMIN/Activity/Z.fit",
        "GARMIN/NewFiles/Z.fit",
        "GARMIN/Workouts/z.fit",
        "GARMIN/Workouts/../Z.fit",
        "GARMIN/Workouts//Z.fit",
        "/GARMIN/Workouts/Z.fit",
        "GARMIN/Workouts/Scheduled/Week 1/Race.FIT",
    ] {
        assert!(preflight("unit", storage, path, data, &snapshot, false).is_err());
        assert!(remove_exact("unit", storage, path, data, &snapshot, unexpected).is_err());
    }
    assert!(remove_exact(
        "unit",
        storage,
        "GARMIN/Workouts/Z.fit",
        &[0],
        &snapshot,
        unexpected
    )
    .is_err());
    assert!(stage("unit", storage, "new.fit", &[], &snapshot, unexpected).is_err());
    assert!(stage("other", storage, "new.fit", data, &snapshot, unexpected).is_err());
    assert!(stage("unit", "other", "new.fit", data, &snapshot, unexpected).is_err());
    assert!(staging("", storage).is_err());
}

#[test]
fn rejects_busy_ambiguous_or_missing_staging_and_workout_collisions() {
    for change in [STAGE, REMOVE] {
        for entry in [
            (10, "pending.tmp", false),
            (10, "folder", true),
            (10, "NEW.fit", false),
        ] {
            let mut fake = watch(0);
            fake.folders.insert(3, vec![entry]);
            assert!(fake.change(change).is_err());
            assert_eq!(fake.writes, 0);
        }
        let mut fake = watch(0);
        fake.folders.remove(&3);
        assert!(fake.change(change).is_err());
        assert_eq!(fake.writes, 0);
    }
    let mut fake = watch(0);
    assert!(fake.change(Change::Stage("z.FIT")).is_err());
    fake.folders
        .insert(3, vec![(10, "one", false), (11, "ONE", false)]);
    assert!(staging_names(&fake, "unit", "mtp-00010001").is_err());
    fake.folders.insert(3, vec![(10, "folder", true)]);
    assert!(staging_names(&fake, "unit", "mtp-00010001").is_err());
    assert_eq!(fake.writes, 0);
}

#[test]
fn stale_inventory_identity_and_last_moment_replacements_prevent_writes() {
    for change in [STAGE, REMOVE] {
        let mut fake = watch(0);
        fake.payloads.insert(9, vec![1, 2, 3]);
        assert!(fake.change(change).is_err());
        assert_eq!(fake.writes, 0);
        for fault in [Fault::DifferentSerial, Fault::DifferentStorage] {
            let mut fake = watch(0);
            fake.fault = fault;
            assert!(fake.change(change).is_err());
            assert_eq!(fake.writes, 0);
        }
    }
    for fault in [Fault::ChangedBytes, Fault::ChangedName, Fault::BecameFolder] {
        let mut fake = watch(0);
        fake.fault = fault;
        assert!(fake.change(REMOVE).is_err());
        assert_eq!(fake.writes, 0);
    }
}

#[test]
fn failed_writes_or_verification_never_trigger_retries_or_cleanup() {
    for change in [STAGE, REMOVE] {
        for fault in [
            Fault::NoChange,
            Fault::Interrupted,
            Fault::ExtraStaged,
            Fault::ChangedInventory,
            Fault::LostStorage,
        ] {
            let mut fake = watch(0);
            fake.fault = fault;
            assert!(fake.change(change).is_err());
            assert_eq!(fake.writes, 1);
        }
    }
    let mut fake = watch(0);
    fake.fault = Fault::CorruptUpload;
    assert!(fake.change(STAGE).is_err());
    assert_eq!(fake.writes, 1);
}
