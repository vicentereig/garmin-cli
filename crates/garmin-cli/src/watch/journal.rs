//! Durable per-device operation journal for authorized USB workout restore/remove.
//!
//! Each device serial is isolated under a SHA-256 directory inside a private root
//! outside any backup directory. At most one unresolved intent may exist per serial;
//! any interrupted or corrupted journal state blocks further operations until inspected.

use crate::{GarminError, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

const VERSION: u8 = 2;
const PENDING_FILE: &str = "pending.json";
const COMPLETED_DIR: &str = "completed";
const MAX_RECORD_BYTES: u64 = 256 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Intent {
    pub(super) operation_id: String,
    pub(super) baseline: String,
    pub(super) authorization: String,
    pub(super) device: String,
    pub(super) storage: String,
    pub(super) action: String,
    pub(super) key: String,
    pub(super) sha256: String,
    pub(super) backup: String,
    pub(super) path: String,
    pub(super) staged_name: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingRecord {
    version: u8,
    device_sha256: String,
    started_utc: DateTime<Utc>,
    intent: Intent,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompletedRecord {
    version: u8,
    device_sha256: String,
    started_utc: DateTime<Utc>,
    finished_utc: DateTime<Utc>,
    intent: Intent,
}

fn blocked(message: &str) -> GarminError {
    GarminError::invalid_response(message)
}

fn device_hash(device: &str) -> String {
    format!("{:x}", Sha256::digest(device.as_bytes()))
}

fn validate_device(device: &str) -> Result<()> {
    if device.trim().is_empty() || device.chars().any(char::is_control) {
        return Err(GarminError::invalid_param(
            "Select a valid non-empty Garmin USB device serial for the journal.",
        ));
    }
    Ok(())
}

fn validate_hex(field: &str, value: &str, len: usize) -> Result<()> {
    if value.len() != len
        || !value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(GarminError::invalid_param(format!(
            "Journal {field} must contain exactly {len} lowercase hexadecimal digits."
        )));
    }
    Ok(())
}

fn validate_scope(authorization: &str, action: &str) -> Result<()> {
    validate_hex("authorization", authorization, 64)?;
    if !matches!(action, "restore" | "remove") {
        return Err(GarminError::invalid_param(
            "Unsupported journal action. Expected restore or remove.",
        ));
    }
    Ok(())
}

fn validate_intent(intent: &Intent) -> Result<()> {
    validate_device(&intent.device)?;
    validate_scope(&intent.authorization, &intent.action)?;
    validate_hex("operation_id", &intent.operation_id, 32)?;
    validate_hex("baseline", &intent.baseline, 64)?;
    validate_hex("sha256", &intent.sha256, 64)?;
    for (name, value) in [
        ("storage", &intent.storage),
        ("key", &intent.key),
        ("backup", &intent.backup),
        ("path", &intent.path),
    ] {
        if value.trim().is_empty() || value.chars().any(char::is_control) {
            return Err(GarminError::invalid_param(format!(
                "Journal intent field '{name}' must be non-empty and free of control characters."
            )));
        }
    }
    if intent.action == "remove" {
        if !intent.staged_name.is_empty() {
            return Err(GarminError::invalid_param(
                "Removal requires an empty staged_name.",
            ));
        }
    } else if !intent.staged_name.strip_suffix(".FIT").is_some_and(|stem| {
        stem.len() == 8
            && stem
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_lowercase())
    }) {
        return Err(GarminError::invalid_param(
            "Restore staged_name must be eight uppercase hexadecimal digits followed by .FIT.",
        ));
    }
    Ok(())
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    normalized.push(component.as_os_str());
                }
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

fn resolve_existing_prefix(path: &Path) -> Result<PathBuf> {
    let mut tail = Vec::new();
    let mut current = path;
    loop {
        match fs::symlink_metadata(current) {
            Ok(_) => {
                let mut resolved = current.canonicalize()?;
                for component in tail.into_iter().rev() {
                    resolved.push(component);
                }
                return Ok(normalize_lexical(&resolved));
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let Some(name) = current.file_name() else {
                    return Ok(normalize_lexical(path));
                };
                tail.push(name.to_os_string());
                match current.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => current = parent,
                    _ if path.is_relative() => {
                        let mut resolved = Path::new(".").canonicalize()?;
                        for component in tail.into_iter().rev() {
                            resolved.push(component);
                        }
                        return Ok(normalize_lexical(&resolved));
                    }
                    _ => return Ok(normalize_lexical(path)),
                }
            }
            Err(err) => return Err(err.into()),
        }
    }
}

fn reject_inside_backup(root: &Path, backup: &str) -> Result<()> {
    let backup_path = Path::new(backup);
    if root.is_absolute() == backup_path.is_absolute()
        && normalize_lexical(root).starts_with(normalize_lexical(backup_path))
    {
        return Err(GarminError::invalid_param(
            "Choose a private journal root outside the backup directory.",
        ));
    }
    if fs::symlink_metadata(backup_path).is_ok() {
        if let Ok(canonical_backup) = backup_path.canonicalize() {
            let resolved_root = resolve_existing_prefix(root)?;
            if resolved_root.starts_with(&canonical_backup) {
                return Err(GarminError::invalid_param(
                    "Choose a private journal root outside the backup directory.",
                ));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn effective_uid() -> u32 {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: POSIX geteuid takes no arguments and cannot fail.
    unsafe { geteuid() }
}

fn check_root_path(dir: &Path, create: bool) -> Result<()> {
    if dir.as_os_str().is_empty() || dir.components().any(|c| c == Component::ParentDir) {
        return Err(GarminError::invalid_param(
            "Choose a non-empty journal path without '..' components.",
        ));
    }
    let mut path = PathBuf::new();
    for component in std::path::absolute(dir)?.components() {
        path.push(component);
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if !create {
                    break;
                }
                // Validate each newly encountered parent before descending, even
                // if another process won mkdir in a shared temporary directory.
                create_private_dir(&path)?;
                // Persist each new directory entry before any USB mutation.
                // The validated parent may be the system temporary directory.
                #[cfg(unix)]
                if let Some(parent) = path.parent() {
                    let parent = parent.canonicalize()?;
                    open_verified(&parent, &fs::symlink_metadata(&parent)?)?.sync_all()?;
                }
                fs::symlink_metadata(&path)?
            }
            Err(err) => return Err(err.into()),
        };
        // Apple exposes the system temporary roots via /private.
        #[cfg(target_os = "macos")]
        if meta.is_symlink()
            && matches!(path.to_str(), Some("/var" | "/tmp"))
            && path.canonicalize()? == Path::new("/private").join(path.strip_prefix("/").unwrap())
        {
            continue;
        }
        if !meta.is_dir() {
            return Err(GarminError::invalid_param(
                "Choose a journal directory without symbolic links or non-directory components.",
            ));
        }
        // Only the owner (or root) may replace an entry in a sticky temporary directory.
        #[cfg(unix)]
        if (meta.uid() != effective_uid() && meta.uid() != 0)
            || (meta.mode() & 0o022 != 0 && meta.mode() & 0o1000 == 0)
        {
            return Err(blocked(
                "Unsafe journal path. Check ancestor ownership and write permissions.",
            ));
        }
    }
    Ok(())
}

fn path_entry_exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err.into()),
    }
}

fn check_not_in_backup_tree(root: &Path) -> Result<()> {
    for (depth, ancestor) in root
        .ancestors()
        .filter(|p| !p.as_os_str().is_empty())
        .enumerate()
    {
        if !path_entry_exists(ancestor)? {
            continue;
        }
        let has_manifest = path_entry_exists(&ancestor.join("manifest.json"))?
            || path_entry_exists(&ancestor.join("manifest.partial"))?;
        if has_manifest && (depth == 0 || path_entry_exists(&ancestor.join("0.fit"))?) {
            return Err(GarminError::invalid_param(
                "Choose a private journal root outside any backup directory.",
            ));
        }
    }
    Ok(())
}

fn check_private_dir(dir: &Path) -> Result<fs::Metadata> {
    let meta = fs::symlink_metadata(dir)?;
    if !meta.is_dir() {
        return Err(blocked(
            "Expected a private journal directory without symbolic links.",
        ));
    }
    #[cfg(unix)]
    if meta.uid() != effective_uid() || meta.mode() & 0o7777 != 0o700 {
        return Err(blocked(
            "Journal directories must belong to the current user with permissions 0700.",
        ));
    }
    Ok(meta)
}

fn create_private_dir(dir: &Path) -> Result<bool> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(dir) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(err) => Err(err.into()),
    }
}

fn verify_identity(expected: &fs::Metadata, actual: &fs::Metadata) -> Result<()> {
    #[cfg(unix)]
    if expected.dev() != actual.dev() || expected.ino() != actual.ino() {
        return Err(blocked(
            "Journal path changed during access. Stop and inspect the journal.",
        ));
    }
    Ok(())
}

fn open_verified(path: &Path, expected: &fs::Metadata) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    // Use O_NOFOLLOW where supported by the watch backend, in addition to
    // comparing the opened inode with symlink_metadata before using the handle.
    #[cfg(target_os = "macos")]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut options, 0x100);
    #[cfg(target_os = "linux")]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut options, 0o400000);
    let file = options.open(path)?;
    verify_identity(expected, &file.metadata()?)?;
    Ok(file)
}

fn sync_dir(dir: &Path) -> Result<()> {
    open_verified(dir, &check_private_dir(dir)?)?.sync_all()?;
    Ok(())
}

fn check_record(meta: &fs::Metadata) -> Result<()> {
    if !meta.is_file() {
        return Err(blocked(
            "Journal records must be regular files without symbolic links.",
        ));
    }
    #[cfg(unix)]
    if meta.uid() != effective_uid() || meta.nlink() != 1 || meta.mode() & 0o7777 != 0o600 {
        return Err(blocked(
            "Journal records must belong to the current user, have exactly one link and permissions 0600.",
        ));
    }
    Ok(())
}

fn write_exclusive_file(path: &Path, bytes: &[u8]) -> Result<()> {
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        return Err(blocked("USB journal record exceeds the size limit."));
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(|err| {
        if err.kind() == io::ErrorKind::AlreadyExists {
            blocked("USB journal record already exists. Refusing to overwrite it.")
        } else {
            err.into()
        }
    })?;
    check_record(&file.metadata()?)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    let meta = fs::symlink_metadata(path)?;
    check_record(&meta)?;
    verify_identity(&meta, &file.metadata()?)
}

fn read_private_file(path: &Path) -> Result<Vec<u8>> {
    let meta = fs::symlink_metadata(path)?;
    check_record(&meta)?;
    let file = open_verified(path, &meta)?;
    let opened = file.metadata()?;
    check_record(&opened)?;
    if opened.len() == 0 || opened.len() > MAX_RECORD_BYTES {
        return Err(blocked(
            "Corrupted or incomplete USB journal record. Operations are blocked until inspected.",
        ));
    }
    let mut bytes = Vec::new();
    file.take(MAX_RECORD_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != opened.len() {
        return Err(blocked(
            "Journal record size changed while reading. Operations are blocked.",
        ));
    }
    Ok(bytes)
}

fn read_pending_record(path: &Path, device: &str, expected_hash: &str) -> Result<PendingRecord> {
    let bytes = read_private_file(path)?;
    let record: PendingRecord = serde_json::from_slice(&bytes).map_err(|_| {
        blocked(
            "Interrupted or corrupted pending USB journal entry. Preserve the journal and inspect device state.",
        )
    })?;
    if record.version != VERSION
        || record.device_sha256 != expected_hash
        || record.intent.device != device
    {
        return Err(blocked(
            "Pending USB journal entry does not match this device or schema version.",
        ));
    }
    validate_intent(&record.intent)?;
    Ok(record)
}

#[derive(Default)]
struct History {
    operation_ids: HashSet<String>,
    scopes: HashMap<String, Sequence>,
}

#[derive(Default)]
struct Sequence {
    restored: Option<DateTime<Utc>>,
    removed: Option<DateTime<Utc>>,
}

impl History {
    fn load(dir: &Path, device: &str, hash: &str) -> Result<Self> {
        check_private_dir(dir)?;
        let mut history = Self::default();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let bytes = read_private_file(&path)?;
            let record: CompletedRecord = serde_json::from_slice(&bytes).map_err(|_| {
                blocked("Unreadable or obsolete completed USB journal entry. Preserve the journal and inspect device state.")
            })?;
            let intent = record.intent;
            validate_intent(&intent)?;
            if record.version != VERSION || record.device_sha256 != hash || intent.device != device
            {
                return Err(blocked(
                    "Completed USB journal entry does not match this device or schema version.",
                ));
            }
            if entry.file_name() != std::ffi::OsStr::new(&format!("{}.json", intent.operation_id))
                || !history.operation_ids.insert(intent.operation_id)
            {
                return Err(blocked(
                    "Unexpected audit filename or duplicate USB operation ID.",
                ));
            }
            if record.finished_utc < record.started_utc {
                return Err(blocked(
                    "Completed USB journal entry finishes before it starts.",
                ));
            }
            let sequence = history.scopes.entry(intent.authorization).or_default();
            let duplicate = if intent.action == "restore" {
                sequence.restored.replace(record.finished_utc)
            } else {
                sequence.removed.replace(record.started_utc)
            };
            if duplicate.is_some() {
                return Err(blocked("Duplicate completed USB operation for this authorization. Inspect the journal."));
            }
        }
        // Directory enumeration is unordered. Compare the end of restore to the start of removal.
        for sequence in history.scopes.values() {
            if let Some(removed) = sequence.removed {
                if sequence.restored.is_none_or(|restored| restored > removed) {
                    return Err(blocked("USB journal contains a removal without a prior completed restore for its authorization."));
                }
            }
        }
        Ok(history)
    }

    fn check(&self, authorization: &str, action: &str, start: DateTime<Utc>) -> Result<()> {
        let Some(sequence) = self.scopes.get(authorization) else {
            return if action == "restore" {
                Ok(())
            } else {
                Err(blocked(
                    "Removal requires a completed restore for this device and authorization.",
                ))
            };
        };
        if action == "restore" {
            return Err(blocked("A restore has already completed for this authorization. Repeat restores are blocked."));
        }
        if sequence.removed.is_some() {
            return Err(blocked("Removal has already completed for this authorization. Repeat removals are blocked."));
        }
        if sequence.restored.is_none_or(|restored| restored > start) {
            return Err(blocked("Removal must start after the authorized restore completes. Check the system clock and journal."));
        }
        Ok(())
    }

    fn check_record(&self, record: &PendingRecord) -> Result<()> {
        let intent = &record.intent;
        if self.operation_ids.contains(&intent.operation_id) {
            return Err(blocked("USB operation ID was already completed. Preserve the journal and inspect device state."));
        }
        self.check(&intent.authorization, &intent.action, record.started_utc)
    }
}

/// Keep the directory handle alive through inspection, transition and fsync. Unlike
/// pending.json, its inode persists across operations and needs no lock-file creation.
struct LockedJournal {
    dir: PathBuf,
    lock: File,
    history: History,
    pending: Option<PendingRecord>,
}

impl LockedJournal {
    fn open(root: &Path, device: &str, create: bool) -> Result<Option<Self>> {
        if !cfg!(unix) {
            return Err(blocked(
                "USB journaling requires Unix ownership and directory locking.",
            ));
        }
        validate_device(device)?;
        check_root_path(root, false)?;
        check_not_in_backup_tree(root)?;
        if !path_entry_exists(root)? {
            if !create {
                return Ok(None);
            }
            check_root_path(root, true)?;
            check_not_in_backup_tree(root)?;
        }
        check_private_dir(root)?;
        let hash = device_hash(device);
        let dir = root.join(&hash);
        if !path_entry_exists(&dir)? {
            if !create {
                return Ok(None);
            }
            create_private_dir(&dir)?;
        }
        let meta = check_private_dir(&dir)?;
        let lock = open_verified(&dir, &meta)?;
        lock.lock()
            .map_err(|err| blocked(&format!("Cannot lock the per-device USB journal: {err}")))?;
        verify_identity(&meta, &check_private_dir(&dir)?)?;

        let mut history = History::default();
        let mut pending = None;
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            match entry.file_name().to_str() {
                Some(PENDING_FILE) => pending = Some(read_pending_record(&entry.path(), device, &hash)?),
                Some(COMPLETED_DIR) => history = History::load(&entry.path(), device, &hash)?,
                _ => return Err(blocked("Unexpected USB journal artifact. Preserve the journal and inspect device state.")),
            }
        }
        if let Some(record) = &pending {
            history.check_record(record)?;
        }
        Ok(Some(Self {
            dir,
            lock,
            history,
            pending,
        }))
    }

    fn require_idle(&self) -> Result<()> {
        if self.pending.is_some() {
            return Err(blocked("An unresolved USB operation exists for this device. Reconcile it before starting another operation."));
        }
        Ok(())
    }
}

/// Hold a separate lock across the entire transfer, including network checks.
/// Journal transitions take their own shorter lock inside this one.
pub(super) fn transfer_lock(root: &Path, device: &str) -> Result<File> {
    validate_device(device)?;
    check_root_path(root, true)?;
    check_private_dir(root)?;
    check_not_in_backup_tree(root)?;
    let dir = root.join(format!("transfer-{}", device_hash(device)));
    create_private_dir(&dir)?;
    let meta = check_private_dir(&dir)?;
    let lock = open_verified(&dir, &meta)?;
    lock.try_lock()
        .map_err(|_| blocked("A wireless or USB transfer is already active for this device."))?;
    verify_identity(&meta, &check_private_dir(&dir)?)?;
    if pending(root, device)?.is_some() {
        return Err(blocked(
            "Pending USB operation. Run watch workouts reconcile before transferring again",
        ));
    }
    Ok(lock)
}

/// Read-only preview. Begin rechecks the sequence while holding the device lock.
pub(super) fn check_sequence(
    root: &Path,
    device: &str,
    authorization: &str,
    action: &str,
) -> Result<()> {
    validate_scope(authorization, action)?;
    let Some(journal) = LockedJournal::open(root, device, false)? else {
        return History::default().check(authorization, action, Utc::now());
    };
    journal.require_idle()?;
    journal.history.check(authorization, action, Utc::now())
}

pub(super) fn begin(root: &Path, intent: &Intent) -> Result<()> {
    validate_intent(intent)?;
    check_root_path(root, false)?;
    reject_inside_backup(root, &intent.backup)?;
    // Only the first restore may need to create directories. Missing history
    // must block a removal without leaving any filesystem changes.
    let Some(journal) = LockedJournal::open(root, &intent.device, intent.action == "restore")?
    else {
        return Err(blocked(
            "Removal requires a completed restore for this device and authorization.",
        ));
    };
    journal.require_idle()?;
    let record = PendingRecord {
        version: VERSION,
        device_sha256: device_hash(&intent.device),
        started_utc: Utc::now(),
        intent: intent.clone(),
    };
    journal.history.check_record(&record)?;
    write_exclusive_file(
        &journal.dir.join(PENDING_FILE),
        &serde_json::to_vec_pretty(&record)?,
    )?;
    journal.lock.sync_all()?;
    sync_dir(root)
}

/// Read an unresolved intent without creating any files or directories.
pub(super) fn pending(root: &Path, device: &str) -> Result<Option<Intent>> {
    Ok(LockedJournal::open(root, device, false)?
        .and_then(|journal| journal.pending)
        .map(|record| record.intent))
}

pub(super) fn finish(root: &Path, intent: &Intent) -> Result<()> {
    validate_intent(intent)?;
    check_root_path(root, false)?;
    reject_inside_backup(root, &intent.backup)?;
    let missing = || blocked("No pending USB operation journal entry exists for this device.");
    let journal = LockedJournal::open(root, &intent.device, false)?.ok_or_else(missing)?;
    let record = journal.pending.ok_or_else(missing)?;
    if record.intent != *intent {
        return Err(blocked(
            "Pending USB operation ID or intent does not match. Refusing to finish a different operation.",
        ));
    }
    let finished_utc = Utc::now();
    if finished_utc < record.started_utc {
        return Err(blocked(
            "USB operation finish precedes its start. Check the system clock.",
        ));
    }
    let completed = CompletedRecord {
        version: VERSION,
        device_sha256: record.device_sha256,
        started_utc: record.started_utc,
        finished_utc,
        intent: record.intent,
    };
    let completed_dir = journal.dir.join(COMPLETED_DIR);
    if create_private_dir(&completed_dir)? {
        journal.lock.sync_all()?;
    }
    check_private_dir(&completed_dir)?;
    let path = completed_dir.join(format!("{}.json", intent.operation_id));
    write_exclusive_file(&path, &serde_json::to_vec_pretty(&completed)?)?;
    sync_dir(&completed_dir)?;
    fs::remove_file(journal.dir.join(PENDING_FILE))?;
    journal.lock.sync_all()?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};
    use std::thread;

    fn private_tempdir() -> tempfile::TempDir {
        use std::os::unix::fs::PermissionsExt;
        tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    #[test]
    fn transfer_excludes_competitors_and_preserves_pending_on_unlock() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("journal");
        let intent = sample_intent("one", "restore", &tmp.path().join("backup"));
        let lock = transfer_lock(&root, "one").unwrap();
        assert!(transfer_lock(&root, "one").is_err());
        assert!(transfer_lock(&root, "two").is_ok());
        begin(&root, &intent).unwrap();
        drop(lock);
        assert!(transfer_lock(&root, "one").is_err());
        finish(&root, &intent).unwrap();
        assert!(transfer_lock(&root, "one").is_ok());
    }

    fn sample_intent(device: &str, action: &str, backup: &Path) -> Intent {
        Intent {
            operation_id: format!("{:032x}", rand::random::<u128>()),
            authorization: "a".repeat(64),
            baseline: "b".repeat(64),
            device: device.to_owned(),
            storage: "mtp-00010001".to_owned(),
            action: action.to_owned(),
            key: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned(),
            sha256: "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210".to_owned(),
            backup: backup.display().to_string(),
            path: "GARMIN/Workouts/1.fit".to_owned(),
            staged_name: if action == "restore" {
                "A0123BCD.FIT".into()
            } else {
                String::new()
            },
        }
    }

    fn completed_records(root: &Path, device: &str) -> Vec<CompletedRecord> {
        let dir = root.join(device_hash(device)).join(COMPLETED_DIR);
        let mut records = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let bytes = fs::read(entry.path()).unwrap();
            records.push(serde_json::from_slice(&bytes).unwrap());
        }
        records
    }

    #[test]
    fn pending_on_missing_root_returns_none_without_creating_root() {
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        assert!(!root.exists());
        assert_eq!(pending(&root, "test-watch-01").unwrap(), None);
        assert!(!root.exists());
    }

    #[test]
    fn begin_pending_finish_preserves_multiple_completed_audit_logs() {
        let tmp = private_tempdir();
        let backup = tmp.path().join("backup-snapshot");
        fs::create_dir(&backup).unwrap();
        let root = tmp.path().join("watch-journal");

        let first = sample_intent("test-watch-01", "restore", &backup);
        let mut second = sample_intent("test-watch-01", "remove", &backup);
        second.path = "GARMIN/Workouts/2.fit".to_owned();

        begin(&root, &first).unwrap();
        assert_eq!(
            pending(&root, "test-watch-01").unwrap(),
            Some(first.clone())
        );
        finish(&root, &first).unwrap();
        assert_eq!(pending(&root, "test-watch-01").unwrap(), None);
        assert!(finish(&root, &first).is_err());

        begin(&root, &second).unwrap();
        assert_eq!(
            pending(&root, "test-watch-01").unwrap(),
            Some(second.clone())
        );
        finish(&root, &second).unwrap();
        assert_eq!(pending(&root, "test-watch-01").unwrap(), None);

        assert!(begin(&root, &first).is_err());
        assert!(begin(&root, &second).is_err());

        let logs = completed_records(&root, "test-watch-01");
        assert_eq!(logs.len(), 2);
        assert_eq!(logs.iter().filter(|r| r.intent == first).count(), 1);
        assert_eq!(logs.iter().filter(|r| r.intent == second).count(), 1);
    }

    #[test]
    fn preview_and_begin_allow_one_restore_then_one_remove_per_authorization() {
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        let backup = tmp.path().join("backup");
        let restore = sample_intent("watch", "restore", &backup);
        let remove = sample_intent("watch", "remove", &backup);
        let preview = |intent: &Intent| {
            check_sequence(&root, &intent.device, &intent.authorization, &intent.action)
        };
        let reject = |intent: &Intent| {
            assert!(preview(intent).is_err());
            assert!(begin(&root, intent).is_err());
            assert_eq!(pending(&root, &intent.device).unwrap(), None);
        };

        preview(&restore).unwrap();
        reject(&remove);
        assert!(!root.exists());
        begin(&root, &restore).unwrap();
        assert!(preview(&remove).is_err());
        assert!(preview(&restore).is_err());
        finish(&root, &restore).unwrap();
        reject(&sample_intent("watch", "restore", &backup));
        reject(&sample_intent("other", "remove", &backup));
        assert!(!root.join(device_hash("other")).exists());

        let mut other = sample_intent("watch", "remove", &backup);
        other.authorization = "c".repeat(64);
        reject(&other);
        preview(&remove).unwrap();
        begin(&root, &remove).unwrap();
        finish(&root, &remove).unwrap();
        reject(&sample_intent("watch", "restore", &backup));
        reject(&sample_intent("watch", "remove", &backup));
        assert_eq!(completed_records(&root, "watch").len(), 2);

        let mut fresh = sample_intent("watch", "restore", &backup);
        fresh.authorization.clone_from(&other.authorization);
        preview(&fresh).unwrap();
        begin(&root, &fresh).unwrap();
        finish(&root, &fresh).unwrap();
        preview(&other).unwrap();
    }

    #[test]
    fn completed_id_cannot_be_reused_and_stale_finish_cannot_clear_a_new_intent() {
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        let first = sample_intent("watch", "restore", &tmp.path().join("backup"));
        begin(&root, &first).unwrap();
        finish(&root, &first).unwrap();

        let mut stale = first.clone();
        stale.authorization = "c".repeat(64);
        assert!(begin(&root, &stale).is_err());
        assert_eq!(pending(&root, "watch").unwrap(), None);
        let mut current = stale.clone();
        current.operation_id = "1".repeat(32);
        begin(&root, &current).unwrap();
        assert!(finish(&root, &first).is_err());
        assert!(finish(&root, &stale).is_err());
        assert_eq!(pending(&root, "watch").unwrap(), Some(current.clone()));
        finish(&root, &current).unwrap();
        assert_eq!(completed_records(&root, "watch").len(), 2);
    }

    #[test]
    fn concurrent_finishers_create_only_one_audit_entry() {
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        let intent = sample_intent("watch", "restore", &tmp.path().join("backup"));
        begin(&root, &intent).unwrap();
        let barrier = Barrier::new(8);
        thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        finish(&root, &intent).is_ok()
                    })
                })
                .collect();
            assert_eq!(
                workers
                    .into_iter()
                    .map(|w| w.join().unwrap())
                    .filter(|ok| *ok)
                    .count(),
                1
            );
        });
        assert_eq!(completed_records(&root, "watch").len(), 1);
        assert_eq!(pending(&root, "watch").unwrap(), None);
    }

    #[test]
    fn journal_lock_is_visible_to_another_process_and_is_device_specific() {
        const PROBE: &str = "GARMIN_JOURNAL_TEST_LOCK_PROBE";
        if std::env::var_os(PROBE).is_some() {
            let dir = File::open(".").unwrap();
            assert!(matches!(dir.try_lock(), Err(fs::TryLockError::WouldBlock)));
            return;
        }
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        let held = LockedJournal::open(&root, "watch", true).unwrap().unwrap();
        let other = sample_intent("other", "restore", &tmp.path().join("backup"));
        begin(&root, &other).unwrap();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .current_dir(&held.dir)
            .env(PROBE, "1")
            .arg("--exact")
            .arg(thread::current().name().unwrap())
            .output()
            .unwrap();
        let output = String::from_utf8_lossy(&result.stdout);
        assert!(
            result.status.success() && output.contains("1 passed"),
            "{output}"
        );
        drop(held);
        assert_eq!(pending(&root, "watch").unwrap(), None);
    }

    #[test]
    fn orphaned_duplicate_or_backdated_audits_block_the_device() {
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        let backup = tmp.path().join("backup");
        let restore = sample_intent("watch", "restore", &backup);
        let remove = sample_intent("watch", "remove", &backup);
        for intent in [&restore, &remove] {
            begin(&root, intent).unwrap();
            finish(&root, intent).unwrap();
        }
        let dir = root.join(device_hash("watch")).join(COMPLETED_DIR);
        let path = dir.join(format!("{}.json", remove.operation_id));
        let original = fs::read(&path).unwrap();
        let mut bad: CompletedRecord = serde_json::from_slice(&original).unwrap();
        bad.intent.authorization = "c".repeat(64);
        fs::write(&path, serde_json::to_vec(&bad).unwrap()).unwrap();
        assert!(pending(&root, "watch").is_err());
        bad.intent = remove.clone();
        bad.started_utc -= chrono::Duration::days(1);
        fs::write(&path, serde_json::to_vec(&bad).unwrap()).unwrap();
        assert!(pending(&root, "watch").is_err());
        fs::write(&path, original).unwrap();
        let mut duplicate = completed_records(&root, "watch").pop().unwrap();
        duplicate.intent.operation_id = "d".repeat(32);
        write_exclusive_file(
            &dir.join(format!("{}.json", duplicate.intent.operation_id)),
            &serde_json::to_vec(&duplicate).unwrap(),
        )
        .unwrap();
        assert!(pending(&root, "watch").is_err());
        assert!(check_sequence(&root, "watch", &"f".repeat(64), "restore").is_err());
    }

    #[test]
    fn pending_rejects_bad_names_and_a_completed_operation_left_after_interruption() {
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        let restore = sample_intent("watch", "restore", &tmp.path().join("backup"));
        begin(&root, &restore).unwrap();
        let path = root.join(device_hash("watch")).join(PENDING_FILE);
        let bytes = fs::read(&path).unwrap();
        let mut bad: PendingRecord = serde_json::from_slice(&bytes).unwrap();
        bad.intent.staged_name = "../ABCDE.FIT".into();
        fs::write(&path, serde_json::to_vec(&bad).unwrap()).unwrap();
        assert!(pending(&root, "watch").is_err());
        assert!(finish(&root, &restore).is_err());
        fs::write(&path, &bytes).unwrap();
        finish(&root, &restore).unwrap();

        // Simulate interruption after syncing the audit but before unlinking pending.json.
        write_exclusive_file(&path, &bytes).unwrap();
        assert!(pending(&root, "watch").is_err());
        assert!(finish(&root, &restore).is_err());
        assert!(check_sequence(&root, "watch", &restore.authorization, "remove").is_err());
        assert_eq!(fs::read(path).unwrap(), bytes);
        assert_eq!(completed_records(&root, "watch").len(), 1);
    }

    #[test]
    fn hard_linked_records_block_inspection_and_transitions() {
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        let backup = tmp.path().join("backup");
        let intent = sample_intent("watch", "restore", &backup);
        begin(&root, &intent).unwrap();
        let dir = root.join(device_hash("watch"));
        let alias = tmp.path().join("alias");
        fs::hard_link(dir.join(PENDING_FILE), &alias).unwrap();
        assert!(pending(&root, "watch").is_err());
        assert!(finish(&root, &intent).is_err());
        assert!(!dir.join(COMPLETED_DIR).exists());
        fs::remove_file(&alias).unwrap();
        finish(&root, &intent).unwrap();
        let audit = dir
            .join(COMPLETED_DIR)
            .join(format!("{}.json", intent.operation_id));
        fs::hard_link(audit, &alias).unwrap();
        assert!(pending(&root, "watch").is_err());
        assert!(begin(&root, &sample_intent("watch", "remove", &backup)).is_err());
        assert!(!dir.join(PENDING_FILE).exists());
    }

    #[test]
    fn rejects_invalid_actions_names_ids_and_digests_before_writing() {
        let tmp = private_tempdir();
        let root = tmp.path().join("journal");
        let backup = tmp.path().join("backup");
        let base = sample_intent("watch", "restore", &backup);
        for name in [
            "",
            "1234567.FIT",
            "123456789.FIT",
            "12345abc.FIT",
            "1234567G.FIT",
            "12345678.fit",
            "../ABCDE.FIT",
            "12345678.FIT\n",
        ] {
            let mut intent = base.clone();
            intent.staged_name = name.into();
            assert!(begin(&root, &intent).is_err());
        }
        let mut wrong = base.clone();
        wrong.action = "remove".into();
        assert!(validate_intent(&wrong).is_err());
        wrong.action = "upload".into();
        assert!(begin(&root, &wrong).is_err());
        assert!(check_sequence(&root, "watch", &base.authorization, "upload").is_err());
        assert!(check_sequence(&root, "watch", "", "restore").is_err());
        for value in [
            "a".repeat(31),
            "A".repeat(32),
            "z".repeat(32),
            "a".repeat(33),
        ] {
            let mut intent = base.clone();
            intent.operation_id = value.clone();
            assert!(begin(&root, &intent).is_err());
            intent = base.clone();
            intent.baseline = value.repeat(2);
            assert!(begin(&root, &intent).is_err());
            intent = base.clone();
            intent.authorization = value.repeat(2);
            assert!(begin(&root, &intent).is_err());
        }
        assert!(!root.exists());
    }

    #[test]
    fn begin_refuses_while_unresolved_and_does_not_overwrite() {
        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        let root = tmp.path().join("journal");

        let first = sample_intent("test-watch-01", "restore", &backup);
        let mut second = sample_intent("test-watch-01", "remove", &backup);
        second.path = "GARMIN/Workouts/other.fit".to_owned();

        begin(&root, &first).unwrap();
        assert!(begin(&root, &first).is_err());
        assert!(begin(&root, &second).is_err());
        assert_eq!(pending(&root, "test-watch-01").unwrap(), Some(first));
    }

    #[test]
    fn concurrent_begin_allows_exactly_one_exclusive_intent() {
        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        let root = Arc::new(tmp.path().join("journal"));
        let workers = 8usize;
        let barrier = Arc::new(Barrier::new(workers));

        let mut handles = Vec::with_capacity(workers);
        for idx in 0..workers {
            let root = Arc::clone(&root);
            let barrier = Arc::clone(&barrier);
            let mut intent = sample_intent("test-watch-race", "restore", &backup);
            intent.path = format!("GARMIN/Workouts/{idx}.fit");
            handles.push(thread::spawn(move || {
                barrier.wait();
                (intent.clone(), begin(&root, &intent))
            }));
        }

        let mut winners = Vec::new();
        for handle in handles {
            let (intent, res) = handle.join().unwrap();
            if res.is_ok() {
                winners.push(intent);
            }
        }
        assert_eq!(winners.len(), 1);
        assert_eq!(
            pending(&root, "test-watch-race").unwrap(),
            Some(winners.remove(0))
        );
    }

    #[test]
    fn devices_are_isolated_and_serial_is_hashed_with_sha256() {
        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        let root = tmp.path().join("journal");

        let serial_a = "../escape/Watch-A";
        let serial_b = "../escape/watch-a";
        let intent_a = sample_intent(serial_a, "restore", &backup);
        let intent_b = sample_intent(serial_b, "restore", &backup);

        begin(&root, &intent_a).unwrap();
        assert_eq!(pending(&root, serial_b).unwrap(), None);

        begin(&root, &intent_b).unwrap();
        assert_eq!(pending(&root, serial_a).unwrap(), Some(intent_a.clone()));
        assert_eq!(pending(&root, serial_b).unwrap(), Some(intent_b.clone()));

        let hash_a = device_hash(serial_a);
        let hash_b = device_hash(serial_b);
        assert_eq!(hash_a.len(), 64);
        assert_ne!(hash_a, hash_b);
        assert!(root.join(&hash_a).join(PENDING_FILE).is_file());
        assert!(root.join(&hash_b).join(PENDING_FILE).is_file());
        assert!(!tmp.path().join("escape").exists());
    }

    #[test]
    fn finish_requires_exact_match_on_every_intent_field() {
        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        let root = tmp.path().join("journal");
        let intent = sample_intent("test-watch-01", "restore", &backup);
        begin(&root, &intent).unwrap();

        type Mutation = Box<dyn Fn(&mut Intent)>;
        let mutations: Vec<Mutation> = vec![
            Box::new(|i| i.operation_id = "0".repeat(32)),
            Box::new(|i| i.authorization = "0".repeat(64)),
            Box::new(|i| i.baseline = "0".repeat(64)),
            Box::new(|i| i.device.push_str("-other")),
            Box::new(|i| i.storage = "mtp-99999999".to_owned()),
            Box::new(|i| i.action = "remove".to_owned()),
            Box::new(|i| i.key = "different-key".to_owned()),
            Box::new(|i| i.sha256 = "0".repeat(64)),
            Box::new(|i| i.backup.push_str("-other")),
            Box::new(|i| i.path = "GARMIN/Workouts/other.fit".to_owned()),
            Box::new(|i| i.staged_name = "00000001.FIT".to_owned()),
            Box::new(|i| i.staged_name.clear()),
        ];

        for mutate in mutations {
            let mut wrong = intent.clone();
            mutate(&mut wrong);
            assert!(finish(&root, &wrong).is_err());
        }

        // Original pending intent must still be intact and no completed dir created.
        assert_eq!(
            pending(&root, "test-watch-01").unwrap(),
            Some(intent.clone())
        );
        assert!(!root
            .join(device_hash("test-watch-01"))
            .join(COMPLETED_DIR)
            .exists());

        finish(&root, &intent).unwrap();
        assert_eq!(pending(&root, "test-watch-01").unwrap(), None);
    }

    #[test]
    fn interrupted_and_corrupted_states_block_operations() {
        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        let root = tmp.path().join("journal");
        let intent = sample_intent("test-watch-01", "restore", &backup);
        let device_dir = root.join(device_hash("test-watch-01"));
        let pending_path = device_dir.join(PENDING_FILE);

        // 1. Empty or truncated/corrupt pending.json blocks pending, begin, and finish without overwrite.
        begin(&root, &intent).unwrap();
        fs::write(&pending_path, b"").unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
        assert!(finish(&root, &intent).is_err());
        assert!(fs::read(&pending_path).unwrap().is_empty());

        fs::write(&pending_path, b"{\"version\":1,\"broken\":").unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
        assert!(finish(&root, &intent).is_err());
        assert_eq!(
            fs::read(&pending_path).unwrap(),
            b"{\"version\":1,\"broken\":"
        );

        // 2. Wrong schema version or device mismatch in pending.json blocks all operations.
        let mut wrong_record = PendingRecord {
            version: 99,
            device_sha256: device_hash("test-watch-01"),
            started_utc: Utc::now(),
            intent: intent.clone(),
        };
        fs::write(&pending_path, serde_json::to_vec(&wrong_record).unwrap()).unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
        assert!(finish(&root, &intent).is_err());

        wrong_record.version = VERSION;
        wrong_record.intent.device = "other-watch".to_owned();
        fs::write(&pending_path, serde_json::to_vec(&wrong_record).unwrap()).unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
        assert!(finish(&root, &intent).is_err());

        // 3. Stray partial file inside device dir blocks all operations even without pending.json.
        fs::remove_file(&pending_path).unwrap();
        let partial = device_dir.join("pending.partial");
        write_exclusive_file(&partial, b"{}").unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
        assert!(finish(&root, &intent).is_err());
        fs::remove_file(&partial).unwrap();

        // 4. Clean recovery allows normal cycle, then corrupting completed/ blocks operations.
        begin(&root, &intent).unwrap();
        finish(&root, &intent).unwrap();
        let bad_audit = device_dir.join(COMPLETED_DIR).join("interrupted.json");
        write_exclusive_file(&bad_audit, b"{truncated").unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
        assert!(finish(&root, &intent).is_err());
    }

    #[test]
    fn rejects_root_inside_or_matching_backup_directory() {
        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        fs::create_dir(&backup).unwrap();

        // Equal to backup directory
        let intent = sample_intent("test-watch-01", "restore", &backup);
        assert!(begin(&backup, &intent).is_err());
        assert_eq!(fs::read_dir(&backup).unwrap().count(), 0);

        // Nested inside backup directory
        let nested = backup.join("journal");
        assert!(begin(&nested, &intent).is_err());
        assert!(!nested.exists());

        // Any directory already containing a backup manifest marker, or nested under a sealed backup
        let manifest_dir = tmp.path().join("sealed-backup");
        fs::create_dir(&manifest_dir).unwrap();
        fs::write(manifest_dir.join("manifest.json"), b"{}").unwrap();
        fs::write(manifest_dir.join("0.fit"), b"fit").unwrap();
        let other_backup = tmp.path().join("other-backup");
        let intent_other = sample_intent("test-watch-01", "restore", &other_backup);
        assert!(begin(&manifest_dir, &intent_other).is_err());
        assert!(pending(&manifest_dir, "test-watch-01").is_err());
        let nested_in_sealed = manifest_dir.join("sub").join("journal");
        assert!(begin(&nested_in_sealed, &intent_other).is_err());
        assert!(pending(&nested_in_sealed, "test-watch-01").is_err());
        assert!(!manifest_dir.join("sub").exists());

        // Sibling directory sharing a string prefix must be allowed
        let sibling = tmp.path().join("backup-journal");
        begin(&sibling, &intent).unwrap();
        finish(&sibling, &intent).unwrap();
    }

    #[test]
    fn rejects_invalid_inputs_without_creating_root() {
        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        let root = tmp.path().join("journal");

        assert!(pending(&root, "").is_err());
        assert!(pending(&root, "   ").is_err());
        assert!(pending(&root, "bad\nserial").is_err());
        assert!(pending(Path::new(""), "test-watch-01").is_err());

        let base = sample_intent("test-watch-01", "restore", &backup);
        for invalid in [
            {
                let mut i = base.clone();
                i.device.clear();
                i
            },
            {
                let mut i = base.clone();
                i.storage.clear();
                i
            },
            {
                let mut i = base.clone();
                i.action.clear();
                i
            },
            {
                let mut i = base.clone();
                i.key.clear();
                i
            },
            {
                let mut i = base.clone();
                i.sha256.clear();
                i
            },
            {
                let mut i = base.clone();
                i.backup.clear();
                i
            },
            {
                let mut i = base.clone();
                i.path.clear();
                i
            },
            {
                let mut i = base.clone();
                i.staged_name = "bad\0name".to_owned();
                i
            },
        ] {
            assert!(begin(&root, &invalid).is_err());
        }
        assert!(!root.exists());
    }

    #[test]
    fn rejects_symlinks_at_every_journal_level() {
        use std::os::unix::fs::symlink;

        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        let intent = sample_intent("test-watch-01", "restore", &backup);

        // 1. Live symlink root
        let real_root = tmp.path().join("real-root");
        create_private_dir(&real_root).unwrap();
        let link_root = tmp.path().join("link-root");
        symlink(&real_root, &link_root).unwrap();
        assert!(begin(&link_root, &intent).is_err());
        assert!(pending(&link_root, "test-watch-01").is_err());

        // 2. Dangling symlink root
        let dangling_root = tmp.path().join("dangling-root");
        symlink(tmp.path().join("nonexistent"), &dangling_root).unwrap();
        assert!(begin(&dangling_root, &intent).is_err());
        assert!(pending(&dangling_root, "test-watch-01").is_err());

        // 3. Symlink ancestor of a non-existent root
        let child_under_link = link_root.join("nested").join("journal");
        assert!(begin(&child_under_link, &intent).is_err());
        assert!(pending(&child_under_link, "test-watch-01").is_err());

        // 4. Symlink device directory
        let root_dev = tmp.path().join("root-dev");
        create_private_dir(&root_dev).unwrap();
        let decoy_dir = tmp.path().join("decoy-dir");
        create_private_dir(&decoy_dir).unwrap();
        symlink(&decoy_dir, root_dev.join(device_hash("test-watch-01"))).unwrap();
        assert!(begin(&root_dev, &intent).is_err());
        assert!(pending(&root_dev, "test-watch-01").is_err());
        assert!(finish(&root_dev, &intent).is_err());

        // 5. Symlink pending.json
        let root_pending = tmp.path().join("root-pending");
        begin(&root_pending, &intent).unwrap();
        let dev_dir = root_pending.join(device_hash("test-watch-01"));
        let decoy_file = tmp.path().join("decoy.json");
        fs::copy(dev_dir.join(PENDING_FILE), &decoy_file).unwrap();
        fs::remove_file(dev_dir.join(PENDING_FILE)).unwrap();
        symlink(&decoy_file, dev_dir.join(PENDING_FILE)).unwrap();
        assert!(begin(&root_pending, &intent).is_err());
        assert!(pending(&root_pending, "test-watch-01").is_err());
        assert!(finish(&root_pending, &intent).is_err());

        // 6. Symlink completed directory
        let root_completed = tmp.path().join("root-completed");
        begin(&root_completed, &intent).unwrap();
        let dev_completed = root_completed.join(device_hash("test-watch-01"));
        symlink(&decoy_dir, dev_completed.join(COMPLETED_DIR)).unwrap();
        assert!(begin(&root_completed, &intent).is_err());
        assert!(pending(&root_completed, "test-watch-01").is_err());
        assert!(finish(&root_completed, &intent).is_err());

        // 7. Symlink audit file inside completed/
        let root_audit = tmp.path().join("root-audit");
        begin(&root_audit, &intent).unwrap();
        finish(&root_audit, &intent).unwrap();
        let completed_dir = root_audit
            .join(device_hash("test-watch-01"))
            .join(COMPLETED_DIR);
        symlink(&decoy_file, completed_dir.join("link.json")).unwrap();
        assert!(begin(&root_audit, &intent).is_err());
        assert!(pending(&root_audit, "test-watch-01").is_err());
    }

    #[test]
    fn creates_and_enforces_private_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = private_tempdir();
        let backup = tmp.path().join("backup");
        let root = tmp.path().join("journal");
        let intent = sample_intent("test-watch-01", "restore", &backup);

        begin(&root, &intent).unwrap();
        let dev_dir = root.join(device_hash("test-watch-01"));
        let pending_path = dev_dir.join(PENDING_FILE);
        for path in [&root, &dev_dir, &pending_path] {
            assert_eq!(
                fs::symlink_metadata(path).unwrap().permissions().mode() & 0o077,
                0,
                "expected private perms on {}",
                path.display()
            );
        }

        // Loosening pending.json permissions must block operations.
        fs::set_permissions(&pending_path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(finish(&root, &intent).is_err());
        fs::set_permissions(&pending_path, fs::Permissions::from_mode(0o600)).unwrap();

        finish(&root, &intent).unwrap();
        let completed_dir = dev_dir.join(COMPLETED_DIR);
        assert_eq!(
            fs::symlink_metadata(&completed_dir)
                .unwrap()
                .permissions()
                .mode()
                & 0o077,
            0
        );
        let audit_file = fs::read_dir(&completed_dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert_eq!(
            fs::symlink_metadata(&audit_file)
                .unwrap()
                .permissions()
                .mode()
                & 0o077,
            0
        );

        // Loosening audit file or device dir or making root group/world writable must block.
        fs::set_permissions(&audit_file, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
        fs::set_permissions(&audit_file, fs::Permissions::from_mode(0o600)).unwrap();

        fs::set_permissions(&dev_dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
        fs::set_permissions(&dev_dir, fs::Permissions::from_mode(0o700)).unwrap();

        fs::set_permissions(&root, fs::Permissions::from_mode(0o775)).unwrap();
        assert!(pending(&root, "test-watch-01").is_err());
        assert!(begin(&root, &intent).is_err());
    }
}
