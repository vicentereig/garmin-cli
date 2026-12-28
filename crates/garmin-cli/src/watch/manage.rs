//! No bulk selection or unattended USB changes. Keep unqualified writes out of
//! distribution binaries. Reconciliation never sends or removes a file.
use super::{
    archive,
    diagnostics::run,
    inventory::{decode, Inventory},
    journal::{self, Intent},
    keep, mtp, Snapshot,
};
use crate::{
    cli::commands::delivery::{self, Protection},
    storage::default_storage_path,
    GarminError, Result,
};
use fitparser::profile::MesgNum;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
    time::Instant,
};

#[derive(clap::Args)]
pub struct Selection {
    /// USB serial from watch devices
    #[arg(long)]
    device: String,
    /// Full item key from a fresh list (prune) or verified backup (restore)
    #[arg(long)]
    key: String,
    /// Only print checks. This is the default.
    #[arg(long, conflicts_with = "apply")]
    dry_run: bool,
    /// Request interactive qualification of one disposable workout, development builds only
    #[arg(long, hide = !cfg!(debug_assertions), requires_all = ["disposable","test_id"])]
    apply: bool,
    /// Attest that the selected test is disposable, unscheduled and not a favourite
    #[arg(long, hide = !cfg!(debug_assertions))]
    disposable: bool,
    /// Exact saved Connect ID authorized for this qualification
    #[arg(long, hide = !cfg!(debug_assertions), requires="disposable",value_parser=clap::value_parser!(u64).range(1..))]
    test_id: Option<u64>,
}

#[derive(clap::Subcommand)]
pub enum Keep {
    /// Initialize once with all favourites after reviewing the watch
    Init {
        #[arg(value_parser=clap::value_parser!(u64).range(1..))]
        ids: Vec<u64>,
    },
    /// List protected Connect workout IDs
    List,
    /// Protect a Connect workout even if the watch file is renamed
    Add {
        #[arg(value_parser=clap::value_parser!(u64).range(1..))]
        id: u64,
    },
    /// Stop protecting one ID after confirmation. No watch files change.
    Remove {
        #[arg(value_parser=clap::value_parser!(u64).range(1..))]
        id: u64,
    },
}

fn invalid(s: &str) -> GarminError {
    GarminError::invalid_param(s)
}
fn journal_root() -> PathBuf {
    default_storage_path().join("watch-journal")
}
fn keep_root() -> PathBuf {
    default_storage_path().join("watch-keep")
}
fn confirm(expected: &str) -> Result<()> {
    if !io::stdin().is_terminal() || !io::stderr().is_terminal() {
        return Err(invalid("An interactive terminal is required"));
    }
    eprint!("Type {expected} to confirm: ");
    io::stderr().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim() != expected {
        return Err(invalid("Aborted"));
    }
    Ok(())
}

fn registration(serial: &str) -> Result<u64> {
    // Observed 955 Solar USB serial is the zero-padded hex unit number.
    // Recheck the registered product, account, guided file and workout too.
    u32::from_str_radix(serial, 16)
        .ok()
        .filter(|n| *n != 0 && format!("{n:012x}") == serial)
        .map(u64::from)
        .ok_or_else(|| invalid("Unsupported USB serial format for 955 registration checks"))
}

pub(super) async fn keep_command(
    cmd: &Keep,
    serial: &str,
    profile: Option<String>,
    json: bool,
) -> Result<()> {
    let device = registration(serial)?;
    let (account, domain) = delivery::watch_account(profile.clone(), device).await?;
    let scope = keep::Scope {
        device,
        account,
        domain,
        profile: profile.unwrap_or_else(|| "default".into()),
    };
    let root = keep_root();
    match cmd {
        Keep::Init { ids } => {
            eprintln!("Review all favourites on {serial} for account {account}. Initial protected IDs {ids:?}");
            confirm(&format!("initialize {serial}"))?;
            keep::init(&root, &scope, ids)?
        }
        Keep::List => (),
        Keep::Add { id } => keep::update(&root, &scope, *id, true)?,
        Keep::Remove { id } => {
            eprintln!("Unprotect workout {id} on {serial} for account {account}.");
            confirm(&format!("unprotect {id}"))?;
            keep::update(&root, &scope, *id, false)?
        }
    }
    let ids = keep::read(&root, &scope)?;
    if json {
        println!("{}", json!({"device":serial,"protected":ids}));
    } else {
        println!("Protected IDs on {serial}: {ids:?}");
    }
    Ok(())
}

fn fit_id(data: &[u8]) -> Option<u64> {
    decode(data)?;
    let records = fitparser::from_bytes(data).ok()?;
    let mut serials = records
        .iter()
        .filter(|r| r.kind() == MesgNum::FileId)
        .flat_map(|r| r.fields())
        .filter(|f| f.name() == "serial_number");
    let n = serials.next()?.value().to_string().parse::<u32>().ok()?;
    (n != 0 && n != u32::MAX && serials.next().is_none()).then_some(n as u64)
}

// Keep guided device files readable as identity witnesses even when
// they contain extra Garmin records that are unsafe to reimport.
fn supported_target(data: &[u8]) -> bool {
    if decode(data).is_none() {
        return false;
    }
    let Ok(records) = fitparser::from_bytes(data) else {
        return false;
    };
    // Restrict USB changes to the subset whose complete semantics we compare.
    records.iter().all(|r| {
        matches!(
            r.kind(),
            MesgNum::FileId
                | MesgNum::FileCreator
                | MesgNum::MemoGlob
                | MesgNum::Workout
                | MesgNum::WorkoutSession
                | MesgNum::WorkoutStep
        )
    })
}

fn direct(path: &str) -> bool {
    path.strip_prefix("GARMIN/Workouts/")
        .is_some_and(|p| !p.contains('/') && p.to_ascii_lowercase().ends_with(".fit"))
}

// Native staging and preflight require the physical GarminDevice.xml ID,
// part number and firmware. Reject a conflicting guided witness if present.
fn corroborate(snapshot: &Snapshot, device: u64) -> Result<()> {
    if snapshot
        .files
        .iter()
        .any(|(path, _)| path.eq_ignore_ascii_case("GARMIN/Workouts/Guided/adc_wrkt.fit"))
    {
        return identity(snapshot, device);
    }
    if registration(&snapshot.device)? != device {
        return Err(invalid("Mismatched USB serial"));
    }
    Ok(())
}

fn identity(snapshot: &Snapshot, device: u64) -> Result<()> {
    if registration(&snapshot.device)? != device
        || !snapshot.files.iter().any(|(path, data)| {
            path.eq_ignore_ascii_case("GARMIN/Workouts/Guided/adc_wrkt.fit")
                && fit_id(data) == Some(device)
        })
    {
        return Err(invalid(
            "Cannot corroborate device registration with the guided FIT unit number",
        ));
    }
    Ok(())
}

fn installed(snapshot: &Snapshot, bytes: &[u8], id: u64) -> Result<Vec<usize>> {
    let workout = decode(bytes).ok_or_else(|| invalid("Unreadable selected workout"))?;
    let mut hits = vec![];
    for (n, (_, data)) in snapshot.files.iter().enumerate() {
        let w = decode(data)
            .ok_or_else(|| invalid("Unrecognized watch file prevents safe comparison"))?;
        let other = fit_id(data).ok_or_else(|| invalid("Missing FIT identity on watch"))?;
        if other == id || w.name.trim().eq_ignore_ascii_case(workout.name.trim()) {
            if other != id || w != workout {
                return Err(invalid("Conflicting workout name, ID or instructions"));
            }
            hits.push(n);
        }
    }
    Ok(hits)
}

fn protections(
    sel: &Selection,
    scope: &keep::Scope,
    cloud: &Protection,
    id: u64,
    bytes: &[u8],
    removing: bool,
) -> Vec<String> {
    let mut reasons = cloud.reasons.clone();
    // Require complete FIT equality for writes, including MemoGlob description records.
    if cloud.fit != bytes
        || !supported_target(bytes)
        || fit_id(&cloud.fit) != Some(id)
        || decode(&cloud.fit) != decode(bytes)
        || decode(bytes).is_none_or(|w| w.name != cloud.name)
    {
        reasons.push("Connect identity or instructions differ".into());
    }
    if cloud.model != "006-B4024-00" || cloud.firmware != "29.52" {
        reasons.push("Hardware and firmware outside the qualification target".into());
    }
    if !cfg!(debug_assertions) || !cloud.disposable || !sel.disposable || sel.test_id != Some(id) {
        reasons.push("Ordinary USB changes disabled pending full favourite, calendar and restore verification".into());
    }
    if removing {
        match keep::read(&keep_root(), scope) {
            Ok(ids) if ids.contains(&id) => reasons.push("Protected by local keep list".into()),
            Ok(_) => (),
            Err(e) => reasons.push(e.to_string()),
        }
    }
    reasons
}

fn clear_staging(snapshot: &Snapshot) -> Result<()> {
    if !run(|| mtp::staging(&snapshot.device, &snapshot.storage))?.is_empty() {
        return Err(invalid("NewFiles is occupied. Preserve staging and the backup. Do not retry or clean up manually"));
    }
    Ok(())
}

fn scan(device: &str) -> Result<Snapshot> {
    run(|| mtp::scan(Some(device)))
}

fn verify_source(a: &Inventory, b: &Inventory) -> Result<()> {
    if a.device != b.device || a.storage != b.storage || a.items != b.items {
        return Err(invalid(
            "Device, storage or files changed. Start a new preview",
        ));
    }
    Ok(())
}

// Paths and content hashes of all unrelated files survive reconnect, even
// if transient object IDs or the selected workout filename change.
fn baseline(inventory: &Inventory, skip: Option<usize>) -> Result<String> {
    let remaining: Vec<_> = inventory
        .items
        .iter()
        .enumerate()
        .filter_map(|(n, item)| (Some(n) != skip).then_some((&item.path, &item.sha256)))
        .collect();
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&remaining)?)
    ))
}

fn authorization(
    scope: &keep::Scope,
    cloud: &Protection,
    id: u64,
    serial: &str,
    storage: &str,
) -> Result<String> {
    let evidence = (
        scope,
        serial,
        storage,
        &cloud.model,
        &cloud.firmware,
        id,
        &cloud.name,
        decode(&cloud.fit),
    );
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&evidence)?)
    ))
}

pub(crate) fn guard_send(device: u64) -> Result<Option<std::fs::File>> {
    if cfg!(all(
        target_pointer_width = "64",
        any(target_os = "macos", target_os = "linux")
    )) && device <= u32::MAX as u64
    {
        return journal::transfer_lock(&journal_root(), &format!("{device:012x}")).map(Some);
    }
    Ok(None)
}

pub(super) async fn change(
    sel: &Selection,
    restore: Option<&Path>,
    profile: Option<String>,
    json: bool,
) -> Result<()> {
    if sel.apply && (json || !io::stdin().is_terminal() || !io::stderr().is_terminal()) {
        return Err(invalid(
            "Apply requires an interactive terminal without --json",
        ));
    }
    if sel.apply && !cfg!(debug_assertions) {
        return Err(invalid(
            "USB changes are unavailable in this read-only release. Use --dry-run.",
        ));
    }
    let serial = &sel.device;
    let device = registration(serial)?;
    let root = journal_root();
    if journal::pending(&root, serial)?.is_some() {
        return Err(invalid(
            "Unresolved operation. Run watch workouts reconcile first",
        ));
    }
    let snapshot = scan(serial)?;
    let current = Inventory::new(&snapshot)?;
    let (source, index, bytes) = if let Some(dir) = restore {
        archive::selected(dir, &sel.key)?
    } else {
        let n = current
            .items
            .iter()
            .position(|i| i.key == sel.key)
            .ok_or_else(|| invalid("Selected key missing from live scan"))?;
        (Inventory::new(&snapshot)?, n, snapshot.files[n].1.clone())
    };
    let item = &source.items[index];
    if source.device != *serial || source.storage != snapshot.storage || !direct(&item.path) {
        return Err(invalid(
            "Protected subfolder or mismatched backup device or storage",
        ));
    }
    let id = fit_id(&bytes).ok_or_else(|| invalid("Missing or unreadable FIT identity"))?;
    if id == device {
        return Err(invalid("Device-generated file is protected"));
    }
    corroborate(&snapshot, device)?;
    let hits = installed(&snapshot, &bytes, id)?;
    let removing = restore.is_none();
    if (removing && hits != [index]) || (!removing && !hits.is_empty()) {
        return Err(invalid("Duplicate, ambiguous or already installed workout"));
    }
    let cloud = delivery::protect(profile.clone(), device, id).await?;
    let scope = keep::Scope {
        device,
        account: cloud.account,
        domain: cloud.domain.clone(),
        profile: profile.clone().unwrap_or_else(|| "default".into()),
    };
    let mut reasons = protections(sel, &scope, &cloud, id, &bytes, removing);
    let action = if removing { "remove" } else { "restore" };
    let staged_name = if removing {
        String::new()
    } else {
        format!("{id:08X}.FIT")
    };
    let auth = authorization(&scope, &cloud, id, serial, &snapshot.storage)?;
    if let Err(e) = journal::check_sequence(&root, serial, &auth, action) {
        reasons.push(e.to_string());
    }
    let target = if removing { &item.path } else { &staged_name };
    let connection = match run(|| {
        mtp::preflight(
            serial,
            &snapshot.storage,
            target,
            &bytes,
            &snapshot,
            !removing,
        )
    }) {
        Ok(connection) => Some(connection),
        Err(e) => {
            reasons.push(e.to_string());
            None
        }
    };
    if json {
        println!(
            "{}",
            json!({"action":action,"device":serial,"key":sel.key,"workoutId":id,"name":cloud.name,"path":item.path,"sha256":item.sha256,"calendar":cloud.calendar_scope,"blocked":!reasons.is_empty(),"reasons":reasons,"changed":false})
        );
    } else {
        println!(
            "Preview {action} · 1 workout · {serial} · firmware {} · account {} on {}",
            cloud.firmware, cloud.account, cloud.domain
        );
        println!(
            "{id} {:?} · {} · SHA-256 {}",
            cloud.name, item.path, item.sha256
        );
        println!("Calendar checked {}", cloud.calendar_scope);
        for reason in &reasons {
            println!("Blocked: {reason}")
        }
    }
    if !sel.apply {
        return Ok(());
    }
    if !reasons.is_empty() {
        return Err(invalid("Blocked by protection checks"));
    }
    let backup = match restore {
        None => snapshot.backup(&default_storage_path().join("watch-backups"))?,
        Some(dir) => dir.to_path_buf(),
    };
    let backup = backup.canonicalize()?;
    let start = Instant::now();
    eprintln!("Verified backup {}. Only continue for a disposable test with no other sync or MTP client active.",backup.display());
    confirm(&format!("{action} {id} on {serial}"))?;
    let _transfer = journal::transfer_lock(&root, serial)?;
    let fresh = delivery::protect(profile, device, id).await?;
    if cloud != fresh || !protections(sel, &scope, &fresh, id, &bytes, removing).is_empty() {
        return Err(invalid("Connect or protection state changed. Start over"));
    }
    let _keep_lock = if removing {
        Some(keep::guard(&keep_root(), &scope, id)?)
    } else {
        None
    };
    let (saved, _, verified) = archive::selected(&backup, &sel.key)?;
    verify_source(&source, &saved)?;
    if verified != bytes {
        return Err(invalid("Backup bytes changed"));
    }
    verify_source(&current, &Inventory::new(&scan(serial)?)?)?;
    clear_staging(&snapshot)?;
    if start.elapsed().as_secs() >= 120 {
        return Err(invalid("Preview expired. Start over"));
    }
    let intent = Intent {
        authorization: auth,
        baseline: baseline(&current, removing.then_some(index))?,
        operation_id: format!("{:032x}", rand::random::<u128>()),
        device: serial.clone(),
        storage: snapshot.storage.clone(),
        action: action.into(),
        key: sel.key.clone(),
        sha256: item.sha256.clone(),
        backup: backup
            .to_str()
            .ok_or_else(|| invalid("Backup path must be UTF-8"))?
            .to_owned(),
        path: item.path.clone(),
        staged_name,
    };
    let mut started = false;
    let before_write = |observed| {
        if connection != Some(observed) {
            return Err(invalid("USB connection changed. Start over"));
        }

        if start.elapsed().as_secs() >= 120 {
            return Err(invalid("Preview expired. Start over"));
        }
        journal::begin(&root, &intent)?;
        started = true;
        Ok(())
    };
    let result = run(|| {
        if removing {
            mtp::remove_exact(
                serial,
                &snapshot.storage,
                &item.path,
                &verified,
                &snapshot,
                before_write,
            )
        } else {
            mtp::stage(
                serial,
                &snapshot.storage,
                &intent.staged_name,
                &verified,
                &snapshot,
                before_write,
            )
        }
    });
    if let Err(e) = result {
        if !started {
            return Err(e);
        }
        return Err(GarminError::Other(format!("USB outcome uncertain ({e}). Preserve the backup. Do not retry. Run watch workouts reconcile --device {serial}")));
    }
    if removing {
        journal::finish(&root, &intent)?;
        println!("Verified removal of one local test copy. Connect was unchanged by this command.");
    } else {
        println!("Verified staged bytes. Disconnect, wait for import and reconnect. Run watch workouts reconcile --device {serial} before any further transfer.");
    }
    Ok(())
}

pub(super) fn reconcile(serial: &str, json: bool) -> Result<()> {
    let root = journal_root();
    let Some(intent) = journal::pending(&root, serial)? else {
        println!(
            "{}",
            if json {
                r#"{"pending":false}"#
            } else {
                "No unresolved operation."
            }
        );
        return Ok(());
    };
    let (source, n, bytes) = archive::selected(Path::new(&intent.backup), &intent.key)?;
    let item = &source.items[n];
    if source.device != serial
        || source.storage != intent.storage
        || item.sha256 != intent.sha256
        || item.path != intent.path
    {
        return Err(invalid(
            "Backup and journal identity differ. Stop and preserve both",
        ));
    }
    let snapshot = scan(serial)?;
    if snapshot.storage != source.storage {
        return Err(invalid("Storage changed. Stop"));
    }
    corroborate(&snapshot, registration(serial)?)?;
    clear_staging(&snapshot)?;
    let id = fit_id(&bytes).ok_or_else(|| invalid("Unsupported workout ID"))?;
    let hits = installed(&snapshot, &bytes, id)?;
    let resolved = match intent.action.as_str() {
        "restore" => hits.len() == 1 && direct(&snapshot.files[hits[0]].0),
        "remove" => {
            hits.is_empty()
                && snapshot
                    .files
                    .iter()
                    .all(|(p, _)| !p.eq_ignore_ascii_case(&intent.path))
        }
        _ => false,
    };
    if !resolved || baseline(&Inventory::new(&snapshot)?, hits.first().copied())? != intent.baseline
    {
        return Err(invalid("USB outcome unresolved. Preserve staging, journal and backup. Do not retransmit or delete files"));
    }
    journal::finish(&root, &intent)?;
    if json {
        println!(
            "{}",
            json!({"pending":false,"verified":intent.action,"workoutId":id})
        )
    } else {
        println!(
            "Verified {} for workout {id}. No USB writes performed.",
            intent.action
        )
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod recovery_tests {
    use super::*;
    #[test]
    fn unrelated_workouts_must_survive_import_or_removal() {
        let mut s = Snapshot {
            device: "watch".into(),
            storage: "store".into(),
            files: vec![
                ("GARMIN/Workouts/A.fit".into(), vec![1]),
                ("GARMIN/Workouts/B.fit".into(), vec![2]),
            ],
        };
        let old = baseline(&Inventory::new(&s).unwrap(), Some(0)).unwrap();
        s.files.remove(0);
        let after = |s: &Snapshot| baseline(&Inventory::new(s).unwrap(), None).unwrap();
        assert_eq!(old, after(&s));
        s.files[0].1.push(3);
        assert_ne!(old, after(&s));
        s.files.clear();
        assert_ne!(old, after(&s));
    }
    #[test]
    fn authorization_binds_the_session_and_selected_id() {
        let mut scope = keep::Scope {
            device: 9,
            account: 77,
            profile: "local".into(),
            domain: "garmin.com".into(),
        };
        let mut evidence = Protection {
            account: 77,
            firmware: "29.52".into(),
            model: "006-B4024-00".into(),
            domain: scope.domain.clone(),
            name: "CLI Test ZZZZ".into(),
            fit: vec![],
            reasons: vec![],
            calendar_scope: String::new(),
            disposable: true,
        };
        let auth = |s: &keep::Scope, c: &Protection, id| {
            authorization(s, c, id, "000000000009", "mtp-1").unwrap()
        };
        let digest = auth(&scope, &evidence, 111);
        assert_ne!(digest, auth(&scope, &evidence, 112));
        scope.account = 78;
        assert_ne!(digest, auth(&scope, &evidence, 111));
        scope.account = 77;
        evidence.name = "CLI Test XXXX".into();
        assert_ne!(digest, auth(&scope, &evidence, 111));
    }
}
