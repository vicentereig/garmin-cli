//! USB inspection and guarded single-file changes. Neither discovery nor object handles are cached.
use super::Snapshot;
use crate::{GarminError, Result};
use std::collections::{BTreeMap, HashSet};

#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
mod native;

#[cfg(any(
    test,
    all(
        target_pointer_width = "64",
        any(target_os = "macos", target_os = "linux")
    )
))]
mod unit;

#[cfg(test)]
mod tests;

const ROOT: u32 = u32::MAX;
const WORKOUTS: &str = "GARMIN/Workouts";
const NO_DEVICE: &str = "No Garmin MTP device found. Use a USB data cable, select MTP mode, close other MTP clients and check USB permissions.";

// Treat sizes and nesting supplied by the device as untrusted.
const MAX_OBJECTS: usize = 100_000;
const MAX_BYTES: usize = 64 * 1024 * 1024;

fn error(message: &str) -> GarminError {
    GarminError::Other(message.to_owned())
}

/// Return the exact serials accepted by `scan`, without reading any files.
pub fn devices() -> Result<Vec<String>> {
    #[cfg(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    ))]
    return native::with_devices(|devices| Ok(devices.into_keys().collect()));

    #[cfg(not(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    )))]
    Err(error("Garmin MTP requires 64-bit macOS or Linux."))
}

/// Open the requested unit anew. Never default to the first or only device.
pub fn scan(device: Option<&str>) -> Result<Snapshot> {
    let serial = device.filter(|s| valid_serial(s)).ok_or_else(|| {
        GarminError::invalid_param("Select an explicit Garmin MTP device serial with --device.")
    })?;
    #[cfg(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    ))]
    return native::with_devices(|devices| scan_connected(devices, serial));

    #[cfg(not(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    )))]
    Err(error("Garmin MTP requires 64-bit macOS or Linux."))
}

fn valid_serial(serial: &str) -> bool {
    !serial.is_empty()
        && !serial.chars().all(|c| c == '0')
        && !serial.eq_ignore_ascii_case("unknown")
        && !serial
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '/' | '\\'))
}

fn identify<D>(connected: Vec<(String, D)>) -> Result<BTreeMap<String, D>> {
    let mut devices = BTreeMap::new();
    for (serial, device) in connected {
        if !valid_serial(&serial) {
            return Err(error(
                "Garmin did not report a usable MTP serial. This firmware may be unsupported.",
            ));
        }
        if devices.insert(serial, device).is_some() {
            return Err(error(
                "Multiple Garmin devices report the same serial. Connect only the intended watch.",
            ));
        }
    }
    if devices.is_empty() {
        return Err(error(NO_DEVICE));
    }
    Ok(devices)
}

struct Entry {
    id: u32,
    name: String,
    folder: bool,
    size: u64,
}

trait Device {
    fn storage(&self) -> Result<u32>;
    fn children(&self, storage: u32, parent: u32) -> Result<Vec<Entry>>;
    fn read(&self, id: u32, size: usize) -> Result<Vec<u8>>;
}

fn select<D>(mut devices: BTreeMap<String, D>, serial: &str) -> Result<D> {
    devices.remove(serial).ok_or_else(|| {
        error("Requested Garmin serial is not connected. Rediscover devices and check --device.")
    })
}

fn listing(device: &dyn Device, storage: u32) -> impl FnMut(u32) -> Result<Vec<Entry>> + '_ {
    let mut seen = HashSet::new();
    move |parent| {
        let entries = device.children(storage, parent)?;
        let mut names = HashSet::new();
        for entry in &entries {
            let name = &entry.name;
            if matches!(entry.id, 0 | ROOT)
                || !seen.insert(entry.id)
                || seen.len() > MAX_OBJECTS
                || matches!(name.as_str(), "" | "." | "..")
                || name.contains(['/', '\\', ':'])
                || name.chars().any(char::is_control)
                || !names.insert(name.to_lowercase())
            {
                return Err(error("Invalid or ambiguous Garmin MTP directory listing."));
            }
        }
        Ok(entries)
    }
}

fn change_listing(device: &dyn Device, storage: u32) -> impl FnMut(u32) -> Result<Vec<Entry>> + '_ {
    let mut list = listing(device, storage);
    move |parent| {
        let entries = list(parent)?;
        if entries.iter().any(|e| {
            e.name.ends_with(['.', ' ']) || e.name.contains(['*', '?', '"', '<', '>', '|'])
        }) {
            return Err(error("Invalid or ambiguous Garmin MTP filename."));
        }
        Ok(entries)
    }
}

fn folder(entries: &[Entry], name: &str) -> Result<u32> {
    entries
        .iter()
        .find(|e| e.folder && e.name.eq_ignore_ascii_case(name))
        .map(|e| e.id)
        .ok_or_else(|| {
            error(&format!(
                "Garmin MTP folder {name} missing. Check MTP mode and firmware."
            ))
        })
}

fn scan_connected<D: Device>(devices: BTreeMap<String, D>, serial: &str) -> Result<Snapshot> {
    let device = select(devices, serial)?;
    scan_device(&device, serial, device.storage()?)
}

fn scan_device(device: &dyn Device, serial: &str, storage: u32) -> Result<Snapshot> {
    let mut list = listing(device, storage);
    let garmin = folder(&list(ROOT)?, "GARMIN")?;
    let parent = folder(&list(garmin)?, "Workouts")?;
    let mut pending = vec![(parent, WORKOUTS.to_owned())];
    let mut files = Vec::new();
    let mut remaining = MAX_BYTES;
    while let Some((folder, path)) = pending.pop() {
        for entry in list(folder)? {
            let relative = format!("{path}/{}", entry.name);
            if relative.len() > 4096 {
                return Err(error("Garmin workout path is too long to back up safely."));
            }
            if entry.folder {
                pending.push((entry.id, relative));
            } else if entry
                .name
                .rsplit_once('.')
                .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("fit"))
            {
                if entry.size > remaining as u64 {
                    return Err(error(
                        "Invalid workout size or Garmin scan exceeds the 64 MiB limit.",
                    ));
                }
                let size = entry.size as usize;
                // Preserve an empty object as unreadable. A short transfer
                // of a nonempty object must still abort the scan.
                let data = if size == 0 {
                    Vec::new()
                } else {
                    device.read(entry.id, size)?
                };
                if data.len() != size {
                    return Err(error(
                        "Incomplete Garmin workout transfer. Reconnect and retry.",
                    ));
                }
                remaining -= size;
                files.push((relative, data));
            }
        }
    }
    files.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    Ok(Snapshot {
        device: serial.to_owned(),
        // Report the storage ID observed in this session, never an object handle.
        storage: format!("mtp-{storage:08x}"),
        files,
    })
}

// This address is only an additional reason to reject a stale preview.
// Device identity comes from serial, storage and FIT evidence.
pub(super) type Connection = (u32, u8, u16);
trait Writable: Device {
    fn connection(&self) -> Connection;
    fn refresh(&self) -> Result<(String, u32)>;
    fn upload(&mut self, storage: u32, parent: u32, name: &str, data: &[u8]) -> Result<()>;
    fn delete(&mut self, id: u32) -> Result<()>;
}

fn with_selected<T>(serial: &str, run: impl FnOnce(&mut dyn Writable) -> Result<T>) -> Result<T> {
    if !valid_serial(serial) {
        return Err(error("Invalid Garmin MTP serial."));
    }
    #[cfg(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    ))]
    return native::with_devices(|devices| run(&mut select(devices, serial)?));

    #[cfg(not(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    )))]
    Err(error("Garmin MTP requires 64-bit macOS or Linux."))
}

fn check_identity(device: &dyn Writable, serial: &str, storage: &str) -> Result<u32> {
    let (observed, id) = device.refresh()?;
    if observed != serial || matches!(id, 0 | ROOT) || storage != format!("mtp-{id:08x}") {
        return Err(error("Garmin MTP device or storage changed."));
    }
    Ok(id)
}

pub(super) fn staging(serial: &str, storage: &str) -> Result<Vec<String>> {
    with_selected(serial, |device| staging_names(device, serial, storage))
}

fn staging_names(device: &dyn Writable, serial: &str, storage: &str) -> Result<Vec<String>> {
    let id = check_identity(device, serial, storage)?;
    let mut list = change_listing(device, id);
    let garmin = folder(&list(ROOT)?, "GARMIN")?;
    let new_files = folder(&list(garmin)?, "NewFiles")?;
    let mut names = Vec::new();
    for entry in list(new_files)? {
        if entry.folder {
            return Err(error("Unexpected folder in GARMIN/NewFiles."));
        }
        names.push(entry.name);
    }
    names.sort_unstable();
    Ok(names)
}

/// Check the requested change without retaining any handles for a later write.
pub(super) fn preflight(
    serial: &str,
    storage: &str,
    path: &str,
    bytes: &[u8],
    expected: &Snapshot,
    restore: bool,
) -> Result<Connection> {
    let change = if restore {
        Change::Stage(path)
    } else {
        Change::remove(path)?
    };
    change.validate(serial, storage, bytes, expected)?;
    with_selected(serial, |device| {
        change
            .prepare(device, bytes, expected)
            .map(|_| device.connection())
    })
}

pub(super) fn stage(
    serial: &str,
    storage: &str,
    filename: &str,
    bytes: &[u8],
    expected: &Snapshot,
    before_write: impl FnOnce(Connection) -> Result<()>,
) -> Result<()> {
    let change = Change::Stage(filename);
    change.validate(serial, storage, bytes, expected)?;
    with_selected(serial, |device| {
        let address = device.connection();
        change.apply(device, bytes, expected, || before_write(address))
    })
}

pub(super) fn remove_exact(
    serial: &str,
    storage: &str,
    path: &str,
    bytes: &[u8],
    expected: &Snapshot,
    before_write: impl FnOnce(Connection) -> Result<()>,
) -> Result<()> {
    let change = Change::remove(path)?;
    change.validate(serial, storage, bytes, expected)?;
    with_selected(serial, |device| {
        let address = device.connection();
        change.apply(device, bytes, expected, || before_write(address))
    })
}

// A single ASCII component fits the MTP string length byte (including
// the terminator). Exclude FAT device names and short-name aliases.
fn safe_filename(name: &str) -> bool {
    let Some((stem, ext)) = name.rsplit_once('.') else {
        return false;
    };
    if name.len() > 254
        || !ext.eq_ignore_ascii_case("fit")
        || stem.is_empty()
        || stem.trim() != stem
        || !stem
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b" _-".contains(&c))
    {
        return false;
    }
    let upper = stem.to_ascii_uppercase();
    !matches!(upper.as_str(), "CON" | "NUL" | "PRN" | "AUX")
        && !matches!(
            upper.as_bytes(),
            [b'C', b'O', b'M', b'0'..=b'9'] | [b'L', b'P', b'T', b'0'..=b'9']
        )
}

#[derive(Clone, Copy)]
enum Change<'a> {
    Stage(&'a str),
    Remove(&'a str),
}

enum WriteTarget<'a> {
    Upload {
        storage: u32,
        parent: u32,
        name: &'a str,
    },
    Delete(u32),
}

impl<'a> Change<'a> {
    fn remove(path: &'a str) -> Result<Self> {
        path.strip_prefix("GARMIN/Workouts/")
            .map(Self::Remove)
            .ok_or_else(|| error("Expected a direct GARMIN/Workouts file."))
    }

    fn name(self) -> &'a str {
        match self {
            Self::Stage(name) | Self::Remove(name) => name,
        }
    }

    fn validate(
        self,
        serial: &str,
        storage: &str,
        bytes: &[u8],
        expected: &Snapshot,
    ) -> Result<()> {
        if serial != expected.device || storage != expected.storage {
            return Err(error(
                "Snapshot belongs to another Garmin device or storage.",
            ));
        }
        let name = self.name();
        if bytes.is_empty() || bytes.len() > MAX_BYTES || !safe_filename(name) {
            return Err(error(
                "Expected one nonempty FIT file with a safe filename.",
            ));
        }
        if let Self::Remove(_) = self {
            let path = format!("{WORKOUTS}/{name}");
            if !expected
                .files
                .iter()
                .any(|(p, data)| p == &path && data == bytes)
            {
                return Err(error("Workout does not match the selected snapshot."));
            }
        }
        Ok(())
    }

    fn verify_inventory(
        self,
        device: &dyn Writable,
        expected: &Snapshot,
        after: bool,
    ) -> Result<u32> {
        let id = check_identity(device, &expected.device, &expected.storage)?;
        let current = scan_device(device, &expected.device, id)?;
        let removed = match self {
            Self::Remove(name) if after => Some(format!("{WORKOUTS}/{name}")),
            _ => None,
        };
        if !current.files.iter().eq(expected
            .files
            .iter()
            .filter(|(p, _)| Some(p) != removed.as_ref()))
        {
            return Err(error("Garmin workout inventory changed unexpectedly."));
        }
        check_identity(device, &expected.device, &expected.storage)
    }

    // Resolve from the root after the full scan. Never use a saved handle
    // for a write. MTP has no atomic compare-and-delete or exclusive create.
    fn prepare(
        self,
        device: &dyn Writable,
        bytes: &[u8],
        expected: &Snapshot,
    ) -> Result<WriteTarget<'a>> {
        let id = self.verify_inventory(device, expected, false)?;
        let (new_files, staged, target) = self.resolve(device, id)?;
        if !staged.is_empty() {
            return Err(error("GARMIN/NewFiles is not empty."));
        }
        match self {
            Self::Stage(name) => {
                if target.is_some() {
                    return Err(error("A workout with this name already exists."));
                }
                Ok(WriteTarget::Upload {
                    storage: id,
                    parent: new_files,
                    name,
                })
            }
            Self::Remove(name) => {
                let file = target.ok_or_else(|| error("Selected workout disappeared."))?;
                verify_file(device, &file, name, bytes)?;
                Ok(WriteTarget::Delete(file.id))
            }
        }
    }

    fn apply(
        self,
        device: &mut dyn Writable,
        bytes: &[u8],
        expected: &Snapshot,
        before_write: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let target = self.prepare(device, bytes, expected)?;
        before_write()?;
        match target {
            WriteTarget::Upload {
                storage,
                parent,
                name,
            } => device.upload(storage, parent, name, bytes)?,
            WriteTarget::Delete(id) => device.delete(id)?,
        }

        // Even a reported success may have changed another file or only
        // partially transferred this one. Never retry or attempt cleanup.
        self.verify_after(device, bytes, expected).map_err(|e| {
            error(&format!(
                "MTP change unconfirmed. Inspect the watch before any further changes. {e}"
            ))
        })
    }

    fn resolve(self, device: &dyn Device, id: u32) -> Result<(u32, Vec<Entry>, Option<Entry>)> {
        let mut list = change_listing(device, id);
        let garmin = folder(&list(ROOT)?, "GARMIN")?;
        let dirs = list(garmin)?;
        let workouts = folder(&dirs, "Workouts")?;
        let new_files = folder(&dirs, "NewFiles")?;
        let (direct, staged) = match self {
            Self::Stage(_) => (list(workouts)?, list(new_files)?),
            Self::Remove(_) => {
                let staged = list(new_files)?;
                (list(workouts)?, staged)
            }
        };
        let target = direct
            .into_iter()
            .find(|e| e.name.eq_ignore_ascii_case(self.name()));
        Ok((new_files, staged, target))
    }

    fn verify_after(self, device: &dyn Writable, bytes: &[u8], expected: &Snapshot) -> Result<()> {
        let id = self.verify_inventory(device, expected, true)?;
        let (_, staged, target) = self.resolve(device, id)?;
        if target.is_some() {
            return Err(error("Unexpected workout or folder at the selected path."));
        }
        match (self, staged.as_slice()) {
            (Self::Stage(name), [file]) => verify_file(device, file, name, bytes),
            (Self::Remove(_), []) => Ok(()),
            _ => Err(error("Unexpected contents in GARMIN/NewFiles.")),
        }
    }
}

fn verify_file(device: &dyn Device, file: &Entry, name: &str, bytes: &[u8]) -> Result<()> {
    if file.folder
        || file.name != name
        || file.size != bytes.len() as u64
        || device.read(file.id, bytes.len())? != bytes
    {
        return Err(error(
            "Garmin MTP file name, type, size or content changed.",
        ));
    }
    Ok(())
}
