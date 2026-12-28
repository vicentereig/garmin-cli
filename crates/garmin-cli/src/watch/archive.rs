//! Each backup is a new private directory. Only a final manifest seals it.
use super::{Inventory, Snapshot};
use crate::{GarminError, Result};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

fn invalid() -> GarminError {
    GarminError::invalid_response(
        "Invalid or incomplete workout backup. Preserve the files and use a verified snapshot.",
    )
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn read_checked(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let m = fs::symlink_metadata(path)?;
    if !m.is_file() || m.len() > limit as u64 {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 != m.len() {
        return Err(invalid());
    }
    Ok(bytes)
}

fn check_dir(dir: &Path) -> Result<()> {
    for parent in dir.ancestors().filter(|p| !p.as_os_str().is_empty()) {
        let meta = fs::symlink_metadata(parent)?;
        // Apple exposes the system temporary roots via /private.
        #[cfg(target_os = "macos")]
        if meta.is_symlink()
            && matches!(parent.to_str(), Some("/var" | "/tmp"))
            && parent.canonicalize()?
                == Path::new("/private").join(parent.strip_prefix("/").unwrap())
        {
            continue;
        }
        if meta.is_symlink() {
            return Err(GarminError::invalid_param(
                "Choose a backup directory without symbolic links",
            ));
        }
        if !meta.is_dir() {
            return Err(invalid());
        }
    }
    Ok(())
}

fn inspect(dir: &Path, name: &str) -> Result<Inventory> {
    check_dir(dir)?;
    let inv: Inventory = serde_json::from_slice(&read_checked(&dir.join(name), 16 * 1024 * 1024)?)?;
    if inv.version != 1 || inv.items.is_empty() || inv.device.is_empty() || inv.storage.is_empty() {
        return Err(invalid());
    }
    // Every expected file is checked below. A surplus entry can mean the
    // manifest was truncated even if all its remaining hashes still match.
    if fs::read_dir(dir)?.try_fold(0usize, |n, entry| entry.map(|_| n + 1))? != inv.items.len() + 1
    {
        return Err(invalid());
    }
    let mut snapshot = Snapshot {
        device: inv.device.clone(),
        storage: inv.storage.clone(),
        files: Vec::new(),
    };
    let mut remaining = 64 * 1024 * 1024usize;
    for (n, item) in inv.items.iter().enumerate() {
        remaining = remaining.checked_sub(item.size).ok_or_else(invalid)?;
        // Never join paths supplied by the device or a manifest.
        let bytes = read_checked(&dir.join(format!("{n}.fit")), item.size)?;
        snapshot.files.push((item.path.clone(), bytes));
    }
    if Inventory::new(&snapshot)?.items != inv.items {
        return Err(invalid());
    }
    Ok(inv)
}

pub(super) fn selected(dir: &Path, key: &str) -> Result<(Inventory, usize, Vec<u8>)> {
    let inventory = verify(dir)?;
    let index = inventory
        .items
        .iter()
        .position(|i| i.key == key)
        .ok_or_else(|| GarminError::invalid_param("Key missing from verified backup"))?;
    let item = &inventory.items[index];
    let bytes = read_checked(&dir.join(format!("{index}.fit")), item.size)?;
    use sha2::{Digest, Sha256};
    if format!("{:x}", Sha256::digest(&bytes)) != item.sha256 {
        return Err(invalid());
    }
    Ok((inventory, index, bytes))
}

pub(super) fn verify(dir: &Path) -> Result<Inventory> {
    inspect(dir, "manifest.json")
}

pub(super) fn save(snapshot: &Snapshot, root: &Path) -> Result<(Inventory, PathBuf)> {
    let inventory = Inventory::new(snapshot)?;
    if inventory.items.is_empty() {
        return Err(GarminError::invalid_response("No workout files to back up"));
    }
    for path in root.ancestors().filter(|p| !p.as_os_str().is_empty()) {
        if path.try_exists()? {
            check_dir(path)?;
            break;
        }
    }
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(root)?;
    check_dir(root)?;
    let dir = root.join(format!(
        "{}-{:016x}",
        inventory.captured_utc.format("%Y%m%dT%H%M%SZ"),
        rand::random::<u64>()
    ));
    builder.recursive(false).create(&dir)?;
    for (n, (_, bytes)) in snapshot.files.iter().enumerate() {
        write_new(&dir.join(format!("{n}.fit")), bytes)?;
    }
    let draft = dir.join("manifest.partial");
    write_new(&draft, &serde_json::to_vec_pretty(&inventory)?)?;
    if inspect(&dir, "manifest.partial")? != inventory {
        return Err(invalid());
    }
    #[cfg(unix)]
    File::open(&dir)?.sync_all()?;
    fs::rename(draft, dir.join("manifest.json"))?;
    #[cfg(unix)]
    {
        File::open(&dir)?.sync_all()?;
        File::open(root)?.sync_all()?;
    }
    Ok((inventory, dir))
}
