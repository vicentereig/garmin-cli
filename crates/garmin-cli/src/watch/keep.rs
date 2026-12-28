//! Private, offline keep lists keyed by the full Garmin scope.
use crate::{GarminError, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::Path;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Scope {
    pub account: u64,
    pub domain: String,
    pub device: u64,
    pub profile: String,
}

#[cfg(unix)]
mod storage {
    use super::*;
    use std::fs::{self, DirBuilder, File, OpenOptions, TryLockError};
    use std::io::{ErrorKind, Read, Write};
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
    use std::path::{Component, PathBuf};

    const VERSION: u32 = 1;
    const MAX_BYTES: usize = 1024 * 1024;

    #[derive(Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct KeepList {
        version: u32,
        scope: Scope,
        ids: Vec<u64>,
    }

    fn filename(scope: &Scope) -> Result<String> {
        // Structured encoding keeps field boundaries unambiguous.
        let digest = Sha256::digest(serde_json::to_vec(scope)?);
        Ok(format!("{digest:x}.json"))
    }

    fn uninitialized() -> GarminError {
        GarminError::config("Keep list is uninitialized for this scope. Initialize it explicitly.")
    }

    fn missing(error: std::io::Error) -> GarminError {
        if error.kind() == ErrorKind::NotFound {
            uninitialized()
        } else {
            error.into()
        }
    }

    fn unsafe_path(path: &Path) -> GarminError {
        GarminError::config(format!("Unsafe keep-list path: {}", path.display()))
    }

    fn effective_uid() -> u32 {
        unsafe extern "C" {
            fn geteuid() -> u32;
        }
        // POSIX geteuid takes no arguments and cannot fail.
        unsafe { geteuid() }
    }

    enum Access {
        Read,
        Init,
        Update,
    }

    fn open_root(root: &Path, access: Access) -> Result<(PathBuf, File)> {
        if root.as_os_str().is_empty() {
            return Err(unsafe_path(root));
        }
        let absolute = std::path::absolute(root)?;
        if absolute
            .components()
            .any(|part| part == Component::ParentDir)
        {
            return Err(unsafe_path(root));
        }
        let uid = effective_uid();
        let mut path = PathBuf::new();
        let mut parts = absolute.components().peekable();
        while let Some(part) = parts.next() {
            path.push(part);
            let meta = match fs::symlink_metadata(&path) {
                Err(error)
                    if matches!(access, Access::Init) && error.kind() == ErrorKind::NotFound =>
                {
                    match DirBuilder::new().mode(0o700).create(&path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                        Err(error) => return Err(error.into()),
                    }
                    fs::symlink_metadata(&path)?
                }
                result => result.map_err(missing)?,
            };
            let mode = meta.mode();
            let trusted = if parts.peek().is_none() {
                meta.uid() == uid && mode & 0o7777 == 0o700
            } else {
                // In a sticky directory only its owner or the entry owner can move an entry.
                (meta.uid() == uid || meta.uid() == 0) && (mode & 0o022 == 0 || mode & 0o1000 != 0)
            };
            if !meta.is_dir() || !trusted {
                return Err(unsafe_path(&path));
            }
        }
        let dir = File::open(&path)?;
        let result = match access {
            Access::Read => dir.try_lock_shared(),
            Access::Init | Access::Update => dir.try_lock(),
        };
        match result {
            Ok(()) => Ok((path, dir)),
            Err(TryLockError::WouldBlock) => Err(GarminError::config(
                "Keep lists are busy in this directory. Retry after the other operation finishes.",
            )),
            Err(TryLockError::Error(error)) => Err(error.into()),
        }
    }

    fn load(path: &Path, scope: &Scope) -> Result<BTreeSet<u64>> {
        let meta = fs::symlink_metadata(path).map_err(missing)?;
        if !meta.is_file()
            || meta.uid() != effective_uid()
            || meta.mode() & 0o7777 != 0o600
            || meta.nlink() != 1
        {
            return Err(unsafe_path(path));
        }
        let mut bytes = Vec::new();
        File::open(path)?
            .take(MAX_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_BYTES {
            return Err(GarminError::config("Keep list exceeds the size limit"));
        }
        let KeepList {
            version,
            scope: stored_scope,
            ids,
        } = serde_json::from_slice(&bytes)?;
        if version != VERSION || &stored_scope != scope {
            return Err(GarminError::config(
                "Keep list version or scope does not match",
            ));
        }
        let len = ids.len();
        let ids: BTreeSet<_> = ids.into_iter().collect();
        if ids.len() != len {
            return Err(GarminError::config(
                "Keep list contains duplicate workout IDs",
            ));
        }
        Ok(ids)
    }

    fn save(dir: &File, path: &Path, scope: &Scope, ids: BTreeSet<u64>) -> Result<()> {
        let bytes = serde_json::to_vec(&KeepList {
            version: VERSION,
            scope: scope.clone(),
            ids: ids.into_iter().collect(),
        })?;
        if bytes.len() > MAX_BYTES {
            return Err(GarminError::config("Keep list exceeds the size limit"));
        }
        let draft = path.with_extension(format!("{:032x}.tmp", rand::random::<u128>()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&draft)?;
        let result = (|| -> Result<()> {
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&draft, path)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&draft);
        }
        result?;
        dir.sync_all()?;
        Ok(())
    }

    pub(in crate::watch) fn read(root: &Path, scope: &Scope) -> Result<BTreeSet<u64>> {
        let (root, _lock) = open_root(root, Access::Read)?;
        load(&root.join(filename(scope)?), scope)
    }

    /// Keep the returned directory lock alive until the mutation finishes.
    pub(in crate::watch) fn guard(root: &Path, scope: &Scope, id: u64) -> Result<File> {
        let (root, lock) = open_root(root, Access::Update)?;
        if load(&root.join(filename(scope)?), scope)?.contains(&id) {
            return Err(GarminError::config(format!(
                "Workout {id} is protected by the keep list"
            )));
        }
        Ok(lock)
    }

    pub(in crate::watch) fn init(root: &Path, scope: &Scope, ids: &[u64]) -> Result<()> {
        let (root, lock) = open_root(root, Access::Init)?;
        let path = root.join(filename(scope)?);
        match fs::symlink_metadata(&path) {
            Ok(_) => return Err(GarminError::config("Keep-list file already exists")),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        save(&lock, &path, scope, ids.iter().copied().collect())
    }

    pub(in crate::watch) fn update(root: &Path, scope: &Scope, id: u64, add: bool) -> Result<()> {
        let (root, lock) = open_root(root, Access::Update)?;
        let path = root.join(filename(scope)?);
        let mut ids = load(&path, scope)?;
        let changed = if add { ids.insert(id) } else { ids.remove(&id) };
        if changed {
            save(&lock, &path, scope, ids)?;
        }
        Ok(())
    }
    #[cfg(test)]
    mod tests {
        use super::*;
        use std::os::unix::fs::symlink;

        fn scope() -> Scope {
            Scope {
                account: 1,
                domain: "garmin.com".into(),
                device: 42,
                profile: "personal".into(),
            }
        }

        #[test]
        fn initialization_and_updates_are_explicit() {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().canonicalize().unwrap().join("nested/keep");
            let scope = scope();
            assert!(read(&root, &scope).is_err());
            assert!(update(&root, &scope, 1, true).is_err());
            assert!(!root.exists());
            init(&root, &scope, &[]).unwrap();
            assert!(read(&root, &scope).unwrap().is_empty());
            update(&root, &scope, 42, true).unwrap();
            update(&root, &scope, 17, true).unwrap();
            update(&root, &scope, 42, true).unwrap();
            update(&root, &scope, 42, false).unwrap();
            assert!(init(&root, &scope, &[]).is_err());
            assert_eq!(read(&root, &scope).unwrap(), BTreeSet::from([17]));
            assert_eq!(fs::metadata(&root).unwrap().mode() & 0o7777, 0o700);
            let path = root.join(filename(&scope).unwrap());
            assert_eq!(fs::metadata(path).unwrap().mode() & 0o7777, 0o600);
            assert_eq!(fs::read_dir(root).unwrap().count(), 1);
        }

        #[test]
        fn scope_components_each_affect_the_filename() {
            let scope = scope();
            let alternatives = [
                Scope {
                    account: 2,
                    ..scope.clone()
                },
                Scope {
                    domain: "garmin.cn".into(),
                    ..scope.clone()
                },
                Scope {
                    device: 41,
                    ..scope.clone()
                },
                Scope {
                    profile: "other".into(),
                    ..scope.clone()
                },
                scope,
            ];
            let filenames: BTreeSet<_> =
                alternatives.iter().map(|s| filename(s).unwrap()).collect();
            assert_eq!(filenames.len(), alternatives.len());
        }

        #[test]
        fn invalid_documents_cannot_be_read_or_overwritten() {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().canonicalize().unwrap().join("keep");
            let scope = scope();
            init(&root, &scope, &[9]).unwrap();
            let path = root.join(filename(&scope).unwrap());
            let document: serde_json::Value =
                serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            for (key, value) in [
                (
                    "scope",
                    serde_json::json!({ "account": 2, "domain": scope.domain, "device": scope.device, "profile": scope.profile }),
                ),
                ("version", serde_json::json!(2)),
                ("ids", serde_json::json!([9, 9])),
                ("ids", serde_json::Value::Null),
                ("extra", serde_json::json!(true)),
            ] {
                let mut invalid = document.clone();
                invalid[key] = value;
                let bytes = serde_json::to_vec(&invalid).unwrap();
                fs::write(&path, &bytes).unwrap();
                assert!(read(&root, &scope).is_err());
                assert!(guard(&root, &scope, 1).is_err());
                assert!(update(&root, &scope, 9, false).is_err());
                assert_eq!(fs::read(&path).unwrap(), bytes);
            }
            fs::write(&path, b"{").unwrap();
            assert!(read(&root, &scope).is_err());
        }

        #[test]
        fn rejects_symlinks_hardlinks_and_open_permissions() {
            let temp = tempfile::tempdir().unwrap();
            let parent = temp.path().canonicalize().unwrap();
            let root = parent.join("keep");
            let scope = scope();
            init(&root, &scope, &[9]).unwrap();
            let alias = parent.join("alias");
            symlink(&root, &alias).unwrap();
            assert!(read(&alias, &scope).is_err());
            assert!(init(&alias.join("nested"), &scope, &[]).is_err());

            let path = root.join(filename(&scope).unwrap());
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(read(&root, &scope).is_err());
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();

            let copy = parent.join("copy");
            fs::hard_link(&path, &copy).unwrap();
            assert!(read(&root, &scope).is_err());
            fs::remove_file(&copy).unwrap();
            fs::rename(&path, &copy).unwrap();
            symlink(&copy, &path).unwrap();
            assert!(read(&root, &scope).is_err());
            assert!(update(&root, &scope, 9, false).is_err());

            fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
            assert!(init(
                &root,
                &Scope {
                    account: 2,
                    ..scope
                },
                &[]
            )
            .is_err());
        }

        #[test]
        fn competing_mutations_fail_closed() {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().canonicalize().unwrap().join("keep");
            let scope = scope();
            init(&root, &scope, &[9]).unwrap();
            let (_, lock) = open_root(&root, Access::Update).unwrap();
            assert!(update(&root, &scope, 9, false)
                .unwrap_err()
                .to_string()
                .contains("busy"));
            assert!(read(&root, &scope).is_err());
            drop(lock);
            assert_eq!(read(&root, &scope).unwrap(), BTreeSet::from([9]));
            update(&root, &scope, 9, false).unwrap();
            assert!(read(&root, &scope).unwrap().is_empty());
        }

        #[test]
        fn guard_requires_an_initialized_list_and_an_unprotected_id() {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().canonicalize().unwrap().join("keep");
            let scope = scope();
            assert!(guard(&root, &scope, 9)
                .unwrap_err()
                .to_string()
                .contains("uninitialized"));
            assert!(!root.exists());

            let other_scope = Scope {
                account: 2,
                ..scope.clone()
            };
            init(&root, &other_scope, &[]).unwrap();
            assert!(guard(&root, &scope, 9)
                .unwrap_err()
                .to_string()
                .contains("uninitialized"));

            init(&root, &scope, &[9]).unwrap();
            assert!(guard(&root, &scope, 9)
                .unwrap_err()
                .to_string()
                .contains("protected"));
            assert!(guard(&root, &scope, 10).is_ok());
        }

        #[test]
        fn guard_blocks_concurrent_keep_add_until_dropped() {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().canonicalize().unwrap().join("keep");
            let scope = scope();
            init(&root, &scope, &[]).unwrap();
            let lock = guard(&root, &scope, 9).unwrap();

            std::thread::scope(|threads| {
                let error = threads
                    .spawn(|| update(&root, &scope, 9, true))
                    .join()
                    .unwrap()
                    .unwrap_err();
                assert!(error.to_string().contains("busy"));
            });

            drop(lock);
            assert!(read(&root, &scope).unwrap().is_empty());
            update(&root, &scope, 9, true).unwrap();
            assert!(guard(&root, &scope, 9).is_err());
        }
    }
}

#[cfg(unix)]
pub(super) use storage::{guard, init, read, update};

#[cfg(not(unix))]
mod unsupported {
    use super::*;

    fn error() -> GarminError {
        GarminError::config("Private keep-list storage requires Unix filesystem permissions")
    }

    pub(in crate::watch) fn read(_: &Path, _: &Scope) -> Result<BTreeSet<u64>> {
        Err(error())
    }

    pub(in crate::watch) fn guard(_: &Path, _: &Scope, _: u64) -> Result<std::fs::File> {
        Err(error())
    }

    pub(in crate::watch) fn init(_: &Path, _: &Scope, _: &[u64]) -> Result<()> {
        Err(error())
    }

    pub(in crate::watch) fn update(_: &Path, _: &Scope, _: u64, _: bool) -> Result<()> {
        Err(error())
    }
}

#[cfg(not(unix))]
pub(super) use unsupported::{guard, init, read, update};
