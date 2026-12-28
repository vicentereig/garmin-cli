//! USB inventory and backup with guarded, single-workout recovery checks.
pub mod mtp;

#[derive(Debug)]
pub struct Snapshot {
    pub device: String,
    pub storage: String,
    pub files: Vec<(String, Vec<u8>)>,
}

mod archive;
mod diagnostics;
mod inventory;
mod journal;
mod keep;
mod manage;
pub(crate) use manage::guard_send;

use crate::{GarminError, Result};
use clap::Subcommand;
use inventory::Inventory;
use std::path::PathBuf;

#[derive(Subcommand)]
pub enum WatchCommands {
    /// Discover Garmin USB serials (distinct from Connect registration IDs)
    Devices,
    /// Work with structured workout files only
    Workouts {
        #[command(subcommand)]
        command: Local,
        /// Machine-readable output
        #[arg(long, global = true)]
        json: bool,
    },
}

#[derive(Subcommand)]
pub enum Local {
    /// Review one watch copy. Defaults to preview. Ordinary deletions are disabled.
    Prune(manage::Selection),
    /// Check a verified backup for a single missing workout. Defaults to preview.
    Restore {
        /// Directory containing manifest.json and the original FIT files
        directory: PathBuf,
        #[command(flatten)]
        selection: manage::Selection,
    },
    /// Compare a pending USB operation with staging and installed copies. Never retransmit.
    Reconcile {
        /// Exact USB serial from watch devices
        #[arg(long)]
        device: String,
    },
    /// Manage the local list of protected Connect workout IDs
    Keep {
        /// Exact USB serial from watch devices
        #[arg(long)]
        device: String,
        #[command(subcommand)]
        command: manage::Keep,
    },
    /// List FIT workout files from a live USB scan
    List {
        /// USB serial from watch devices
        #[arg(long)]
        device: String,
    },
    /// Compare a fresh USB scan with selected Connect FIT downloads
    Diff {
        /// USB serial from watch devices
        #[arg(long)]
        device: String,
        /// Saved Connect workout IDs to compare
        #[arg(required = true, num_args=1.., value_parser=clap::value_parser!(u64).range(1..))]
        ids: Vec<u64>,
    },
    /// Save a new verified snapshot. No watch files are changed.
    Backup {
        /// USB serial from watch devices
        #[arg(long)]
        device: String,
        /// Parent directory for the new private backup
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Verify and inspect a local backup offline, without connecting the watch
    Verify {
        /// Directory containing the sealed manifest and numbered FIT files
        directory: PathBuf,
    },
}

impl WatchCommands {
    pub fn needs_connect(&self) -> bool {
        matches!(
            self,
            Self::Workouts {
                command: Local::Diff { .. }
                    | Local::Prune(_)
                    | Local::Restore { .. }
                    | Local::Keep { .. },
                ..
            }
        )
    }

    pub async fn run(&self, profile: Option<String>) -> Result<()> {
        let Self::Workouts { command, json } = self else {
            for serial in diagnostics::run(mtp::devices)? {
                println!("{serial}");
            }
            return Ok(());
        };
        match command {
            Local::Prune(sel) => manage::change(sel, None, profile, *json).await,
            Local::Restore {
                directory,
                selection,
            } => manage::change(selection, Some(directory), profile, *json).await,
            Local::Reconcile { device } => manage::reconcile(device, *json),
            Local::Keep { device, command } => {
                manage::keep_command(command, device, profile, *json).await
            }
            Local::Verify { directory } => archive::verify(directory)?.print(
                *json,
                "offline backup (historical)",
                Some(directory),
            ),
            Local::List { device } => {
                Inventory::new(&diagnostics::run(|| mtp::scan(Some(device)))?)?
                    .print(*json, "USB", None)
            }
            Local::Backup { device, output } => {
                let snapshot = diagnostics::run(|| mtp::scan(Some(device)))?;
                let root = output.clone().unwrap_or_else(|| {
                    crate::storage::default_storage_path().join("watch-backups")
                });
                let (inventory, dir) = archive::save(&snapshot, &root)?;
                inventory.print(*json, "USB backup", Some(&dir))
            }
            Local::Diff { device, ids } => {
                let store = crate::config::CredentialStore::new(profile)?;
                let (auth, token) = crate::cli::commands::auth::refresh_token(&store).await?;
                if crate::client::resolve_domain(&auth.domain)? != crate::client::current_domain() {
                    return Err(GarminError::config(
                        "Select the domain for the saved profile",
                    ));
                }
                let inventory = Inventory::new(&diagnostics::run(|| mtp::scan(Some(device)))?)?;
                inventory
                    .compare(&crate::client::GarminClient::new(), &token, ids, *json)
                    .await
            }
        }
    }
}

impl Snapshot {
    /// Save a new backup and return its verified directory.
    pub fn backup(&self, parent: &std::path::Path) -> Result<PathBuf> {
        archive::save(self, parent).map(|(_, dir)| dir)
    }
}
