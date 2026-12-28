pub mod commands;

use std::path::PathBuf;

use crate::client::{resolve_domain, GLOBAL_DOMAIN};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "garmin", bin_name = "garmin")]
#[command(author, version, about = "CLI for Garmin Connect API", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,

    /// Profile to use
    #[arg(short, long, global = true, env = "GARMIN_PROFILE")]
    profile: Option<String>,

    /// Garmin region: garmin.com (international) or garmin.cn (mainland China)
    #[arg(long, global = true, value_name = "DOMAIN", env = "GARMIN_DOMAIN")]
    domain: Option<String>,
}

#[derive(Subcommand)]
enum Commands {
    /// Authentication commands
    Auth {
        #[command(subcommand)]
        command: AuthCommands,
    },
    /// Activity commands
    Activities {
        #[command(subcommand)]
        command: ActivityCommands,
    },
    /// Health metrics commands (including weight)
    Health {
        #[command(subcommand)]
        command: HealthCommands,
    },
    /// Device commands
    Devices {
        #[command(subcommand)]
        command: DeviceCommands,
    },
    /// User profile commands
    Profile {
        #[command(subcommand)]
        command: ProfileCommands,
    },
    /// Sync data to local database
    Sync {
        #[command(subcommand)]
        command: SyncCommands,
    },
    /// Inspect and back up watch workouts and preview recovery over USB
    #[command(after_help = "See docs/watch-workouts.md for USB setup, backups and recovery.")]
    Watch {
        #[command(subcommand)]
        command: crate::watch::WatchCommands,
    },
    /// Workout commands
    #[command(
        after_help = "See docs/workout-delivery.md for the queue, calendar and sync checks."
    )]
    Workouts {
        #[command(subcommand)]
        command: WorkoutCommands,
    },
}

#[derive(Subcommand)]
enum AuthCommands {
    /// Login to Garmin Connect
    Login {
        /// Email address
        #[arg(short, long, env = "GARMIN_EMAIL")]
        email: Option<String>,
    },
    /// Logout and clear credentials
    Logout,
    /// Show authentication status
    Status,
}

#[derive(Subcommand)]
enum ActivityCommands {
    /// List activities
    List {
        /// Number of activities to show
        #[arg(short, long, default_value = "20")]
        limit: u32,
        /// Starting offset
        #[arg(short, long, default_value = "0")]
        start: u32,
    },
    /// Get activity details
    Get {
        /// Activity ID
        id: u64,
    },
    /// Download activity file
    Download {
        /// Activity ID
        id: u64,
        /// File format (fit, gpx, tcx, kml)
        #[arg(short = 't', long = "type", default_value = "fit")]
        file_type: String,
        /// Output file path
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Upload activity file
    Upload {
        /// File path to upload
        file: String,
    },
    /// Read or edit an activity note (maps to the Garmin activity `description`)
    Note {
        #[command(subcommand)]
        command: NoteCommands,
    },
}

#[derive(Subcommand)]
enum NoteCommands {
    /// Print an activity's note
    Get {
        /// Activity ID
        id: u64,
    },
    /// Set an activity's note
    Set {
        /// Activity ID
        id: u64,
        /// Note text
        note: String,
    },
    /// Clear an activity's note
    Clear {
        /// Activity ID
        id: u64,
    },
}

#[derive(Subcommand)]
enum HealthCommands {
    /// Get daily summary
    Summary {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get sleep data
    Sleep {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
        /// Number of days to show (overrides date)
        #[arg(long)]
        days: Option<u32>,
    },
    /// Get stress data
    Stress {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
        /// Number of days to show (overrides date)
        #[arg(long)]
        days: Option<u32>,
    },
    /// Get body battery data
    BodyBattery {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
        /// Number of days to show (overrides date)
        #[arg(long)]
        days: Option<u32>,
    },
    /// Get heart rate data
    HeartRate {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get daily step counts
    Steps {
        /// Number of days to show (default: 10)
        #[arg(long, default_value = "10")]
        days: u32,
    },
    /// Get calorie data
    Calories {
        /// Number of days to show (default: 10)
        #[arg(long, default_value = "10")]
        days: u32,
    },
    /// Get VO2 max and performance metrics
    Vo2max {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get training readiness score
    TrainingReadiness {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
        /// Number of days to show (overrides date)
        #[arg(long)]
        days: Option<u32>,
    },
    /// Get training status
    TrainingStatus {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
        /// Number of days to show (overrides date)
        #[arg(long)]
        days: Option<u32>,
    },
    /// Get HRV (heart rate variability) data
    Hrv {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get fitness age
    FitnessAge {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// List weight entries
    Weight {
        /// Start date (YYYY-MM-DD)
        #[arg(long)]
        from: Option<String>,
        /// End date (YYYY-MM-DD)
        #[arg(long)]
        to: Option<String>,
    },
    /// Add weight entry
    WeightAdd {
        /// Weight value
        weight: f64,
        /// Unit (kg or lbs)
        #[arg(short, long, default_value = "kg")]
        unit: String,
    },
    /// Get lactate threshold
    LactateThreshold {
        /// Number of days to show (default: 90)
        #[arg(long, default_value = "90")]
        days: u32,
    },
    /// Get race predictions
    RacePredictions {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get endurance score
    EnduranceScore {
        /// Number of days to show (default: 30)
        #[arg(long, default_value = "30")]
        days: u32,
    },
    /// Get hill score
    HillScore {
        /// Number of days to show (default: 30)
        #[arg(long, default_value = "30")]
        days: u32,
    },
    /// Get SpO2 (blood oxygen) data
    Spo2 {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get respiration data
    Respiration {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get intensity minutes
    IntensityMinutes {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get blood pressure data
    BloodPressure {
        /// Start date (YYYY-MM-DD)
        #[arg(long)]
        from: Option<String>,
        /// End date (YYYY-MM-DD)
        #[arg(long)]
        to: Option<String>,
    },
    /// Get hydration data
    Hydration {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get personal records
    PersonalRecords,
    /// Get performance summary (all performance metrics)
    PerformanceSummary {
        /// Date (YYYY-MM-DD), defaults to today
        #[arg(short, long)]
        date: Option<String>,
    },
    /// Get health insights (sleep/stress correlations)
    Insights {
        /// Number of days to analyze (default: 28)
        #[arg(long, default_value = "28")]
        days: u32,
    },
}

#[derive(Subcommand)]
enum DeviceCommands {
    /// List registered devices
    List,
    /// Get device info
    Get {
        /// Device ID
        id: String,
    },
    /// Show device history from synced activities
    History {
        /// Storage directory path
        #[arg(long = "storage", alias = "db")]
        storage: Option<String>,
    },
}

#[derive(Subcommand)]
enum ProfileCommands {
    /// Show user profile
    Show,
    /// Show user settings
    Settings,
}

#[derive(Subcommand)]
enum SyncCommands {
    /// Run sync operation
    Run {
        /// Storage directory path
        #[arg(long = "storage", alias = "db")]
        storage: Option<String>,
        /// Sync activities only
        #[arg(long)]
        activities: bool,
        /// Sync health data only
        #[arg(long)]
        health: bool,
        /// Sync performance metrics only
        #[arg(long)]
        performance: bool,
        /// Start date (YYYY-MM-DD)
        #[arg(long)]
        from: Option<String>,
        /// End date (YYYY-MM-DD)
        #[arg(long)]
        to: Option<String>,
        /// Dry run (plan only, don't execute)
        #[arg(long)]
        dry_run: bool,
        /// Run backfill to sync historical data (instead of latest)
        #[arg(long)]
        backfill: bool,
        /// Force re-sync (ignore existing data)
        #[arg(long)]
        force: bool,
    },
    /// Show sync status
    Status {
        /// Storage directory path
        #[arg(long = "storage", alias = "db")]
        storage: Option<String>,
    },
    /// Reset failed tasks to pending
    Reset {
        /// Storage directory path
        #[arg(long = "storage", alias = "db")]
        storage: Option<String>,
    },
    /// Clear all pending tasks
    Clear {
        /// Storage directory path
        #[arg(long = "storage", alias = "db")]
        storage: Option<String>,
    },
}

#[derive(Subcommand)]
enum WorkoutCommands {
    #[command(flatten)]
    Delivery(commands::delivery::DeliveryCommands),
    #[command(flatten)]
    Calendar(commands::calendar::CalendarCommands),
    /// List workouts
    List {
        /// Number of workouts to show
        #[arg(short, long, default_value = "50")]
        limit: u32,
        /// Starting offset
        #[arg(short, long, default_value = "0")]
        start: u32,
    },
    /// Get workout details
    Get {
        /// Workout ID
        id: u64,
    },
    /// List workout type enumerations (step/condition/target/sport types)
    Types,
    /// Create a workout from compact step notation
    Create {
        /// Workout name (1-32 characters)
        #[arg(short, long, required_unless_present = "file")]
        name: Option<String>,
        /// Compact step notation, e.g. "wu 10m @z2; 3x(int 4m @z4, rec 3m @z3); cd 10m @z1"
        #[arg(long, conflicts_with = "file", required_unless_present = "file")]
        steps: Option<String>,
        /// Raw WorkoutCreate JSON file (escape hatch; --name/--description override its fields)
        #[arg(long, value_name = "JSON")]
        file: Option<PathBuf>,
        /// Workout description
        #[arg(short, long)]
        description: Option<String>,
        /// Schedule the created workout to this date
        #[arg(long, value_name = "YYYY-MM-DD")]
        schedule: Option<String>,
        /// Print the Garmin JSON payload and exit without making any network call
        #[arg(long)]
        dry_run: bool,
    },
    /// Schedule a workout to a calendar date
    Schedule {
        /// Workout ID
        id: u64,
        /// Date (YYYY-MM-DD)
        date: String,
    },
    /// Delete a saved workout from Garmin Connect. The watch copy remains.
    Delete {
        /// Workout ID
        id: u64,
        /// Skip the confirmation prompt
        #[arg(short, long)]
        yes: bool,
    },
    /// Download workout as a FIT file
    Download {
        /// Workout ID
        id: u64,
        /// Output file path
        #[arg(short, long)]
        output: Option<String>,
    },
}

#[tokio::main]
pub async fn run() -> crate::Result<()> {
    let cli = Cli::parse();

    // Offline and USB-only commands never need Connect credentials.
    if let Commands::Watch { command } = &cli.command {
        if !command.needs_connect() {
            return report(command.run(None).await);
        }
    }

    // Resolve the Garmin region before dispatching. SsoClient and
    // GarminClient read GARMIN_DOMAIN when they are constructed, so the
    // selected region must be exported here.
    // A workout preview never needs to open the user's credential store.
    let domain = if matches!(
        &cli.command,
        Commands::Workouts {
            command: WorkoutCommands::Create { dry_run: true, .. }
        }
    ) {
        resolve_domain(cli.domain.as_deref().unwrap_or(GLOBAL_DOMAIN))?
    } else {
        resolve_effective_domain(cli.domain.as_deref(), cli.profile.as_deref())?
    };
    std::env::set_var("GARMIN_DOMAIN", &domain);

    let result = match cli.command {
        Commands::Auth { command } => match command {
            AuthCommands::Login { email } => commands::login(email, cli.profile).await,
            AuthCommands::Logout => commands::logout(cli.profile).await,
            AuthCommands::Status => commands::status(cli.profile).await,
        },
        Commands::Activities { command } => match command {
            ActivityCommands::List { limit, start } => {
                commands::list_activities(limit, start, cli.profile).await
            }
            ActivityCommands::Get { id } => commands::get_activity(id, cli.profile).await,
            ActivityCommands::Download {
                id,
                file_type,
                output,
            } => commands::download_activity(id, &file_type, output, cli.profile).await,
            ActivityCommands::Upload { file } => {
                commands::upload_activity(&file, cli.profile).await
            }
            ActivityCommands::Note { command } => match command {
                NoteCommands::Get { id } => commands::activity_note_get(id, cli.profile).await,
                NoteCommands::Set { id, note } => {
                    commands::activity_note_set(id, &note, cli.profile).await
                }
                NoteCommands::Clear { id } => commands::activity_note_clear(id, cli.profile).await,
            },
        },
        Commands::Health { command } => match command {
            HealthCommands::Summary { date } => commands::summary(date, cli.profile).await,
            HealthCommands::Sleep { date, days } => {
                if let Some(d) = days {
                    commands::sleep_range(d, cli.profile).await
                } else {
                    commands::sleep(date, cli.profile).await
                }
            }
            HealthCommands::Stress { date, days } => {
                if let Some(d) = days {
                    commands::stress_range(d, cli.profile).await
                } else {
                    commands::stress(date, cli.profile).await
                }
            }
            HealthCommands::BodyBattery { date, days } => {
                if let Some(d) = days {
                    commands::body_battery_range(d, cli.profile).await
                } else {
                    commands::body_battery(date, cli.profile).await
                }
            }
            HealthCommands::HeartRate { date } => commands::heart_rate(date, cli.profile).await,
            HealthCommands::Steps { days } => commands::steps(Some(days), cli.profile).await,
            HealthCommands::Calories { days } => commands::calories(Some(days), cli.profile).await,
            HealthCommands::Vo2max { date } => commands::vo2max(date, cli.profile).await,
            HealthCommands::TrainingReadiness { date, days } => {
                if let Some(d) = days {
                    commands::training_readiness_range(d, cli.profile).await
                } else {
                    commands::training_readiness(date, cli.profile).await
                }
            }
            HealthCommands::TrainingStatus { date, days } => {
                if let Some(d) = days {
                    commands::training_status_range(d, cli.profile).await
                } else {
                    commands::training_status(date, cli.profile).await
                }
            }
            HealthCommands::Hrv { date } => commands::hrv(date, cli.profile).await,
            HealthCommands::FitnessAge { date } => commands::fitness_age(date, cli.profile).await,
            HealthCommands::Weight { from, to } => {
                commands::list_weight(from, to, cli.profile).await
            }
            HealthCommands::WeightAdd { weight, unit } => {
                commands::add_weight(weight, &unit, cli.profile).await
            }
            HealthCommands::LactateThreshold { days } => {
                commands::lactate_threshold(Some(days), cli.profile).await
            }
            HealthCommands::RacePredictions { date } => {
                commands::race_predictions(date, cli.profile).await
            }
            HealthCommands::EnduranceScore { days } => {
                commands::endurance_score(Some(days), cli.profile).await
            }
            HealthCommands::HillScore { days } => {
                commands::hill_score(Some(days), cli.profile).await
            }
            HealthCommands::Spo2 { date } => commands::spo2(date, cli.profile).await,
            HealthCommands::Respiration { date } => commands::respiration(date, cli.profile).await,
            HealthCommands::IntensityMinutes { date } => {
                commands::intensity_minutes(date, cli.profile).await
            }
            HealthCommands::BloodPressure { from, to } => {
                commands::blood_pressure(from, to, cli.profile).await
            }
            HealthCommands::Hydration { date } => commands::hydration(date, cli.profile).await,
            HealthCommands::PersonalRecords => commands::personal_records(cli.profile).await,
            HealthCommands::PerformanceSummary { date } => {
                commands::performance_summary(date, cli.profile).await
            }
            HealthCommands::Insights { days } => commands::insights(days, cli.profile).await,
        },
        Commands::Devices { command } => match command {
            DeviceCommands::List => commands::list_devices(cli.profile).await,
            DeviceCommands::Get { id } => commands::get_device(&id, cli.profile).await,
            DeviceCommands::History { storage } => commands::device_history(storage).await,
        },
        Commands::Profile { command } => match command {
            ProfileCommands::Show => commands::show_profile(cli.profile).await,
            ProfileCommands::Settings => commands::show_settings(cli.profile).await,
        },
        Commands::Sync { command } => match command {
            SyncCommands::Run {
                storage,
                activities,
                health,
                performance,
                from,
                to,
                dry_run,
                backfill,
                force,
            } => {
                commands::sync_run(
                    cli.profile,
                    storage,
                    activities,
                    health,
                    performance,
                    from,
                    to,
                    dry_run,
                    backfill,
                    force,
                )
                .await
            }
            SyncCommands::Status { storage } => commands::sync_status(cli.profile, storage).await,
            SyncCommands::Reset { storage } => commands::sync_reset(storage).await,
            SyncCommands::Clear { storage } => commands::sync_clear(storage).await,
        },
        Commands::Watch { command } => command.run(cli.profile).await,
        Commands::Workouts { command } => match command {
            WorkoutCommands::Delivery(command) => {
                commands::delivery::run(command, cli.profile).await
            }
            WorkoutCommands::Calendar(command) => {
                commands::calendar::run(command, cli.profile).await
            }
            WorkoutCommands::List { limit, start } => {
                commands::list_workouts(limit, start, cli.profile).await
            }
            WorkoutCommands::Get { id } => commands::get_workout(id, cli.profile).await,
            WorkoutCommands::Types => commands::workout_types(cli.profile).await,
            WorkoutCommands::Create {
                name,
                steps,
                file,
                description,
                schedule,
                dry_run,
            } => {
                commands::create_workout(
                    name,
                    steps,
                    file,
                    description,
                    schedule,
                    dry_run,
                    cli.profile,
                )
                .await
            }
            WorkoutCommands::Schedule { id, date } => {
                commands::schedule_workout(id, date, cli.profile).await
            }
            WorkoutCommands::Delete { id, yes } => {
                commands::delete_workout(id, yes, cli.profile).await
            }
            WorkoutCommands::Download { id, output } => {
                commands::download_workout(id, output, cli.profile).await
            }
        },
    };

    report(result)
}

fn report(result: crate::Result<()>) -> crate::Result<()> {
    if let Err(e) = result {
        eprintln!("Error: {}", crate::error::format_user_error(&e));
        std::process::exit(1);
    }

    Ok(())
}

/// Resolve which Garmin region to use.
///
/// Priority:
/// 1. explicit `--domain` (or the `GARMIN_DOMAIN` environment variable, which
///    clap already folds into the same argument)
/// 2. the region recorded in already-saved credentials, so users who logged
///    in on garmin.cn keep working without passing `--domain` every time
/// 3. international (`garmin.com`)
fn resolve_effective_domain(
    cli_domain: Option<&str>,
    profile: Option<&str>,
) -> crate::Result<String> {
    if let Some(domain) = cli_domain.filter(|d| !d.trim().is_empty()) {
        return resolve_domain(domain);
    }

    if let Ok(store) = crate::config::CredentialStore::new(profile.map(str::to_owned)) {
        if let Ok(Some((oauth1, _))) = store.load_tokens() {
            if let Ok(domain) = resolve_domain(&oauth1.domain) {
                return Ok(domain);
            }
        }
    }

    Ok(GLOBAL_DOMAIN.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_known_regions() {
        assert_eq!(resolve_domain("com").unwrap(), "garmin.com");
        assert_eq!(resolve_domain("garmin.com").unwrap(), "garmin.com");
        assert_eq!(resolve_domain("cn").unwrap(), "garmin.cn");
        assert_eq!(resolve_domain("china").unwrap(), "garmin.cn");
        assert_eq!(resolve_domain("garmin.cn").unwrap(), "garmin.cn");
        assert!(resolve_domain("example.org").is_err());
    }

    #[test]
    fn accepts_domain_flag_before_or_after_subcommand() {
        assert!(Cli::try_parse_from(["garmin", "--domain", "cn", "auth", "status"]).is_ok());
        assert!(Cli::try_parse_from(["garmin", "auth", "status", "--domain", "cn"]).is_ok());
    }

    #[test]
    fn rejects_removed_format_flag() {
        assert!(Cli::try_parse_from(["garmin", "--format", "json", "auth", "status"]).is_err());
    }

    #[test]
    fn rejects_removed_watch_command() {
        assert!(Cli::try_parse_from(["garmin", "watch"]).is_err());
    }

    #[test]
    fn rejects_removed_simple_flag() {
        assert!(Cli::try_parse_from(["garmin", "sync", "run", "--simple"]).is_err());
    }

    #[test]
    fn accepts_storage_alias_for_sync() {
        assert!(Cli::try_parse_from(["garmin", "sync", "status", "--storage", "/tmp"]).is_ok());
        assert!(Cli::try_parse_from(["garmin", "sync", "status", "--db", "/tmp"]).is_ok());
    }

    #[test]
    fn workouts_create_accepts_name_and_steps() {
        assert!(Cli::try_parse_from([
            "garmin",
            "workouts",
            "create",
            "--name",
            "Tempo",
            "--steps",
            "wu 10m @z2; cd 10m @z1",
        ])
        .is_ok());
    }

    #[test]
    fn workouts_create_rejects_steps_and_file_together() {
        assert!(Cli::try_parse_from([
            "garmin",
            "workouts",
            "create",
            "--name",
            "Tempo",
            "--steps",
            "wu 10m",
            "--file",
            "workout.json",
        ])
        .is_err());
    }

    #[test]
    fn workouts_create_rejects_neither_steps_nor_file() {
        assert!(Cli::try_parse_from(["garmin", "workouts", "create", "--name", "Tempo"]).is_err());
    }

    #[test]
    fn workouts_create_file_without_name_is_ok() {
        assert!(
            Cli::try_parse_from(["garmin", "workouts", "create", "--file", "workout.json",])
                .is_ok()
        );
    }

    #[test]
    fn workouts_schedule_parse() {
        assert!(
            Cli::try_parse_from(["garmin", "workouts", "schedule", "123", "2026-10-02"]).is_ok()
        );
    }

    #[test]
    fn workouts_delete_parse() {
        assert!(Cli::try_parse_from(["garmin", "workouts", "delete", "123"]).is_ok());
        assert!(Cli::try_parse_from(["garmin", "workouts", "delete", "123", "--yes"]).is_ok());
    }
}
