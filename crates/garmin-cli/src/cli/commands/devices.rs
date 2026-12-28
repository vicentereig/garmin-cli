//! Device commands for garmin-cli

use std::collections::HashMap;

use serde_json::Value;

use crate::client::{current_domain, resolve_domain, GarminClient, OAuth1Token, OAuth2Token};
use crate::config::CredentialStore;
use crate::db::models::Activity;
use crate::error::{GarminError, Result};
use crate::storage::default_storage_path;
use crate::storage::ParquetStore;

use super::auth::refresh_token;

pub(super) const REGISTRATIONS: &str = "/device-service/deviceregistration/devices";

// The registration endpoint calls the queue target deviceId. Do not substitute
// a serial number, deviceTypePk, or device ID from an activity.
pub(super) fn id(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| {
            let digits = value.as_str()?;
            digits
                .bytes()
                .all(|c| c.is_ascii_digit())
                .then(|| digits.parse().ok())?
        })
        .filter(|&n| n != 0)
}

pub(super) fn check_domain(selected: &str, issued: &str) -> Result<()> {
    if selected != resolve_domain(issued)? {
        return Err(GarminError::config("The selected domain does not match the saved profile. Select the matching profile or log in for this region."));
    }
    Ok(())
}

pub(super) async fn session(store: &CredentialStore) -> Result<(String, OAuth1Token, OAuth2Token)> {
    let domain = current_domain();
    let (oauth1, token) = refresh_token(store).await?;
    check_domain(&domain, &oauth1.domain)?;
    Ok((domain, oauth1, token))
}

// Sport keys and registration flags follow gccli's CanReceive mapping.
const SPORT_FLAGS: &[(&str, &str)] = &[
    ("running", "runningWorkoutCapable"),
    ("cycling", "cyclingWorkoutCapable"),
    ("other", "customWorkoutCapable"),
    ("swimming", "swimWorkoutCapable"),
    ("strength_training", "strengthWorkoutCapable"),
    ("cardio_training", "cardioWorkoutCapable"),
    ("yoga", "yogaWorkoutCapable"),
    ("pilates", "pilatesWorkoutCapable"),
    ("mobility", "mobilityWorkoutCapable"),
    ("hiit", "hiitWorkoutCapable"),
    ("multi_sport", "multisportWorkoutCapable"),
    ("rucking", "ruckingWorkoutsCapable"),
    ("walking", "walkWorkoutCapable"),
];

pub(super) fn supports(device: &Value, sport: &str) -> bool {
    SPORT_FLAGS
        .iter()
        .any(|&(key, flag)| key == sport && device[flag] == true)
}

pub(super) fn supports_fit(device: &Value) -> bool {
    device["workoutCapable"] == true
        && (device["workoutFileType"].is_null() || device["workoutFileType"] == "FIT")
}

fn capabilities(device: &Value) -> String {
    let sports = SPORT_FLAGS
        .iter()
        .filter_map(|&(sport, _)| supports(device, sport).then_some(sport))
        .collect::<Vec<_>>()
        .join(", ");
    let flag = |key: &str| match device[key].as_bool() {
        Some(true) => "yes",
        Some(false) => "no",
        None => "unknown",
    };
    format!("workoutCapable={}  FIT={}  enhancedWorkoutStepCapable={}  swimWorkout2Capable={}  sports={}",
        flag("workoutCapable"), if supports_fit(device) { "yes" } else { "unsupported" },
        flag("enhancedWorkoutStepCapable"), flag("swimWorkout2Capable"),
        if sports.is_empty() { "none confirmed" } else { &sports })
}

/// List registered devices
pub async fn list(profile: Option<String>) -> Result<()> {
    let (domain, _, oauth2) = session(&CredentialStore::new(profile)?).await?;
    let client = GarminClient::new_with_base_url(&format!("https://connectapi.{domain}"));
    let devices: Vec<Value> = client.get_json(&oauth2, REGISTRATIONS).await?;

    if devices.is_empty() {
        println!("No devices found.");
        return Ok(());
    }

    println!(
        "{:<20} {:<20} {:<25} {:<15} {:<12}",
        "Device ID (--device)", "Device", "Model", "Software", "Last Sync"
    );
    println!("{}", "-".repeat(96));

    for device in &devices {
        let name = device
            .get("displayName")
            .or_else(|| device.get("deviceTypeName"))
            .and_then(|v| v.as_str())
            .unwrap_or("Unknown");

        let model = device
            .get("partNumber")
            .and_then(|v| v.as_str())
            .unwrap_or("-");

        let software = device
            .get("currentFirmwareVersion")
            .and_then(|v| v.as_str())
            .unwrap_or("-");

        let last_sync = device
            .get("lastSyncTime")
            .and_then(|v| v.as_str())
            .map(|s| s.split('T').next().unwrap_or(s))
            .unwrap_or("-");

        println!(
            "{:<20} {:<20} {:<25} {:<15} {:<12}",
            id(&device["deviceId"])
                .map(|n| n.to_string())
                .unwrap_or_else(|| "-".into()),
            truncate(name, 19),
            truncate(model, 24),
            truncate(software, 14),
            last_sync
        );
        println!("  {}", capabilities(device));
    }

    println!("\nTotal: {} device(s)", devices.len());

    Ok(())
}

/// Get device info
pub async fn get(device_id: &str, profile: Option<String>) -> Result<()> {
    let store = CredentialStore::new(profile)?;
    let (_, oauth2) = refresh_token(&store).await?;

    let client = GarminClient::new();

    let path = format!(
        "/device-service/deviceservice/device-info/settings/{}",
        device_id
    );

    let data: serde_json::Value = client.get_json(&oauth2, &path).await?;

    println!("{}", serde_json::to_string_pretty(&data)?);

    Ok(())
}

fn truncate(s: &str, max_len: usize) -> String {
    if s.chars().count() <= max_len {
        s.to_string()
    } else {
        format!(
            "{}...",
            s.chars()
                .take(max_len.saturating_sub(3))
                .collect::<String>()
        )
    }
}

/// Show device history from synced activities
pub async fn history(storage_path: Option<String>) -> Result<()> {
    let storage_path = storage_path
        .map(std::path::PathBuf::from)
        .unwrap_or_else(default_storage_path);

    let activities_path = storage_path.join("activities");
    if !activities_path.exists() {
        println!("No activities found at: {}", activities_path.display());
        println!("Run 'garmin sync run' to sync your activities first.");
        return Ok(());
    }

    let store = ParquetStore::new(&storage_path);
    let mut devices = collect_device_history(store.read_activities()?);

    if devices.is_empty() {
        println!("No device history found in synced activities.");
        println!("Make sure you have synced activities with 'garmin sync run'.");
        return Ok(());
    }

    println!("Device history (from synced activities):\n");
    println!(
        "{:<15} {:<12} {:<12} {:<12} {:>10}",
        "Device ID", "Type PK", "First Used", "Last Used", "Activities"
    );
    println!("{}", "-".repeat(65));

    devices.sort_by_key(|device| device.first_activity);

    for device in &devices {
        let device_type_str = device
            .device_type
            .map(|device_type| device_type.to_string())
            .unwrap_or_else(|| "-".to_string());
        let first_date = device.first_activity.date_naive().to_string();
        let last_date = device.last_activity.date_naive().to_string();

        println!(
            "{:<15} {:<12} {:<12} {:<12} {:>10}",
            truncate(&device.device_id, 14),
            truncate(&device_type_str, 11),
            first_date,
            last_date,
            device.activity_count
        );
    }

    println!("\nTotal: {} device(s) found", devices.len());

    // Show a note about device type lookup
    println!("\nNote: Device Type PK can be looked up in Garmin's device database.");
    println!("Common types: 37010=Forerunner 955, 30380=Edge 810, etc.");

    Ok(())
}

#[derive(Debug)]
struct DeviceHistory {
    device_id: String,
    device_type: Option<i64>,
    first_activity: chrono::DateTime<chrono::Utc>,
    last_activity: chrono::DateTime<chrono::Utc>,
    activity_count: usize,
}

fn collect_device_history(activities: Vec<Activity>) -> Vec<DeviceHistory> {
    let mut devices: HashMap<(String, Option<i64>), DeviceHistory> = HashMap::new();

    for activity in activities {
        let Some(start_time) = activity.start_time_local else {
            continue;
        };
        let Some((device_id, device_type)) = activity_device_metadata(&activity) else {
            continue;
        };

        let entry = devices
            .entry((device_id.clone(), device_type))
            .or_insert_with(|| DeviceHistory {
                device_id,
                device_type,
                first_activity: start_time,
                last_activity: start_time,
                activity_count: 0,
            });

        entry.first_activity = entry.first_activity.min(start_time);
        entry.last_activity = entry.last_activity.max(start_time);
        entry.activity_count += 1;
    }

    devices.into_values().collect()
}

fn activity_device_metadata(activity: &Activity) -> Option<(String, Option<i64>)> {
    let metadata = activity
        .raw_json
        .as_ref()?
        .get("metadataDTO")?
        .get("deviceMetaDataDTO")?;

    let device_id = metadata.get("deviceId").and_then(json_value_to_string)?;
    let device_type = metadata.get("deviceTypePk").and_then(|value| {
        value
            .as_i64()
            .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
    });

    Some((device_id, device_type))
}

fn json_value_to_string(value: &serde_json::Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_string)
        .or_else(|| value.as_i64().map(|number| number.to_string()))
}
