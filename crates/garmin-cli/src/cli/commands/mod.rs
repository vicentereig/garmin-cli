pub mod activities;
pub mod auth;
pub mod calendar;
pub mod delivery;
pub mod devices;
pub mod health;
pub mod profile;
pub mod sync;
pub mod weight;
pub mod workouts;

pub use activities::{
    download as download_activity, get as get_activity, list as list_activities,
    note_clear as activity_note_clear, note_get as activity_note_get,
    note_set as activity_note_set, upload as upload_activity,
};
pub use auth::{login, logout, status};
pub use devices::{get as get_device, history as device_history, list as list_devices};
pub use health::{
    blood_pressure, body_battery, body_battery_range, calories, endurance_score, fitness_age,
    heart_rate, hill_score, hrv, hydration, insights, intensity_minutes, lactate_threshold,
    performance_summary, personal_records, race_predictions, respiration, sleep, sleep_range, spo2,
    steps, stress, stress_range, summary, training_readiness, training_readiness_range,
    training_status, training_status_range, vo2max,
};
pub use profile::{settings as show_settings, show as show_profile};
pub use sync::{clear as sync_clear, reset as sync_reset, run as sync_run, status as sync_status};
pub use weight::{add as add_weight, latest as latest_weight, list as list_weight};
pub use workouts::{
    create as create_workout, delete as delete_workout, download as download_workout,
    get as get_workout, list as list_workouts, schedule as schedule_workout,
    types as workout_types,
};

// Current socialProfile responses use profileId for workout.ownerId. Older
// responses exposed userProfilePK. The separate social id is not an owner ID.
fn workout_owner(profile: &serde_json::Value) -> crate::Result<u64> {
    let bad = || crate::GarminError::invalid_response("Missing or conflicting workout owner ID");
    let mut owner = None;
    for key in ["profileId", "userProfilePK"] {
        if let Some(value) = profile.get(key) {
            let id = devices::id(value).ok_or_else(bad)?;
            if owner.replace(id).is_some_and(|previous| previous != id) {
                return Err(bad());
            }
        }
    }
    owner.ok_or_else(bad)
}

// A partial page cannot establish an absent message or calendar occurrence.
fn snapshot_total(response: &reqwest::Response) -> crate::Result<Option<usize>> {
    let bad = || {
        crate::GarminError::invalid_response(
            "Incomplete or paginated response. Cannot confirm a complete listing.",
        )
    };
    let headers = response.headers();
    if ["link", "content-range", "x-next-page", "x-next-cursor"]
        .iter()
        .any(|key| headers.contains_key(*key))
    {
        return Err(bad());
    }
    let mut total = None;
    for raw in headers.get_all("x-total-count") {
        let n = raw
            .to_str()
            .ok()
            .filter(|s| s.bytes().all(|c| c.is_ascii_digit()))
            .and_then(|s| s.parse::<usize>().ok())
            .ok_or_else(bad)?;
        if total.replace(n).is_some_and(|earlier| earlier != n) {
            return Err(bad());
        }
    }
    Ok(total)
}

#[cfg(test)]
mod owner_tests {
    use super::workout_owner;
    use serde_json::json;
    #[test]
    fn ignores_social_id_and_rejects_conflicting_owner_fields() {
        assert_eq!(workout_owner(&json!({"id":8,"profileId":5})).unwrap(), 5);
        assert!(workout_owner(&json!({"id":8})).is_err());
        assert!(workout_owner(&json!({"profileId":5,"userProfilePK":6})).is_err());
    }
}
