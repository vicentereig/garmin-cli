//! Read-only Connect evidence for one explicitly attested disposable workout.
//! An empty reasons list cannot establish USB identity, local favourites,
//! schedules outside the window, or that an installed copy is safe to remove.

use chrono::{Datelike, Days, Local, Months, NaiveDate};
use fitparser::profile::MesgNum;
use serde_json::Value;

use super::super::{calendar, snapshot_total};
use super::{
    account_id, current_domain, devices, id, CredentialStore, Message, Target, GLOBAL_DOMAIN,
};
use crate::{GarminError, Result};

#[derive(Debug, PartialEq)]
pub(crate) struct Protection {
    pub account: u64,
    pub firmware: String,
    pub model: String,
    pub domain: String,
    pub fit: Vec<u8>,
    pub name: String,
    pub reasons: Vec<String>,
    pub calendar_scope: String,
    pub disposable: bool,
}

pub(crate) async fn protect(profile: Option<String>, device: u64, id: u64) -> Result<Protection> {
    if device == 0 || !(1..=i64::MAX as u64).contains(&id) {
        return Err(GarminError::invalid_param("Invalid device or workout ID"));
    }
    // Never refresh or persist credentials in this read-only preflight.
    let domain = current_domain();
    if domain != GLOBAL_DOMAIN {
        return Err(GarminError::config(
            "USB protection checks require garmin.com",
        ));
    }
    let profile = profile.unwrap_or_else(|| "default".into());
    if !crate::config::data_dir()?.join(&profile).is_dir() {
        return Err(GarminError::NotAuthenticated);
    }
    let store = CredentialStore::new(Some(profile))?;
    let (oauth1, token) = store.load_tokens()?.ok_or(GarminError::NotAuthenticated)?;
    devices::check_domain(&domain, &oauth1.domain)?;
    if token.is_expired() {
        return Err(GarminError::NotAuthenticated);
    }
    let base = format!("https://connectapi.{domain}");
    let target = Target::load(domain, base, token, device, move |target| {
        let (latest, access) = store.load_tokens()?.ok_or(GarminError::NotAuthenticated)?;
        if latest != oauth1
            || access != target.token
            || access.is_expired()
            || current_domain() != target.domain
        {
            return Err(GarminError::config("Account credentials or region changed"));
        }
        Ok(())
    })
    .await?;
    target.protection(id, Local::now().date_naive()).await
}

impl Target {
    async fn protection(&self, workout_id: u64, today: NaiveDate) -> Result<Protection> {
        let path = format!("/workout-service/workout/{workout_id}");
        let response = self.client.get(&self.token, &path).await?;
        if response.status() != 200 || snapshot_total(&response)?.is_some_and(|n| n != 1) {
            return Err(GarminError::invalid_response("Incomplete saved workout"));
        }
        let workout: Value = response.json().await?;
        let mut result = Protection::new(
            self.account,
            &self.registration,
            workout_id,
            &workout,
            &self.domain,
        )?;
        let (from, to) = calendar_window(today);
        let items = calendar::protection_items(
            self.base.clone(),
            self.token.authorization_header(),
            from,
            to,
        )
        .await?;
        result.check_calendar(workout_id, from, to, &items)?;
        let path = format!("/workout-service/workout/FIT/{workout_id}");
        let response = self.client.get(&self.token, &path).await?;
        if response.status() != 200 || response.headers().contains_key("content-range") {
            return Err(GarminError::invalid_response(
                "Incomplete Connect workout FIT",
            ));
        }
        result.fit = checked_fit(response.bytes().await?.to_vec())?;
        result.check_queue(workout_id, &self.queue().await?);
        if account_id(&self.client, &self.token).await? != self.account {
            return Err(GarminError::config(
                "Account changed during protection checks",
            ));
        }
        (self.verify_session)(self)?;
        Ok(result)
    }
}

fn calendar_window(today: NaiveDate) -> (NaiveDate, NaiveDate) {
    let from = today.with_day(1).unwrap();
    (from, from + Months::new(3) - Days::new(1))
}

// A qualification run only accepts a fresh, deliberately labelled test
// template. No variable, flag or attestation can opt ordinary workouts in.
fn disposable(workout: &Value) -> bool {
    let Some(suffix) = workout["workoutName"]
        .as_str()
        .and_then(|n| n.strip_prefix("CLI Test "))
    else {
        return false;
    };
    if !(4..=12).contains(&suffix.len())
        || !suffix.bytes().all(|c| c.is_ascii_alphanumeric())
        || workout["description"] != format!("Disposable USB verification {suffix}")
        || workout["createdDate"] != workout["updatedDate"]
    {
        return false;
    }
    workout["createdDate"]
        .as_str()
        .and_then(|d| chrono::NaiveDateTime::parse_from_str(d, "%Y-%m-%dT%H:%M:%S%.f").ok())
        .is_some_and(|d| (0..=86400).contains(&(chrono::Utc::now() - d.and_utc()).num_seconds()))
}

impl Protection {
    fn new(
        account: u64,
        watch: &Value,
        workout_id: u64,
        workout: &Value,
        domain: &str,
    ) -> Result<Self> {
        if id(&workout["workoutId"]) != Some(workout_id)
            || id(&workout["ownerId"]) != Some(account)
            || id(&workout["author"]["userProfilePk"]) != Some(account)
        {
            return Err(GarminError::invalid_response(
                "Cannot verify workout ID, owner and author",
            ));
        }
        let name = workout["workoutName"]
            .as_str()
            .filter(|n| !n.trim().is_empty())
            .ok_or_else(|| GarminError::invalid_response("Missing saved workout name"))?;
        let model = watch["partNumber"].as_str().unwrap_or_default();
        let kind = watch["deviceTypeName"]
            .as_str()
            .unwrap_or_default()
            .replace('®', "");
        // Only this registration is represented in the 955 fixture. A display
        // name is user-editable and cannot establish the registered model.
        if model != "006-B4024-00"
            || (!watch["deviceTypeName"].is_null() && kind != "Forerunner 955 Solar")
            || !devices::supports_fit(watch)
            || ["ownerId", "userProfilePk", "userProfilePK"]
                .iter()
                .any(|key| watch.get(*key).is_some_and(|v| id(v) != Some(account)))
        {
            return Err(GarminError::invalid_param(
                "Unverified Forerunner 955 Solar registration",
            ));
        }
        let firmware = watch["currentFirmwareVersion"]
            .as_str()
            .filter(|version| {
                version.split_once('.').is_some_and(|(major, minor)| {
                    major.bytes().all(|c| c.is_ascii_digit())
                        && major.parse::<u32>().is_ok_and(|n| n > 0)
                        && !minor.is_empty()
                        && minor.bytes().all(|c| c.is_ascii_digit())
                })
            })
            .ok_or_else(|| GarminError::invalid_response("Unverified registration firmware"))?;
        let mut reasons = Vec::new();
        let flagged = |keys: &[&str]| {
            keys.iter()
                .any(|key| !workout[*key].is_null() && workout[*key] != false)
        };
        if calendar::restricted_template(workout)
            || [
                "trainingPlanId",
                "atpPlanId",
                "consumer",
                "workoutProvider",
                "workoutSourceId",
            ]
            .iter()
            .any(|key| workout.get(*key) != Some(&Value::Null))
            || workout["shared"] != false
            || (!workout["sharedWithUsers"].is_null()
                && !workout["sharedWithUsers"]
                    .as_array()
                    .is_some_and(Vec::is_empty))
            || [
                "workoutNameI18nKey",
                "descriptionI18nKey",
                "templateId",
                "workoutTemplateId",
            ]
            .iter()
            .any(|key| !workout[*key].is_null())
            || flagged(&[
                "isTemplate",
                "template",
                "isWorkoutTemplate",
                "isPreloaded",
                "preloaded",
            ])
        {
            reasons.push("Plan, provider, shared, preloaded or unverified template".into());
        }
        let sport = workout["sportType"]["sportTypeKey"]
            .as_str()
            .unwrap_or_default();
        if !devices::supports(watch, sport)
            || workout["workoutSegments"]
                .as_array()
                .is_none_or(|segments| {
                    segments.is_empty()
                        || segments.iter().any(|segment| {
                            segment["workoutSteps"].as_array().is_none_or(Vec::is_empty)
                        })
                })
            || ["available", "isAvailable"]
                .iter()
                .any(|key| workout.get(*key).is_some_and(|v| v != true))
            || flagged(&["deleted", "isDeleted"])
        {
            reasons.push("Saved workout unavailable or unsupported by this registration".into());
        }
        if flagged(&["favorite", "isFavorite", "favourite", "isFavourite"]) {
            reasons.push("Favourite workout".into());
        }
        // The saved-workout fixtures have no complete schedule collection.
        // Treat positive hints as blocks, never as a replacement for the grid.
        if flagged(&["scheduled", "isScheduled"])
            || !workout["workoutScheduleId"].is_null()
            || ["workoutSchedules", "schedules"].iter().any(|key| {
                !workout[*key].is_null() && !workout[*key].as_array().is_some_and(Vec::is_empty)
            })
        {
            reasons.push("Saved workout has schedule metadata".into());
        }
        Ok(Self {
            account,
            firmware: firmware.into(),
            model: model.into(),
            domain: domain.into(),
            fit: Vec::new(),
            name: name.into(),
            reasons,
            calendar_scope: String::new(),
            disposable: disposable(workout),
        })
    }

    fn check_calendar(
        &mut self,
        workout_id: u64,
        from: NaiveDate,
        to: NaiveDate,
        items: &[Value],
    ) -> Result<()> {
        self.calendar_scope = format!("{from} through {to} only (local calendar dates)");
        let mut scheduled = false;
        for item in items {
            match id(&item["workoutId"]).filter(|n| *n <= i64::MAX as u64) {
                Some(n) => scheduled |= n == workout_id,
                None if item["itemType"] == "workout" || !item["workoutId"].is_null() => {
                    return Err(GarminError::invalid_response(
                        "Ambiguous calendar workout ID",
                    ));
                }
                None => (),
            }
        }
        if scheduled {
            self.reasons.push("Scheduled in Connect".into());
        }
        Ok(())
    }

    fn check_queue(&mut self, workout_id: u64, queue: &[Message]) {
        if queue.iter().any(|message| message.workout_id == workout_id) {
            self.reasons
                .push("Pending Connect transfer to this device".into());
        }
    }
}

fn checked_fit(bytes: Vec<u8>) -> Result<Vec<u8>> {
    let invalid = || GarminError::invalid_response("Unreadable or incomplete Connect workout FIT");
    let header = bytes.get(..12).ok_or_else(invalid)?;
    let len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
    if !matches!(header[0], 12 | 14)
        || &header[8..] != b".FIT"
        || len.checked_add(usize::from(header[0]) + 2) != Some(bytes.len())
    {
        return Err(invalid());
    }
    let records = std::panic::catch_unwind(|| fitparser::from_bytes(&bytes))
        .ok()
        .and_then(|result| result.ok())
        .ok_or_else(invalid)?;
    let count = |kind| records.iter().filter(|r| r.kind() == kind).count();
    let field = |kind, name: &str| {
        records
            .iter()
            .find(|r| r.kind() == kind)?
            .fields()
            .iter()
            .find(|f| f.name() == name)
            .map(|f| f.value().to_string())
    };
    let steps = count(MesgNum::WorkoutStep);
    if count(MesgNum::FileId) != 1
        || field(MesgNum::FileId, "type").as_deref() != Some("workout")
        || count(MesgNum::Workout) != 1
        || steps == 0
        || field(MesgNum::Workout, "num_valid_steps").and_then(|n| n.parse().ok()) != Some(steps)
    {
        return Err(invalid());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Replay the registration and saved-workout shapes in memory. All IDs
    // are synthetic. FIT bytes are the single-step file from watch_cli.rs.
    const FIT: &[u8] = &[
        12, 16, 0, 0, 55, 0, 0, 0, 46, 70, 73, 84, 64, 0, 0, 0, 0, 1, 0, 1, 0, 0, 5, 65, 0, 0, 26,
        0, 3, 4, 1, 0, 6, 2, 132, 8, 5, 7, 1, 1, 1, 0, 69, 97, 115, 121, 0, 66, 0, 0, 27, 0, 3,
        254, 2, 132, 1, 1, 0, 3, 1, 0, 2, 0, 0, 5, 2, 201, 96,
    ];

    fn watch() -> Value {
        json!({
            "deviceId":7, "partNumber":"006-B4024-00", "deviceTypeName":"Forerunner 955 Solar",
            "currentFirmwareVersion":"26.08", "workoutCapable":true, "runningWorkoutCapable":true
        })
    }

    fn workout() -> Value {
        json!({
            "workoutId":12, "ownerId":5, "author":{"userProfilePk":5}, "workoutName":"Easy",
            "trainingPlanId":null, "atpPlanId":null, "consumer":null, "workoutProvider":null,
            "workoutSourceId":null, "shared":false, "sportType":{"sportTypeKey":"running"},
            "workoutSegments":[{"workoutSteps":[{"type":"ExecutableStepDTO","stepType":{"stepTypeKey":"interval"}}]}]
        })
    }

    fn replay(watch: Value, workout: Value, items: &[Value], pending: u64) -> Result<Protection> {
        let account = super::super::super::workout_owner(&json!({"profileId":5,"id":6}))?;
        let mut result = Protection::new(account, &watch, 12, &workout, GLOBAL_DOMAIN)?;
        let (from, to) = calendar_window(NaiveDate::from_ymd_opt(2027, 12, 31).unwrap());
        result.check_calendar(12, from, to, items)?;
        result.fit = checked_fit(FIT.to_vec())?;
        let message = Message::parse(
            json!({
                "messageType":"workouts","messageId":8,"messageStatus":"new","deviceId":7,
                "metaData":{"messageUrl":format!("workout-service/workout/FIT/{pending}")}
            }),
            7,
            account,
        )?;
        result.check_queue(12, &[message]);
        Ok(result)
    }

    #[test]
    fn missing_type_name_requires_exact_hardware_part_number() {
        let mut unit = watch();
        unit.as_object_mut().unwrap().remove("deviceTypeName");
        assert!(replay(unit.clone(), workout(), &[], 13).is_ok());
        unit["partNumber"] = json!("unknown");
        assert!(replay(unit, workout(), &[], 13).is_err());
    }

    #[test]
    fn only_a_fresh_unchanged_test_template_qualifies() {
        let now = chrono::Utc::now()
            .naive_utc()
            .format("%Y-%m-%dT%H:%M:%S%.f")
            .to_string();
        let mut template = json!({"workoutName":"CLI Test ZZZZ","description":"Disposable USB verification ZZZZ","createdDate":now,"updatedDate":now});
        assert!(disposable(&template));
        template["updatedDate"] = json!("2020-01-02T03:04:05.0");
        assert!(!disposable(&template));
        template["createdDate"] = template["updatedDate"].clone();
        assert!(!disposable(&template));
        assert!(!disposable(&workout()));
    }

    #[test]
    fn disposable_unknown_favourite_and_same_schedule_id_for_another_workout() {
        let other = json!({"itemType":"workout","id":12,"workoutId":13});
        let result = replay(watch(), workout(), &[other], 13).unwrap();
        assert_eq!(
            result,
            Protection {
                disposable: false,
                account: 5,
                firmware: "26.08".into(),
                model: "006-B4024-00".into(),
                domain: GLOBAL_DOMAIN.into(),
                fit: FIT.to_vec(),
                name: "Easy".into(),
                reasons: vec![],
                calendar_scope: "2027-12-01 through 2028-02-29 only (local calendar dates)".into()
            }
        );
    }

    #[test]
    fn scheduled_and_pending_are_independent_blocks() {
        let item =
            json!({"itemType":"workout","id":13,"workoutId":"12","protectedWorkoutSchedule":true});
        let result = replay(watch(), workout(), &[item], 12).unwrap();
        assert_eq!(
            result.reasons,
            [
                "Scheduled in Connect",
                "Pending Connect transfer to this device"
            ]
        );
        let unknown = json!({"itemType":"workout","id":12});
        assert!(replay(watch(), workout(), &[unknown], 13).is_err());
    }

    #[test]
    fn rejects_wrong_identity_or_unsupported_registration() {
        for (field, value) in [
            ("ownerId", json!(6)),
            ("author", json!({"userProfilePk":6})),
            ("workoutId", json!(13)),
            ("workoutName", json!(" ")),
        ] {
            let mut data = workout();
            data[field] = value;
            assert!(replay(watch(), data, &[], 13).is_err(), "{field}");
        }
        for (field, value) in [
            ("deviceTypeName", json!("Different watch")),
            ("userProfilePk", json!(6)),
            ("partNumber", json!("other")),
            ("currentFirmwareVersion", json!(null)),
            ("currentFirmwareVersion", json!("unknown")),
            ("workoutCapable", json!(false)),
        ] {
            let mut registration = watch();
            registration[field] = value;
            assert!(replay(registration, workout(), &[], 13).is_err(), "{field}");
        }
    }

    #[test]
    fn protects_restricted_templates_unavailable_workouts_and_known_favourites() {
        for (field, value) in [
            ("trainingPlanId", json!(3)),
            ("atpPlanId", json!(4)),
            ("consumer", json!("provider")),
            ("workoutProvider", json!("external")),
            ("isTemplate", json!(true)),
            ("protected", json!("false")),
            ("shared", json!(true)),
            ("sharedWithUsers", json!([{}])),
            ("workoutSchedules", json!([{"workoutScheduleId":19}])),
            ("isAvailable", json!(false)),
            ("workoutSegments", json!([])),
            ("isFavorite", json!(true)),
        ] {
            let mut data = workout();
            data[field] = value;
            assert!(
                !replay(watch(), data, &[], 13).unwrap().reasons.is_empty(),
                "{field}"
            );
        }
        let mut data = workout();
        data.as_object_mut().unwrap().remove("trainingPlanId");
        assert!(!replay(watch(), data, &[], 13).unwrap().reasons.is_empty());
    }

    #[tokio::test]
    async fn invalid_selection_fails_before_profile_lookup() {
        use crate::cli::commands::delivery::{protect, Protection};
        for (device, workout) in [(0, 12), (7, 0), (7, u64::MAX)] {
            let result: Result<Protection> = protect(None, device, workout).await;
            assert!(matches!(result, Err(GarminError::InvalidParameter(_))));
        }
    }

    #[test]
    fn rejects_error_bodies_partial_chained_and_damaged_fit() {
        let mut damaged = FIT.to_vec();
        damaged[45] ^= 1;
        for data in [
            b"{}".to_vec(),
            FIT[..20].to_vec(),
            [FIT, FIT].concat(),
            damaged,
        ] {
            assert!(checked_fit(data).is_err());
        }
    }
}

#[tokio::test]
#[ignore = "Read-only qualification with a selected registration and workout"]
async fn live_qualification_read() {
    let device = std::env::var("GARMIN_TEST_REGISTRATION")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let workout = std::env::var("GARMIN_TEST_WORKOUT_ID")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let store = CredentialStore::new(None).unwrap();
    let (_, token) = store.load_tokens().unwrap().unwrap();
    let client = super::GarminClient::new();
    let account = account_id(&client, &token).await.unwrap();
    let watch = super::registration(&client, &token, device).await.unwrap();
    eprintln!(
        "Model {:?} type {:?} firmware {:?}",
        watch["partNumber"], watch["deviceTypeName"], watch["currentFirmwareVersion"]
    );
    for key in ["ownerId", "userProfilePk", "userProfilePK"] {
        eprintln!(
            "{key} present={} null={} matched={}",
            watch.get(key).is_some(),
            watch[key].is_null(),
            id(&watch[key]) == Some(account)
        );
    }
    let evidence = protect(None, device, workout).await.unwrap();
    assert_eq!(evidence.account, account);
    eprintln!(
        "Protections {:?}. Disposable {}",
        evidence.reasons, evidence.disposable
    );
}
