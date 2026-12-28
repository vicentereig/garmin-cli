//! Garmin Connect calendar occurrences. The calendar item ID addresses a
//! schedule. Its workoutId addresses a separate, reusable library record.

use std::io::{self, IsTerminal, Write};
use std::time::Duration;

use chrono::{Datelike, Months, NaiveDate};
use reqwest::{Client, Method, Response, StatusCode};
use serde_json::Value;

use super::auth::refresh_token;
use crate::client::{current_domain, resolve_domain, GLOBAL_DOMAIN};
use crate::config::CredentialStore;
use crate::{GarminError, Result};

#[derive(Debug, clap::Subcommand)]
pub enum CalendarCommands {
    /// List scheduled workouts by local calendar date, inclusive.
    Scheduled {
        /// First local date to include
        #[arg(long, value_name = "YYYY-MM-DD", value_parser = local_date)]
        from: NaiveDate,
        /// Last local date to include
        #[arg(long, value_name = "YYYY-MM-DD", value_parser = local_date)]
        to: NaiveDate,
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Remove one verified Connect occurrence. This cannot confirm removal from a watch.
    Unschedule {
        /// Schedule ID from 'workouts scheduled'.
        #[arg(value_parser = clap::value_parser!(u64).range(1..=i64::MAX as u64))]
        schedule_id: u64,
        /// Skip the prompt after verifying the occurrence.
        #[arg(long)]
        yes: bool,
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
}

fn local_date(raw: &str) -> Result<NaiveDate> {
    match NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        Ok(day) if raw.len() == 10 && day.year() > 0 && day.to_string() == raw => Ok(day),
        _ => Err(GarminError::InvalidDateFormat(raw.to_owned())),
    }
}

pub async fn run(command: CalendarCommands, profile: Option<String>) -> crate::Result<()> {
    let domain = current_domain();
    validate(
        &command,
        &domain,
        io::stdin().is_terminal() && io::stderr().is_terminal(),
    )?;
    let store = CredentialStore::new(profile)?;
    let (oauth1, token) = refresh_token(&store).await?;
    if resolve_domain(&oauth1.domain)? != domain {
        return Err(GarminError::config(
            "Profile region differs from selected region",
        ));
    }
    let api = Calendar::new(
        format!("https://connectapi.{domain}"),
        token.authorization_header(),
    )?;
    match command {
        CalendarCommands::Scheduled { from, to, json } => {
            let entries = api.list(from, to).await?;
            if json {
                let rows = entries
                    .iter()
                    .map(|e| {
                        serde_json::json!({
                            "date": e.day,
                            "scheduleId": e.id(),
                            "workoutId": e.workout_id(),
                            "sport": e.sport(),
                            "title": e.item["title"],
                            "status": e.status()
                        })
                    })
                    .collect::<Vec<_>>();
                println!("{}", serde_json::to_string(&rows)?);
            } else {
                print_entries(entries);
            }
            Ok(())
        }
        CalendarCommands::Unschedule {
            schedule_id,
            yes,
            json,
        } => {
            let removed = api
                .unschedule(
                    schedule_id,
                    |selected| Ok(yes || confirm(selected, store.profile(), &domain)?),
                    || {
                        let (latest, access) =
                            store.load_tokens()?.ok_or(GarminError::NotAuthenticated)?;
                        if latest != oauth1
                            || access != token
                            || current_domain() != domain
                            || access.is_expired()
                        {
                            return Err(GarminError::config(
                                "Account credentials or region changed",
                            ));
                        }
                        Ok(())
                    },
                )
                .await?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({"status":if removed.is_some(){"removed"}else{"aborted"},"scheduleId":schedule_id,"workoutId":removed.as_ref().map(|s|s.workout_id),"delivery":"unknown"})
                );
            } else if let Some(selected) = removed {
                println!("Removed schedule {schedule_id} on {} from Connect. Saved workout {} remains. Watch copies are unverified.", selected.day, selected.workout_id);
            } else {
                println!("Aborted.");
            }
            Ok(())
        }
    }
}

fn validate(command: &CalendarCommands, domain: &str, interactive: bool) -> Result<()> {
    match command {
        CalendarCommands::Scheduled { from, to, .. } if from > to => {
            return Err(GarminError::invalid_param(
                "--from must be on or before --to",
            ));
        }
        CalendarCommands::Unschedule { yes: false, .. } if !interactive => {
            return Err(GarminError::invalid_param(
                "Noninteractive unscheduling requires --yes",
            ));
        }
        CalendarCommands::Unschedule { .. } if domain != GLOBAL_DOMAIN => {
            return Err(GarminError::invalid_param(
                "Unscheduling is only supported for garmin.com",
            ));
        }
        _ => {}
    }
    Ok(())
}

fn confirm(selected: &Selection, profile: &str, domain: &str) -> Result<bool> {
    eprint!("Remove schedule {} on {} ({:?}, {:?}, workout {}) for {profile:?} (account {}, {domain}) from Connect? [y/N] ",
        selected.schedule_id, selected.day, selected.sport, selected.title, selected.workout_id, selected.owner);
    io::stderr().flush()?;
    let mut answer = String::new();
    io::stdin().read_line(&mut answer)?;
    Ok(matches!(
        answer.trim().to_ascii_lowercase().as_str(),
        "y" | "yes"
    ))
}

fn print_entries(entries: Vec<Entry>) {
    if entries.is_empty() {
        println!("No scheduled workouts found.");
        return;
    }
    println!("Date        Schedule ID   Workout ID    Sport         Workout");
    for entry in entries {
        let item = &entry.item;
        let label = match entry.status() {
            "protected" => " [protected]",
            "unverified" => " [unverified]",
            _ => "",
        };
        println!(
            "{}  {:<12}  {:<12}  {:<12}  {}{}",
            entry.day,
            display_id(entry.id()),
            display_id(entry.workout_id()),
            entry.sport().unwrap_or("-").escape_debug().to_string(),
            item["title"].as_str().unwrap_or("-").escape_debug(),
            label
        );
    }
}

fn display_id(id: Option<u64>) -> String {
    id.map(|id| id.to_string()).unwrap_or_else(|| "-".into())
}

fn id(value: &Value) -> Option<u64> {
    super::devices::id(value).filter(|n| *n <= i64::MAX as u64)
}

// Reject positive and malformed restriction flags on either representation.
// A schedule must additionally declare itself unprotected, with a matching owner.
fn restricted(value: &Value) -> bool {
    [
        "trainingPlanId",
        "atpPlanId",
        "atpPlanTypeId",
        "tpType",
        "consumer",
        "recurrenceId",
        "recurrenceRule",
        "recurrence",
        "parentId",
        "associatedActivityId",
        "planId",
        "trainingPlanTaskId",
        "seriesId",
        "trainingPlan",
    ]
    .iter()
    .any(|key| {
        // The monthly grid uses numeric zero for a standalone workout.
        // Its schedule and template still undergo independent plan checks.
        let standalone = *key == "trainingPlanId"
            && value["itemType"] == "workout"
            && value[*key].as_u64() == Some(0);
        !standalone && !value[*key].is_null()
    }) || [
        "protected",
        "protectedWorkoutSchedule",
        "itp",
        "race",
        "isRace",
        "isParent",
        "recurring",
        "isRecurring",
        "phasedTrainingPlan",
        "isTrainingPlan",
        "isProtected",
        "isReadOnly",
        "readOnly",
        "planManaged",
        "subscribed",
    ]
    .iter()
    .any(|key| !value[*key].is_null() && value[*key] != false)
        || ["editable", "isEditable", "canDelete"]
            .iter()
            .any(|key| value.get(*key).is_some_and(|flag| flag != true))
}

struct Entry {
    day: NaiveDate,
    item: Value,
}

impl Entry {
    fn status(&self) -> &'static str {
        if restricted(&self.item) || !self.is_workout() {
            "protected"
        } else if self.id().is_none()
            || self.workout_id().is_none()
            || self.item["protectedWorkoutSchedule"] != false
        {
            "unverified"
        } else {
            "scheduled"
        }
    }

    fn is_workout(&self) -> bool {
        self.item["itemType"] == "workout"
    }
    fn id(&self) -> Option<u64> {
        self.is_workout().then(|| id(&self.item["id"])).flatten()
    }
    fn workout_id(&self) -> Option<u64> {
        id(&self.item["workoutId"])
    }
    fn sport(&self) -> Option<&str> {
        self.item["sportTypeKey"]
            .as_str()
            .or_else(|| self.item["workoutTypeKey"].as_str())
    }
}

#[derive(PartialEq)]
struct Selection {
    schedule_id: u64,
    owner: u64,
    day: NaiveDate,
    workout_id: u64,
    title: String,
    sport: String,
}

impl Selection {
    fn matches_workout(&self, workout: &Value) -> bool {
        id(&workout["ownerId"]) == Some(self.owner)
            && id(&workout["workoutId"]) == Some(self.workout_id)
            && workout["workoutName"] == self.title
            && workout["sportType"]["sportTypeKey"] == self.sport
            && workout.get("trainingPlanId") == Some(&Value::Null)
            && !restricted(workout)
    }
}

// The shared client's DELETE discards the body and follows redirects. Pin all
// reads and the single write to the same host, with no redirects or retries.
struct Calendar {
    client: Client,
    base: String,
    authorization: String,
}

impl Calendar {
    fn new(base: String, authorization: String) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .user_agent("GCM-iOS-5.7.2.1")
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;
        Ok(Self {
            client,
            base,
            authorization,
        })
    }

    async fn request(&self, method: Method, path: &str) -> Result<Response> {
        Ok(self
            .client
            .request(method, format!("{}{path}", self.base))
            .header(reqwest::header::AUTHORIZATION, &self.authorization)
            .send()
            .await?)
    }

    async fn get(&self, path: &str) -> Result<Value> {
        let response = self.request(Method::GET, path).await?;
        if response.status() == StatusCode::UNAUTHORIZED {
            return Err(GarminError::NotAuthenticated);
        }
        if response.status() == StatusCode::TOO_MANY_REQUESTS {
            return Err(GarminError::RateLimited);
        }
        if response.status() != StatusCode::OK {
            return Err(GarminError::invalid_response(format!(
                "GET {path} returned {}",
                response.status()
            )));
        }
        let total = super::snapshot_total(&response)?;
        let data: Value = response.json().await?;
        if path.starts_with("/calendar-service/")
            && total.is_some_and(|n| data["calendarItems"].as_array().map(Vec::len) != Some(n))
        {
            return Err(GarminError::invalid_response("Incomplete calendar month"));
        }
        Ok(data)
    }

    // The API pages by zero-based month. The week grid can include dates from
    // adjacent months. Keep each day only on its own page, without UTC conversion.
    async fn list(&self, from: NaiveDate, to: NaiveDate) -> Result<Vec<Entry>> {
        let mut month = from.with_day(1).unwrap();
        let mut entries = Vec::new();
        while month <= to {
            let page = self
                .get(&format!(
                    "/calendar-service/year/{}/month/{}",
                    month.year(),
                    month.month0()
                ))
                .await?;
            let items = page["calendarItems"]
                .as_array()
                .ok_or_else(|| GarminError::invalid_response("Missing calendarItems"))?;
            if page.get("hasMore").is_some_and(|flag| flag != false)
                || !page["nextPageToken"].is_null()
                || !page["nextPage"].is_null()
                || page.get("startDate").is_some_and(|s| {
                    local_date(s.as_str().unwrap_or_default()).map_or(true, |d| d > month)
                })
                || page.get("endDate").is_some_and(|s| {
                    local_date(s.as_str().unwrap_or_default())
                        .map_or(true, |d| d < month + Months::new(1) - chrono::Days::new(1))
                })
            {
                return Err(GarminError::invalid_response("Incomplete calendar month"));
            }
            for item in items {
                let kind = item["itemType"]
                    .as_str()
                    .ok_or_else(|| GarminError::invalid_response("Missing calendar item type"))?;
                if !matches!(kind, "workout" | "trainingPlan" | "fbtAdaptiveWorkout") {
                    continue;
                }
                let day = local_date(item["date"].as_str().unwrap_or_default())?;
                if day.with_day(1) == Some(month) && (from..=to).contains(&day) {
                    entries.push(Entry {
                        day,
                        item: item.clone(),
                    });
                }
            }
            month = month + Months::new(1);
        }
        entries.sort_by_key(|item| (item.day, item.id()));
        Ok(entries)
    }

    async fn account(&self) -> Result<u64> {
        let profile = self.get("/userprofile-service/socialProfile").await?;
        super::workout_owner(&profile)
    }

    async fn select(&self, schedule_id: u64, owner: u64) -> Result<Selection> {
        let schedule = self
            .get(&format!("/workout-service/schedule/{schedule_id}"))
            .await?;
        let workout = &schedule["workout"];
        let invalid = || {
            GarminError::invalid_response(
                "Cannot verify a single editable schedule for this account",
            )
        };
        let selected = Selection {
            schedule_id,
            owner,
            day: local_date(schedule["calendarDate"].as_str().ok_or_else(invalid)?)?,
            workout_id: id(&workout["workoutId"]).ok_or_else(invalid)?,
            title: workout["workoutName"].as_str().ok_or_else(invalid)?.into(),
            sport: workout["sportType"]["sportTypeKey"]
                .as_str()
                .ok_or_else(invalid)?
                .into(),
        };
        if id(&schedule["workoutScheduleId"]) != Some(schedule_id)
            || id(&schedule["ownerId"]) != Some(owner)
            || schedule
                .get("workoutId")
                .is_some_and(|v| id(v) != Some(selected.workout_id))
            || schedule["protected"] != false
            || schedule["itp"] != false
            || restricted(&schedule)
            || selected.title.trim().is_empty()
            || selected.sport.trim().is_empty()
            || !selected.matches_workout(workout)
        {
            return Err(invalid());
        }
        Ok(selected)
    }

    async fn check_template(&self, selected: &Selection) -> Result<()> {
        let template = self
            .get(&format!("/workout-service/workout/{}", selected.workout_id))
            .await?;
        if !selected.matches_workout(&template) {
            return Err(GarminError::invalid_response(
                "Saved workout changed or belongs to another account",
            ));
        }
        Ok(())
    }

    fn check_entries(
        entries: Vec<Entry>,
        selected: &Selection,
        removed: bool,
    ) -> Result<Vec<(NaiveDate, u64)>> {
        let mut found = false;
        let mut siblings = Vec::new();
        let invalid = || {
            GarminError::invalid_response("Calendar entry missing, ambiguous, protected or changed")
        };
        for entry in entries {
            if entry.is_workout() && entry.id().is_none() {
                return Err(invalid());
            }
            if entry.id() == Some(selected.schedule_id) {
                if removed
                    || found
                    || entry.day != selected.day
                    || entry.workout_id() != Some(selected.workout_id)
                    || entry
                        .item
                        .get("ownerId")
                        .is_some_and(|v| id(v) != Some(selected.owner))
                    || entry
                        .item
                        .get("workoutScheduleId")
                        .is_some_and(|v| id(v) != Some(selected.schedule_id))
                    || entry.item["title"] != selected.title
                    || entry.sport() != Some(&selected.sport)
                    || restricted(&entry.item)
                    || entry.item["protectedWorkoutSchedule"] != false
                {
                    return Err(invalid());
                }
                found = true;
            } else if entry.workout_id() == Some(selected.workout_id) {
                siblings.push((entry.day, entry.id().ok_or_else(invalid)?));
            }
        }
        if found == removed {
            return Err(invalid());
        }
        Ok(siblings)
    }

    // Compare every occurrence of this workout across the selected month and
    // both adjacent months, including separate sessions on the same day.
    async fn siblings(&self, selected: &Selection, removed: bool) -> Result<Vec<(NaiveDate, u64)>> {
        let month = selected.day.with_day(1).unwrap();
        let entries = self
            .list(
                month - Months::new(1),
                month + Months::new(2) - chrono::Days::new(1),
            )
            .await?;
        Self::check_entries(entries, selected, removed)
    }

    async fn unschedule(
        &self,
        schedule_id: u64,
        confirm: impl FnOnce(&Selection) -> Result<bool>,
        recheck_profile: impl FnOnce() -> Result<()>,
    ) -> Result<Option<Selection>> {
        let uncertain = |reason: &str| {
            GarminError::Other(format!(
                "Schedule {schedule_id} status uncertain ({reason}). Check Garmin Connect before any further action. Do not retry automatically."
            ))
        };
        let owner = self.account().await?;
        let selected = self
            .select(schedule_id, owner)
            .await
            .map_err(|e| uncertain(&format!("{e}, no removal attempted")))?;
        let entries = self.list(selected.day, selected.day).await?;
        Self::check_entries(entries, &selected, false).map_err(|_| {
            uncertain("missing, protected or ambiguous calendar entry, no removal attempted")
        })?;
        if !confirm(&selected)? {
            return Ok(None);
        }
        let siblings = self
            .siblings(&selected, false)
            .await
            .map_err(|_| uncertain("could not recheck calendar, no removal attempted"))?;
        self.check_template(&selected).await?;
        if self.account().await? != owner {
            return Err(GarminError::config(
                "Garmin account changed. No removal attempted.",
            ));
        }
        if self
            .select(schedule_id, owner)
            .await
            .map_err(|_| uncertain("could not recheck selection, no removal attempted"))?
            != selected
        {
            return Err(uncertain("selection changed, no removal attempted"));
        }
        recheck_profile()?;
        let path = format!("/workout-service/schedule/{schedule_id}");
        let response = self
            .request(Method::DELETE, &path)
            .await
            .map_err(|_| uncertain("DELETE failed"))?;
        // docs/garmin-workout-api.openapi.yaml only documents 204.
        if response.status() != StatusCode::NO_CONTENT {
            return Err(uncertain("unexpected DELETE response"));
        }
        let readback = async {
            if self.request(Method::GET, &path).await?.status() != StatusCode::NOT_FOUND
                || self.siblings(&selected, true).await? != siblings
                || self.account().await? != owner
            {
                return Err(uncertain(
                    "schedule, siblings or account changed unexpectedly",
                ));
            }
            self.check_template(&selected).await
        };
        readback
            .await
            .map_err(|_| uncertain("could not verify calendar and saved workout"))?;
        Ok(Some(selected))
    }
}

#[cfg(test)]
mod tests;

pub(crate) fn restricted_template(workout: &Value) -> bool {
    restricted(workout)
}

pub(crate) async fn protection_items(
    base: String,
    authorization: String,
    from: NaiveDate,
    to: NaiveDate,
) -> Result<Vec<Value>> {
    let entries = Calendar::new(base, authorization)?.list(from, to).await?;
    Ok(entries.into_iter().map(|entry| entry.item).collect())
}
