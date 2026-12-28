use std::collections::{HashMap, HashSet};

use reqwest::Method;
use serde_json::{json, Value};

use super::{devices, id, Message, Target, MESSAGES, UNKNOWN};
use crate::{GarminError, Result};

struct Workout {
    name: String,
    url: String,
}

fn step_count(steps: &Value) -> Result<u64> {
    let bad_steps = || GarminError::invalid_response("Invalid workout steps");
    let steps = steps
        .as_array()
        .filter(|s| !s.is_empty())
        .ok_or_else(bad_steps)?;
    let mut count = 0u64;
    for step in steps {
        if step["type"] == "RepeatGroupDTO" {
            let repetitions = match &step["numberOfIterations"] {
                Value::Null => 1,
                n => id(n).ok_or_else(bad_steps)?,
            };
            count = count
                .saturating_add(step_count(&step["workoutSteps"])?.saturating_mul(repetitions));
        } else if step["type"] != "ExecutableStepDTO"
            || !step["workoutSteps"].is_null()
            || step["stepType"]["stepTypeKey"]
                .as_str()
                .is_none_or(str::is_empty)
        {
            return Err(bad_steps());
        } else if step["stepType"]["stepTypeKey"] != "rest" {
            count = count.saturating_add(1);
        }
    }
    Ok(count)
}

struct Outcome {
    status: &'static str,
    message_id: Option<u64>,
    detail: Option<String>,
}

impl Outcome {
    fn new(status: &'static str, message_id: Option<u64>) -> Self {
        Self {
            status,
            message_id,
            detail: None,
        }
    }

    fn failure(status: &'static str, detail: impl Into<String>) -> Self {
        Self {
            status,
            message_id: None,
            detail: Some(detail.into()),
        }
    }

    fn failed(&self) -> bool {
        matches!(self.status, "unknown" | "failed" | "skipped")
    }
}

impl Target {
    async fn workout(&self, workout_id: u64) -> Result<Workout> {
        let path = format!("/workout-service/workout/{workout_id}");
        let data: Value = self.client.get_json(&self.token, &path).await?;
        if id(&data["workoutId"]) != Some(workout_id) || id(&data["ownerId"]) != Some(self.account)
        {
            return Err(GarminError::invalid_response(
                "Saved workout ID or account owner does not match",
            ));
        }
        let name = data["workoutName"]
            .as_str()
            .filter(|n| !n.trim().is_empty())
            .ok_or_else(|| GarminError::invalid_response("Missing workout name"))?;
        let sport = data["sportType"]["sportTypeKey"]
            .as_str()
            .unwrap_or_default();
        let segments = data["workoutSegments"]
            .as_array()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GarminError::invalid_response("Missing workout segments"))?;
        if !devices::supports(&self.registration, sport) {
            return Err(GarminError::invalid_param(format!(
                "Device lacks verified support for sport '{sport}'"
            )));
        }
        let mut count = 0u64;
        for segment in segments {
            let key = segment["sportType"]["sportTypeKey"].as_str();
            if (sport == "multi_sport" && key.is_none())
                || key.is_some_and(|s| !devices::supports(&self.registration, s))
            {
                return Err(GarminError::invalid_param("Unsupported segment sport"));
            }
            count = count.saturating_add(step_count(&segment["workoutSteps"])?);
        }
        if sport != "yoga" && count > 50 && self.registration["enhancedWorkoutStepCapable"] != true
        {
            return Err(GarminError::invalid_param(
                "Device lacks support for more than 50 workout steps",
            ));
        }

        let mut url = format!("workout-service/workout/FIT/{workout_id}");
        if sport == "swimming" && self.registration["swimWorkout2Capable"] != true {
            url.push_str(&format!("?deviceId={}", self.device));
        }
        Ok(Workout {
            name: name.into(),
            url,
        })
    }

    async fn post_once(
        &self,
        workout_id: u64,
        workout: &Workout,
        used: &mut HashSet<u64>,
        outcomes: &mut HashMap<u64, Outcome>,
    ) -> Outcome {
        let payload = json!([{
            "deviceId": self.device, "messageUrl": workout.url, "messageType": "workouts",
            "messageName": workout.name, "groupName": null, "priority": 1,
            "fileType": "FIT", "metaDataId": workout_id
        }]);
        match self.write(Method::POST, MESSAGES, Some(&payload)).await {
            Err(GarminError::Http(_)) => (),
            Err(error) => return Outcome::failure("failed", error.to_string()),
            Ok(response) => match response.status().as_u16() {
                401 => {
                    return Outcome::failure("failed", GarminError::NotAuthenticated.to_string())
                }
                429 => return Outcome::failure("failed", GarminError::RateLimited.to_string()),
                status @ (400..=499) if !matches!(status, 408 | 409) => {
                    return Outcome::failure(
                        "failed",
                        format!("Connect rejected request (HTTP {status})"),
                    )
                }
                200 | 201 => {
                    if let Ok([row]) = response.json::<[Value; 1]>().await {
                        if let Ok(message) = Message::parse(row, self.device, self.account) {
                            if message.workout_id == workout_id
                                && !used.contains(&message.message_id)
                            {
                                return Outcome::new("queued", Some(message.message_id));
                            }
                        }
                    }
                }
                _ => (),
            },
        }

        // A timeout, [] or empty response is ambiguous. Read once and never
        // replay a write, even if a sync has already drained the queue.
        if let Ok(queue) = self.queue().await {
            for m in queue.iter().filter(|m| m.workout_id != workout_id) {
                used.insert(m.message_id);
                outcomes
                    .entry(m.workout_id)
                    .or_insert_with(|| Outcome::new("already_queued", Some(m.message_id)));
            }
            let mut matching = queue.iter().filter(|m| m.workout_id == workout_id);
            if let (Some(message), None) = (matching.next(), matching.next()) {
                if !used.contains(&message.message_id) {
                    return Outcome::new("pending", Some(message.message_id));
                }
            }
        }
        Outcome::failure(
            "unknown",
            "Check pending messages and the watch before retrying",
        )
    }

    async fn batch(&self, ids: &[u64], dry_run: bool) -> Result<HashMap<u64, Outcome>> {
        if !dry_run {
            self.check_writes()?;
        }
        let mut workouts = HashMap::new();
        let mut outcomes = HashMap::new();
        for &workout_id in ids {
            if workouts.contains_key(&workout_id) || outcomes.contains_key(&workout_id) {
                continue;
            }
            match self.workout(workout_id).await {
                Ok(workout) => {
                    workouts.insert(workout_id, workout);
                }
                Err(error) => {
                    let stop = matches!(
                        error,
                        GarminError::NotAuthenticated | GarminError::RateLimited
                    );
                    outcomes.insert(workout_id, Outcome::failure("failed", error.to_string()));
                    if stop {
                        break;
                    }
                }
            }
        }
        if !outcomes.is_empty() {
            return Ok(outcomes);
        }
        let queue = self.queue().await?;
        let mut used: HashSet<_> = queue.iter().map(|m| m.message_id).collect();
        for message in queue {
            outcomes
                .entry(message.workout_id)
                .or_insert_with(|| Outcome::new("already_queued", Some(message.message_id)));
        }
        for &workout_id in ids {
            if outcomes.contains_key(&workout_id) {
                continue;
            }
            let workout = &workouts[&workout_id];
            let outcome = if dry_run {
                Outcome {
                    detail: Some(workout.name.clone()),
                    ..Outcome::new("would_send", None)
                }
            } else {
                self.post_once(workout_id, workout, &mut used, &mut outcomes)
                    .await
            };
            if let Some(message_id) = outcome.message_id {
                used.insert(message_id);
            }
            let stop = outcome.failed();
            outcomes.insert(workout_id, outcome);
            if stop {
                break;
            }
        }
        Ok(outcomes)
    }

    pub(super) async fn send(&self, ids: &[u64], dry_run: bool, as_json: bool) -> Result<()> {
        let results = self.batch(ids, dry_run).await?;
        let skipped = Outcome::failure("skipped", "Batch stopped before sending this workout");
        let mut failed = false;
        let mut rows = Vec::new();
        for &workout_id in ids {
            let outcome = results.get(&workout_id).unwrap_or(&skipped);
            failed |= outcome.failed();
            if as_json {
                rows.push(json!({"workoutId":workout_id, "status":outcome.status,"messageId":outcome.message_id, "detail":outcome.detail}));
            } else {
                let message = outcome
                    .message_id
                    .map(|n| format!("  Message {n}"))
                    .unwrap_or_default();
                let detail = outcome.detail.as_deref().unwrap_or_default().escape_debug();
                println!(
                    "Device {}  Workout {workout_id}  {}{message}  {detail}",
                    self.device, outcome.status
                );
            }
        }
        if as_json {
            println!(
                "{}",
                json!({"deviceId":self.device, "dryRun":dry_run, "delivery":"unknown", "results":rows})
            );
        } else {
            println!("{UNKNOWN}");
        }
        if failed {
            return Err(GarminError::Other(
                "Some workouts failed, were skipped or have unknown status".into(),
            ));
        }
        Ok(())
    }
}
