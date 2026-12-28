use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{id, Target, MESSAGES};
use crate::{GarminError, Result};

// Connect returns the account queue, including other devices and system
// messages. No verified cursor protocol exists. A page is not a snapshot.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Envelope {
    messages: Vec<Value>,
    num_of_messages: usize,
    #[serde(rename = "serviceHost")]
    _service_host: Option<String>,
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Message {
    device_id: u64,
    pub message_id: u64,
    pub workout_id: u64,
    pub name: String,
    #[serde(skip)]
    identity: Value,
}

fn incomplete() -> GarminError {
    GarminError::invalid_response(
        "Incomplete, paginated or unsupported device queue. Delivery is unknown.",
    )
}

fn ambiguous() -> GarminError {
    GarminError::invalid_response(
        "Ambiguous, grouped or unsupported workout message. Delivery is unknown.",
    )
}

impl Target {
    pub(super) async fn queue(&self) -> Result<Vec<Message>> {
        let response = self.client.get(&self.token, MESSAGES).await?;
        if response.status() != 200 {
            return Err(incomplete());
        }
        let total = super::super::snapshot_total(&response).map_err(|_| incomplete())?;
        let envelope = response
            .json::<Envelope>()
            .await
            .map_err(|_| incomplete())?;
        if envelope.num_of_messages != envelope.messages.len()
            || total.is_some_and(|n| n != envelope.messages.len())
        {
            return Err(incomplete());
        }
        let mut ids = HashSet::new();
        let mut queue = Vec::new();
        for row in envelope.messages {
            let message_id = id(&row["messageId"]).ok_or_else(incomplete)?;
            if !ids.insert(message_id) {
                return Err(ambiguous());
            }
            match row["messageType"].as_str() {
                Some("workouts") => (),
                Some(kind)
                    if !kind.trim().is_empty()
                        && !kind.to_ascii_lowercase().contains("workout") =>
                {
                    continue
                }
                _ => return Err(incomplete()),
            }
            if id(&row["deviceId"]).ok_or_else(incomplete)? != self.device {
                continue;
            }
            queue.push(Message::parse(row, self.device, self.account)?);
        }
        queue.sort_by_key(|m| m.message_id);
        Ok(queue)
    }
}

impl Message {
    // POST replies have flat fields. GET may nest the FIT reference in
    // metaData. Never infer a saved workout from its display name.
    pub(super) fn parse(row: Value, device: u64, account: u64) -> Result<Self> {
        let message_id = id(&row["messageId"]).ok_or_else(ambiguous)?;
        if id(&row["deviceId"]) != Some(device)
            || row["messageType"] != "workouts"
            || row["messageStatus"] != "new"
            || !(row["metaData"].is_null() || row["metaData"].is_object())
        {
            return Err(ambiguous());
        }

        let mut workout = None;
        for data in [&row, &row["metaData"]] {
            if !data["groupName"].is_null()
                || (!data["ownerId"].is_null() && id(&data["ownerId"]) != Some(account))
                || (!data["userProfilePK"].is_null() && id(&data["userProfilePK"]) != Some(account))
                || (!data["messageId"].is_null() && id(&data["messageId"]) != Some(message_id))
                || (!data["messageType"].is_null() && data["messageType"] != "workouts")
                || (!data["messageStatus"].is_null() && data["messageStatus"] != "new")
                || !data["workoutIds"].is_null()
                || !data["workouts"].is_null()
                || (!data["fileType"].is_null() && data["fileType"] != "FIT")
                || (!data["deviceId"].is_null() && id(&data["deviceId"]) != Some(device))
            {
                return Err(ambiguous());
            }
            for field in ["metaDataId", "workoutId"] {
                if !data[field].is_null() {
                    let n = id(&data[field]).ok_or_else(ambiguous)?;
                    if workout.replace(n).is_some_and(|other| other != n) {
                        return Err(ambiguous());
                    }
                }
            }
            if !data["messageUrl"].is_null() {
                let reference = data["messageUrl"]
                    .as_str()
                    .and_then(|url| url.strip_prefix("workout-service/workout/FIT/"))
                    .ok_or_else(ambiguous)?;
                let digits = reference
                    .strip_suffix(&format!("?deviceId={device}"))
                    .unwrap_or(reference);
                let n = digits.parse::<u64>().map_err(|_| ambiguous())?;
                if n == 0
                    || digits != n.to_string()
                    || workout.replace(n).is_some_and(|other| other != n)
                {
                    return Err(ambiguous());
                }
            }
        }
        let workout_id = workout.ok_or_else(ambiguous)?;
        let name = row["messageName"]
            .as_str()
            .or_else(|| row["metaData"]["messageName"].as_str())
            .unwrap_or_default()
            .into();
        Ok(Self {
            message_id,
            workout_id,
            device_id: device,
            name,
            identity: row,
        })
    }
}
