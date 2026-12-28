use super::*;
use crate::client::{GarminClient, OAuth2Token};
use fitparser::profile::MesgNum;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::path::Path;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub(super) struct Inventory {
    pub version: u8,
    pub captured_utc: chrono::DateTime<chrono::Utc>,
    pub device: String,
    pub storage: String,
    pub items: Vec<Item>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub(super) struct Item {
    pub path: String,
    pub key: String,
    pub sha256: String,
    pub size: usize,
    pub workout: Option<Workout>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub(super) struct Workout {
    pub(super) name: String,
    sport: String,
    steps: usize,
    instructions_sha256: String,
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) fn decode(data: &[u8]) -> Option<Workout> {
    // Invalid FIT or unsupported content stays in the archive as opaque bytes.
    // Check framing first. fitparser assumes a complete FIT header in some
    // error paths. Refuse chained files and bytes outside the declared frame.
    let header = data.get(..12)?;
    let len = u32::from_le_bytes(header[4..8].try_into().ok()?) as usize;
    if !matches!(header[0], 12 | 14)
        || &header[8..] != b".FIT"
        || len.checked_add(usize::from(header[0]) + 2)? != data.len()
    {
        return None;
    }
    let records = std::panic::catch_unwind(|| fitparser::from_bytes(data))
        .ok()?
        .ok()?;
    let fields = |kind| records.iter().filter(move |r| r.kind() == kind);
    let value = |kind, name: &str| {
        fields(kind)
            .next()?
            .fields()
            .iter()
            .find(|f| f.name() == name)
            .map(|f| f.value().to_string())
    };
    if fields(MesgNum::FileId).count() != 1
        || value(MesgNum::FileId, "type")? != "workout"
        || fields(MesgNum::Workout).count() != 1
    {
        return None;
    }
    let steps = fields(MesgNum::WorkoutStep).count();
    if steps == 0
        || value(MesgNum::Workout, "num_valid_steps")?
            .parse::<usize>()
            .ok()?
            != steps
    {
        return None;
    }
    // Preserve step order, repeat references, field types, units and targets.
    // Ignore file-level timestamps. A similar instruction set is never proof of identity.
    let mut digest = Sha256::new();
    for record in records.iter().filter(|r| {
        matches!(
            r.kind(),
            MesgNum::Workout | MesgNum::WorkoutStep | MesgNum::WorkoutSession
        )
    }) {
        let mut fields = record.fields().to_vec();
        fields.sort_by_key(|f| f.number());
        digest.update(serde_json::to_vec(&(record.kind(), fields)).ok()?);
    }
    Some(Workout {
        name: value(MesgNum::Workout, "wkt_name").unwrap_or_default(),
        sport: value(MesgNum::Workout, "sport")?,
        steps,
        instructions_sha256: format!("{:x}", digest.finalize()),
    })
}

impl Inventory {
    pub fn new(snapshot: &Snapshot) -> Result<Self> {
        let mut seen = HashSet::new();
        let mut items = Vec::new();
        for (path, bytes) in &snapshot.files {
            if !path.starts_with("GARMIN/Workouts/")
                || !path.to_ascii_lowercase().ends_with(".fit")
                || path.split('/').any(|p| matches!(p, "" | "." | ".."))
                || path.contains('\\')
                || path.chars().any(char::is_control)
                || !seen.insert(path.to_lowercase())
            {
                return Err(GarminError::invalid_response(
                    "Invalid or duplicate workout file path",
                ));
            }
            let sha256 = sha(bytes);
            let key = sha(&serde_json::to_vec(&(
                &snapshot.device,
                &snapshot.storage,
                path,
                &sha256,
            ))?);
            items.push(Item {
                path: path.clone(),
                key,
                sha256,
                size: bytes.len(),
                workout: decode(bytes),
            });
        }
        Ok(Self {
            version: 1,
            captured_utc: chrono::Utc::now(),
            device: snapshot.device.clone(),
            storage: snapshot.storage.clone(),
            items,
        })
    }

    pub fn print(&self, json: bool, source: &str, directory: Option<&Path>) -> Result<()> {
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &json!({"source":source,"directory":directory,"inventory":self,"protection":"unknown","removable":false})
                )?
            );
        } else {
            println!(
                "{source} · {} · {} files · protection unknown · read-only",
                self.captured_utc,
                self.items.len()
            );
            if let Some(dir) = directory {
                println!("Verified backup: {}", dir.display());
            }
            for item in &self.items {
                match &item.workout {
                    Some(w) => println!(
                        "{}  {:?}  {:?}  {} steps  {}",
                        item.key, w.name, w.sport, w.steps, item.path
                    ),
                    None => println!("{}  Unreadable or unsupported FIT  {}", item.key, item.path),
                }
            }
        }
        Ok(())
    }

    pub async fn compare(
        &self,
        client: &GarminClient,
        token: &OAuth2Token,
        ids: &[u64],
        json: bool,
    ) -> Result<()> {
        let mut saved = BTreeMap::new();
        for &id in ids {
            if saved.contains_key(&id) {
                continue;
            }
            let bytes = client
                .download(token, &format!("/workout-service/workout/FIT/{id}"))
                .await?;
            let workout = decode(&bytes).ok_or_else(|| {
                GarminError::invalid_response(format!(
                    "Cannot decode Connect workout {id}. Comparison incomplete."
                ))
            })?;
            saved.insert(id, (sha(&bytes), workout));
        }
        let rows = self.matches(&saved);
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &json!({"source":"USB vs selected Connect IDs","captured_utc":self.captured_utc,"results":rows,"removable":false})
                )?
            );
        } else {
            println!(
                "USB vs selected Connect IDs · {} · read-only",
                self.captured_utc
            );
            for row in rows {
                println!(
                    "{}  {}  {}",
                    row["status"].as_str().unwrap_or_default(),
                    row["file"].as_str().unwrap_or("—"),
                    row["connect_ids"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
        }
        Ok(())
    }

    fn matches(&self, saved: &BTreeMap<u64, (String, Workout)>) -> Vec<serde_json::Value> {
        let mut rows = Vec::new();
        let mut seen = HashSet::new();
        for item in &self.items {
            let candidates: Vec<_> = saved
                .iter()
                .filter_map(|(&id, (_, w))| (Some(w) == item.workout.as_ref()).then_some(id))
                .collect();
            seen.extend(candidates.iter().copied());
            let status = match candidates.as_slice() {
                _ if item.workout.is_none() => "unreadable",
                [] => "no match in selection",
                [id] if saved[id].0 == item.sha256
                    && self
                        .items
                        .iter()
                        .filter(|i| i.workout == item.workout)
                        .count()
                        == 1 =>
                {
                    "identical FIT"
                }
                _ => "ambiguous",
            };
            rows.push(
                json!({"file":item.path,"key":item.key,"connect_ids":candidates,"status":status}),
            );
        }
        for &id in saved.keys().filter(|id| !seen.contains(*id)) {
            rows.push(json!({"file":null,"connect_ids":[id],"status":"no verified match in scan"}));
        }
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn workout() -> Workout {
        Workout {
            name: "Easy".into(),
            sport: "running".into(),
            steps: 2,
            instructions_sha256: "step-digest".into(),
        }
    }

    #[test]
    fn comparisons_never_map_by_title_or_choose_between_duplicates() {
        let mut inventory = Inventory::new(&Snapshot {
            device: "abc".into(),
            storage: "test".into(),
            files: vec![
                ("GARMIN/Workouts/A.fit".into(), vec![1]),
                ("GARMIN/Workouts/B.fit".into(), vec![2]),
            ],
        })
        .unwrap();
        inventory.items[0].workout = Some(workout());
        let hash = inventory.items[0].sha256.clone();
        let mut saved = BTreeMap::from([(1, (hash.clone(), workout()))]);
        let rows = inventory.matches(&saved);
        assert_eq!(rows[0]["status"], "identical FIT");
        assert_eq!(rows[1]["status"], "unreadable");
        saved.insert(2, (hash, workout()));
        assert_eq!(inventory.matches(&saved)[0]["status"], "ambiguous");
        saved.remove(&2);
        inventory.items[1].workout = Some(workout());
        assert_eq!(inventory.matches(&saved)[0]["status"], "ambiguous");
        saved.get_mut(&1).unwrap().1.instructions_sha256 = "changed target".into();
        let rows = inventory.matches(&saved);
        assert_eq!(rows[0]["status"], "no match in selection");
        assert_eq!(rows[2]["status"], "no verified match in scan");
    }
}
