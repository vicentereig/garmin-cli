//! Workout transfers in the authenticated Connect queue. A queue entry
//! confirms a request only. Nothing here inspects storage on the watch.

mod queue;
mod send;
#[cfg(test)]
mod tests;

use std::io::{self, IsTerminal, Write};
use std::time::Duration;

use clap::Subcommand;
use reqwest::{Client, Method, Response};
use serde_json::{json, Value};

use super::devices::{self, id, REGISTRATIONS};
use crate::client::{current_domain, GarminClient, OAuth2Token, GLOBAL_DOMAIN};
use crate::config::CredentialStore;
use crate::{GarminError, Result};
use queue::Message;

const MESSAGES: &str = "/device-service/devicemessage/messages";
const PROFILE: &str = "/userprofile-service/socialProfile";
const UNKNOWN: &str = "Delivery to the watch is unknown.";

#[derive(Debug, Subcommand)]
pub enum DeliveryCommands {
    /// List pending workout requests. An empty queue cannot confirm delivery.
    Pending {
        /// Registration ID from 'devices list'
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        device: u64,
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Queue for the next sync without prompting. Use --dry-run to preview
    Send {
        /// Saved workout IDs from workouts list
        #[arg(required = true, num_args = 1.., value_name = "WORKOUT_ID", value_parser = clap::value_parser!(u64).range(1..))]
        ids: Vec<u64>,
        /// Registration ID from 'devices list'
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        device: u64,
        /// Check the device, saved workouts and queue without sending
        #[arg(long)]
        dry_run: bool,
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Cancel one pending request. This cannot remove workouts from a watch.
    Cancel {
        /// Message ID from 'workouts pending'
        #[arg(value_parser = clap::value_parser!(u64).range(1..))]
        message_id: u64,
        /// Registration ID from 'devices list'
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        device: u64,
        /// Skip the confirmation prompt
        #[arg(long)]
        yes: bool,
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
}

pub async fn run(command: DeliveryCommands, profile: Option<String>) -> Result<()> {
    if matches!(command, DeliveryCommands::Cancel { yes: false, .. })
        && !(io::stdin().is_terminal() && io::stderr().is_terminal())
    {
        return Err(GarminError::invalid_param(
            "Cancellation needs an interactive prompt or --yes",
        ));
    }
    let store = CredentialStore::new(profile)?;
    let (domain, oauth1, token) = devices::session(&store).await?;
    let base = format!("https://connectapi.{domain}");
    let device = match &command {
        DeliveryCommands::Pending { device, .. }
        | DeliveryCommands::Send { device, .. }
        | DeliveryCommands::Cancel { device, .. } => *device,
    };
    let target = Target::load(domain, base, token, device, move |target| {
        let (latest, access) = store.load_tokens()?.ok_or(GarminError::NotAuthenticated)?;
        if latest != oauth1
            || access != target.token
            || access.is_expired()
            || current_domain() != target.domain
        {
            return Err(GarminError::config(
                "Account credentials or region changed. No request sent.",
            ));
        }
        Ok(())
    })
    .await?;
    match command {
        DeliveryCommands::Pending { json, .. } => target.pending(json).await,
        DeliveryCommands::Send {
            ids, dry_run, json, ..
        } => {
            // The USB qualification backend only operates on this model.
            let _transfer = if !dry_run && target.registration["partNumber"] == "006-B4024-00" {
                crate::watch::guard_send(device)?
            } else {
                None
            };
            target.send(&ids, dry_run, json).await
        }
        DeliveryCommands::Cancel {
            message_id,
            yes,
            json,
            ..
        } => {
            target
                .cancel(message_id, |message| {
                    if yes {
                        Ok(true)
                    } else {
                        confirm(&target, message)
                    }
                })
                .await?;
            if json {
                println!(
                    "{}",
                    json!({"deviceId":device,"messageId":message_id,"status":"cancelled","delivery":"unknown"})
                );
            } else {
                println!("Cancelled Connect message {message_id} for device {device}. {UNKNOWN}");
            }
            Ok(())
        }
    }
}

fn confirm(target: &Target, message: &Message) -> Result<bool> {
    eprint!("Cancel pending message {} (workout {}, device {}, profile {} on {})? This cannot remove an installed workout. [y/N] ",
        message.message_id, message.workout_id, target.device, target.account, target.domain);
    io::stderr().flush()?;
    let mut answer = String::new();
    io::stdin().read_line(&mut answer)?;
    Ok(matches!(
        answer.trim().to_ascii_lowercase().as_str(),
        "y" | "yes"
    ))
}

type SessionCheck = dyn Fn(&Target) -> Result<()> + Send + Sync;

// Never share an ID cache between invocations. Pin all reads and writes,
// including reconciliation, to this token and origin.
struct Target {
    client: GarminClient,
    writer: Client,
    base: String,
    domain: String,
    token: OAuth2Token,
    account: u64,
    device: u64,
    registration: Value,
    verify_session: Box<SessionCheck>,
}

impl Target {
    async fn load(
        domain: String,
        base: String,
        token: OAuth2Token,
        device: u64,
        verify_session: impl Fn(&Target) -> Result<()> + Send + Sync + 'static,
    ) -> Result<Self> {
        // The general delete helper discards the acknowledgement. Also forbid
        // redirects and transport retries for non-idempotent queue writes.
        let writer = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30))
            .user_agent("GCM-iOS-5.7.2.1")
            .build()?;
        let client = GarminClient::with_transport(base.clone(), writer.clone());
        let account = account_id(&client, &token).await?;
        let registration = registration(&client, &token, device).await?;
        Ok(Self {
            client,
            writer,
            domain,
            base,
            token,
            account,
            device,
            registration,
            verify_session: Box::new(verify_session),
        })
    }

    fn check_writes(&self) -> Result<()> {
        if self.domain != GLOBAL_DOMAIN {
            return Err(GarminError::config(format!(
                "Workout queue writes are unverified on {}",
                self.domain
            )));
        }
        Ok(())
    }

    async fn write(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Response> {
        self.check_writes()?;
        (self.verify_session)(self)?;
        let mut request = self
            .writer
            .request(method, format!("{}{path}", self.base))
            .header(
                reqwest::header::AUTHORIZATION,
                self.token.authorization_header(),
            );
        if let Some(payload) = body {
            request = request.json(payload);
        }
        Ok(request.send().await?)
    }

    async fn pending(&self, as_json: bool) -> Result<()> {
        let queue = self.queue().await?;
        if as_json {
            println!(
                "{}",
                json!({"deviceId":self.device, "complete":true, "delivery":"unknown", "messages":queue})
            );
        } else {
            println!(
                "Device {} • {} pending workout request(s)",
                self.device,
                queue.len()
            );
            for message in queue {
                println!(
                    "Message {}  Workout {}  {}",
                    message.message_id,
                    message.workout_id,
                    message.name.escape_debug()
                );
            }
            println!("{UNKNOWN}");
        }
        Ok(())
    }

    async fn cancel(
        &self,
        message_id: u64,
        approve: impl FnOnce(&Message) -> Result<bool>,
    ) -> Result<()> {
        self.check_writes()?;
        let missing = || {
            GarminError::Other(format!(
                "Message {message_id} is not a confirmed pending workout for device {}. {UNKNOWN}",
                self.device
            ))
        };
        let original = self
            .queue()
            .await?
            .into_iter()
            .find(|m| m.message_id == message_id)
            .ok_or_else(missing)?;
        if !approve(&original)? {
            return Err(GarminError::Other(
                "Cancelled by user. No request sent.".into(),
            ));
        }
        if account_id(&self.client, &self.token).await? != self.account {
            return Err(GarminError::auth("Account changed during confirmation"));
        }
        registration(&self.client, &self.token, self.device).await?;
        if !self.queue().await?.contains(&original) {
            return Err(missing());
        }
        let path = format!("/device-service/devicemessage/message/{message_id}");
        let uncertain = || {
            GarminError::Other(format!("Cancellation of message {message_id} is unknown. A sync may have occurred. {UNKNOWN}"))
        };
        let response =
            self.write(Method::DELETE, &path, None)
                .await
                .map_err(|error| match error {
                    GarminError::Http(_) => uncertain(),
                    other => other,
                })?;
        match response.status().as_u16() {
            401 => return Err(GarminError::NotAuthenticated),
            429 => return Err(GarminError::RateLimited),
            200 if response.json::<bool>().await.ok() == Some(true) => (),
            _ => return Err(uncertain()),
        }
        if self
            .queue()
            .await
            .map_err(|_| uncertain())?
            .iter()
            .any(|m| m.message_id == message_id)
        {
            return Err(uncertain());
        }
        Ok(())
    }
}

async fn account_id(client: &GarminClient, token: &OAuth2Token) -> Result<u64> {
    let profile: Value = client.get_json(token, PROFILE).await?;
    super::workout_owner(&profile)
}

async fn registration(client: &GarminClient, token: &OAuth2Token, device: u64) -> Result<Value> {
    let registrations: Vec<Value> = client.get_json(token, REGISTRATIONS).await?;
    let mut matches = registrations
        .into_iter()
        .filter(|d| id(&d["deviceId"]) == Some(device));
    let selected = matches.next().ok_or_else(|| {
        GarminError::invalid_param(format!(
            "Device {device} is not registered. Use the ID from 'devices list'."
        ))
    })?;
    if matches.next().is_some() {
        return Err(GarminError::invalid_response("Duplicate registration ID"));
    }
    if !devices::supports_fit(&selected) {
        return Err(GarminError::invalid_param(format!(
            "Device {device} lacks confirmed FIT workout support"
        )));
    }
    Ok(selected)
}

mod protection;
pub(crate) use protection::{protect, Protection};

pub(crate) async fn watch_account(profile: Option<String>, device: u64) -> Result<(u64, String)> {
    let store = CredentialStore::new(profile)?;
    let (domain, _, token) = devices::session(&store).await?;
    let base = format!("https://connectapi.{domain}");
    let target = Target::load(domain.clone(), base, token, device, |_| Ok(())).await?;
    Ok((target.account, domain))
}
