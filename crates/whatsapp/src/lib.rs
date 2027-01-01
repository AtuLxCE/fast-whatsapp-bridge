use bridge_core::{Incoming, Outgoing, phone};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
pub struct Inbound {
    pub provider_id: String,
    pub phone: Option<String>,
    pub bsuid: Option<String>,
    pub at: DateTime<Utc>,
    pub message: Incoming,
}

#[derive(Serialize, Deserialize)]
pub struct Status {
    pub provider_id: String,
    pub correlation: Option<Uuid>,
    pub status: String,
}

#[derive(Serialize, Deserialize)]
pub enum Event {
    Message(Inbound),
    Status(Status),
}

pub fn decode(body: &[u8], channel: &str) -> anyhow::Result<Vec<Event>> {
    let tree: Value = serde_json::from_slice(body)?;
    anyhow::ensure!(
        tree["object"] == "whatsapp_business_account" && tree["entry"].is_array(),
        "invalid webhook envelope"
    );
    let mut events = Vec::new();
    for entry in list(&tree["entry"]) {
        for change in list(&entry["changes"]) {
            let value = &change["value"];
            if change["field"] != "messages" || value["metadata"]["phone_number_id"] != channel {
                continue;
            }
            for message in list(&value["messages"]) {
                if let Some(message) = inbound(message) {
                    events.push(Event::Message(message));
                }
            }
            for status in list(&value["statuses"]) {
                if let (Some(id), Some(state)) = (status["id"].as_str(), status["status"].as_str())
                    && matches!(state, "sent" | "delivered" | "read" | "failed")
                {
                    events.push(Event::Status(Status {
                        provider_id: id.into(),
                        correlation: status["biz_opaque_callback_data"]
                            .as_str()
                            .and_then(|s| s.parse().ok()),
                        status: state.into(),
                    }));
                }
            }
        }
    }
    Ok(events)
}

fn list(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}

fn inbound(value: &Value) -> Option<Inbound> {
    if !value["group_id"].is_null() {
        return None;
    }
    let phone = value["from"].as_str().and_then(phone).map(String::from);
    let bsuid = value["from_user_id"]
        .as_str()
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 128
                && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.')
        })
        .map(String::from);
    if phone.is_none() && bsuid.is_none() {
        return None;
    }
    let message = match value["type"].as_str()? {
        "text" => Incoming::Text {
            text: value["text"]["body"].as_str()?.into(),
        },
        "interactive" => {
            let interactive = &value["interactive"];
            let key = interactive["type"].as_str()?;
            if matches!(key, "button_reply" | "list_reply") {
                Incoming::Selection {
                    id: interactive[key]["id"].as_str()?.into(),
                }
            } else {
                Incoming::Unsupported
            }
        }
        _ => Incoming::Unsupported,
    };
    Some(Inbound {
        provider_id: value["id"].as_str()?.into(),
        phone,
        bsuid,
        at: DateTime::from_timestamp(value["timestamp"].as_str()?.parse().ok()?, 0)?,
        message,
    })
}

#[derive(Clone)]
pub enum Provider {
    Simulator,
    Meta {
        client: reqwest::Client,
        url: String,
        token: String,
    },
}

pub enum SendResult {
    Accepted(String),
    Retry,
    Rejected,
    Unknown,
}

impl Provider {
    pub async fn send(
        &self,
        address: &str,
        bsuid: Option<&str>,
        id: Uuid,
        message: &Outgoing,
    ) -> SendResult {
        let Self::Meta { client, url, token } = self else {
            return SendResult::Accepted(format!("sim.{id}"));
        };
        let mut body = payload(address, bsuid, id, message);
        // Send by BSUID when the provider withheld the phone number.
        if bsuid.is_none() {
            body.as_object_mut().unwrap().remove("recipient");
        }
        match client.post(url).bearer_auth(token).json(&body).send().await {
            Ok(response) if response.status().is_success() => {
                match response
                    .json::<Value>()
                    .await
                    .ok()
                    .and_then(|body| body["messages"][0]["id"].as_str().map(String::from))
                {
                    Some(id) => SendResult::Accepted(id),
                    None => SendResult::Unknown,
                }
            }
            Ok(response) if response.status().as_u16() == 429 => SendResult::Retry,
            Ok(response) if response.status().is_client_error() => {
                let body = response.json::<Value>().await.unwrap_or(Value::Null);
                if matches!(
                    body["error"]["code"].as_i64(),
                    Some(4 | 80007 | 130429 | 131056)
                ) {
                    SendResult::Retry
                } else {
                    SendResult::Rejected
                }
            }
            Err(error) if error.is_connect() => SendResult::Retry,
            _ => SendResult::Unknown,
        }
    }
}

pub fn payload(address: &str, bsuid: Option<&str>, id: Uuid, message: &Outgoing) -> Value {
    let mut value = json!({
        "messaging_product": "whatsapp", "recipient_type": "individual", "biz_opaque_callback_data": id,
    });
    if let Some(bsuid) = bsuid {
        value["recipient"] = json!(bsuid);
    } else {
        value["to"] = json!(address);
    }
    match message {
        Outgoing::Text { text } => {
            value["type"] = json!("text");
            value["text"] = json!({"body": text});
        }
        Outgoing::Buttons { text, buttons } => {
            let buttons: Vec<_> = buttons
                .iter()
                .map(|choice| json!({"type":"reply", "reply":choice}))
                .collect();
            value["type"] = json!("interactive");
            value["interactive"] =
                json!({"type":"button", "body":{"text":text}, "action":{"buttons":buttons}});
        }
        Outgoing::List { text, button, rows } => {
            value["type"] = json!("interactive");
            value["interactive"] = json!({"type":"list", "body":{"text":text}, "action":{
                "button":button, "sections":[{"rows":rows}]
            }});
        }
    }
    value
}
