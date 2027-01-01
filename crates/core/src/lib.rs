use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use rand::{RngCore, rngs::OsRng};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Incoming {
    Text { text: String },
    Selection { id: String },
    Unsupported,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Choice {
    pub id: String,
    pub title: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Outgoing {
    Text {
        text: String,
    },
    Buttons {
        text: String,
        buttons: Vec<Choice>,
    },
    List {
        text: String,
        button: String,
        rows: Vec<Choice>,
    },
}

impl Outgoing {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text { text: text.into() }
    }

    pub fn choices_mut(&mut self) -> Option<&mut [Choice]> {
        match self {
            Self::Buttons { buttons, .. } => Some(buttons),
            Self::List { rows, .. } => Some(rows),
            Self::Text { .. } => None,
        }
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        let (body, choices, max_choices, max_title) = match self {
            Self::Text { text } => {
                return if fits(text, 4096) {
                    Ok(())
                } else {
                    Err("invalid text")
                };
            }
            Self::Buttons { text, buttons } => (text, buttons, 3, 20),
            Self::List { text, button, rows } if fits(button, 20) => (text, rows, 10, 24),
            Self::List { .. } => return Err("invalid list button label"),
        };
        if !fits(body, 1024) || choices.is_empty() || choices.len() > max_choices {
            return Err("invalid interactive message");
        }
        let mut ids = HashSet::new();
        let mut titles = HashSet::new();
        if choices.iter().any(|c| {
            !fits(&c.id, 128)
                || !fits(&c.title, max_title)
                || !ids.insert(c.id.as_str())
                || !titles.insert(c.title.trim())
        }) {
            return Err("invalid or repeated selection");
        }
        Ok(())
    }
}

pub fn fits(text: &str, max: usize) -> bool {
    !text.trim().is_empty() && !text.contains('\0') && text.chars().count() <= max
}

pub fn phone(s: &str) -> Option<&str> {
    let digits = s.strip_prefix('+').unwrap_or(s);
    ((7..=15).contains(&digits.len())
        && !digits.starts_with('0')
        && digits.bytes().all(|b| b.is_ascii_digit()))
    .then_some(digits)
}

pub fn token() -> String {
    let mut bytes = [0; 32];
    OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

pub fn digest(secret: &str) -> Vec<u8> {
    Sha256::digest(secret.as_bytes()).to_vec()
}

pub fn sign(secret: &str, chunks: &[&[u8]]) -> String {
    let mut mac = mac(secret, chunks);
    hex::encode(mac.finalize_reset().into_bytes())
}

pub fn verify(secret: &str, chunks: &[&[u8]], supplied: &str) -> bool {
    if supplied.len() != 64 {
        return false;
    }
    hex::decode(supplied)
        .is_ok_and(|signature| mac(secret, chunks).verify_slice(&signature).is_ok())
}

fn mac(secret: &str, chunks: &[&[u8]]) -> Hmac<Sha256> {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key size");
    for chunk in chunks {
        mac.update(chunk);
    }
    mac
}

#[derive(Serialize)]
pub struct MessageEvent {
    pub version: &'static str,
    pub event: &'static str,
    pub event_id: Uuid,
    pub tenant_id: Uuid,
    pub user_id: String,
    pub conversation_id: Uuid,
    pub received_at: DateTime<Utc>,
    pub message: Incoming,
}
