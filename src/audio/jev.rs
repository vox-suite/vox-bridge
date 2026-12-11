use std::time::Duration;

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::time::Instant;

const WAIT: Duration = Duration::from_millis(1400);
const PAUSE: Duration = Duration::from_millis(450);
const LISTEN_INTERVAL: Duration = Duration::from_secs(8);

#[derive(Clone)]
pub struct Jev {
    client: reqwest::Client,
    key: String,
}

impl Jev {
    pub fn from_env() -> Option<Self> {
        let key = std::env::var("JEV_API_KEY")
            .ok()
            .filter(|key| !key.trim().is_empty())?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(500))
            .build()
            .ok()?;
        Some(Self { client, key })
    }

    async fn filler(&self, transcript: &str) -> Result<Option<&'static str>, reqwest::Error> {
        let result = self.client.post("https://api.typesafe.ai/v1/systemone")
            .bearer_auth(&self.key)
            .json(&json!({
                "model": "jev-latest",
                "state": transcript,
                "questions": {"filler": {
                    "type":"choice",
                    "instructions":"Choose a short spoken waiting cue for a conversation-only assistant. Never imply an external lookup or action.",
                    "criteria": {
                        "think":"A substantive question or request that takes thought.",
                        "listen":"A personal or reflective story that calls for a gentle acknowledgment.",
                        "silent":"Small talk, a brief acknowledgment, a greeting, or a request for silence."
                    }
                }}
            }))
            .send().await?.error_for_status()?.json::<Value>().await?;
        Ok(match result["answers"]["filler"]["choice"].as_str() {
            Some("think") => Some("Give me a moment to think."),
            Some("listen") => Some("I hear you."),
            _ => None,
        })
    }
}

/// Cues share the caller's selected TTS voice and never enter conversation history.
#[derive(Default)]
pub struct Cues {
    scheduled: Option<BoxFuture<'static, Option<&'static str>>>,
    last_listening_cue: Option<Instant>,
    acknowledged: bool,
    partial: String,
}

impl Cues {
    pub fn reset(&mut self) {
        self.scheduled = None;
        self.acknowledged = false;
        self.partial.clear();
    }

    pub fn partial(&mut self, text: &str) -> bool {
        if self.partial == text {
            return false;
        }
        self.partial = text.to_owned();
        self.scheduled = None;
        if self.acknowledged
            || self
                .last_listening_cue
                .is_some_and(|last| last.elapsed() < LISTEN_INTERVAL)
        {
            return true;
        }
        let words: Vec<_> = text.split_whitespace().collect();
        let last = words.last().map(|word| {
            word.trim_matches(|c: char| !c.is_alphabetic())
                .to_lowercase()
        });
        if words.len() >= 5
            && matches!(
                last.as_deref(),
                Some("um" | "uh" | "erm" | "hmm" | "acha" | "achha")
            )
        {
            let phrase = if matches!(last.as_deref(), Some("acha" | "achha")) {
                "Acha."
            } else {
                "Mm-hmm."
            };
            let deadline = Instant::now() + PAUSE;
            self.scheduled = Some(Box::pin(async move {
                tokio::time::sleep_until(deadline).await;
                Some(phrase)
            }));
        }
        true
    }

    pub fn final_turn(&mut self, text: &str, jev: Option<&Jev>) {
        let transcript = text.to_owned();
        let jev = jev.cloned();
        let deadline = Instant::now() + WAIT;
        self.scheduled = Some(Box::pin(async move {
            let fallback = (transcript.split_whitespace().count() >= 6).then_some("One moment.");
            let phrase = match jev {
                Some(jev) => jev.filler(&transcript).await.unwrap_or_else(|error| {
                    eprintln!("Jev cue selection unavailable: {error}");
                    fallback
                }),
                None => fallback,
            };
            tokio::time::sleep_until(deadline).await;
            phrase
        }));
    }

    pub async fn next(&mut self) -> Option<&'static str> {
        let phrase = match self.scheduled.as_mut() {
            Some(future) => future.await,
            None => std::future::pending().await,
        };
        self.scheduled = None;
        if matches!(phrase, Some("Mm-hmm." | "Acha.")) {
            self.last_listening_cue = Some(Instant::now());
            self.acknowledged = true;
        }
        phrase
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn acknowledges_a_hesitation_once_and_cancels_unneeded_wait_cues() {
        let mut cues = Cues::default();
        assert!(cues.partial("I was thinking about that um"));
        assert!(!cues.partial("I was thinking about that um"));
        assert_eq!(cues.next().await, Some("Mm-hmm."));
        assert!(cues.partial("I was thinking about what to do um"));
        assert!(cues.scheduled.is_none());
        cues.final_turn("Could you help me think through this?", None);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), cues.next())
                .await
                .is_err()
        );
        cues.reset();
        assert!(cues.scheduled.is_none());
    }

    #[tokio::test]
    async fn slow_turn_has_a_fallback_without_jev() {
        let mut cues = Cues::default();
        cues.final_turn("Could you help me think through this?", None);
        assert_eq!(cues.next().await, Some("One moment."));
        assert!(cues.scheduled.is_none());
    }
}
