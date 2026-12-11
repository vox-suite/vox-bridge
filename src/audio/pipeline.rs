//! Call-local conversation state. Transports supply final text and acknowledge played replies.
use std::{collections::VecDeque, future::pending, time::Duration};

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub struct AgentIdentity {
    pub name: String,
    pub persona: String,
    pub voice: String,
}

impl Default for AgentIdentity {
    fn default() -> Self {
        Self {
            name: "Vox".into(),
            persona: "calm_colleague".into(),
            voice: "aai-kyla".into(),
        }
    }
}

#[derive(Clone)]
pub struct CoreVoice {
    client: reqwest::Client,
    endpoint: String,
    token: String,
}

#[derive(Serialize)]
struct Exchange {
    user: String,
    assistant: String,
}

#[derive(Deserialize)]
struct Reply {
    reply: String,
}

#[derive(Deserialize)]
pub struct DesktopSession {
    pub session_id: uuid::Uuid,
    pub identity: AgentIdentity,
}

impl CoreVoice {
    pub async fn redeem_desktop(
        &self,
        ticket: uuid::Uuid,
    ) -> Result<DesktopSession, Box<dyn std::error::Error + Send + Sync>> {
        let endpoint = reqwest::Url::parse(&self.endpoint)?.join("desktop")?;
        Ok(self
            .client
            .post(endpoint)
            .bearer_auth(&self.token)
            .json(&serde_json::json!({"ticket": ticket}))
            .timeout(Duration::from_secs(3))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    pub async fn identity(
        &self,
        number: &str,
    ) -> Result<Option<AgentIdentity>, Box<dyn std::error::Error + Send + Sync>> {
        let endpoint = reqwest::Url::parse(&self.endpoint)?.join("identity")?;
        let response = self
            .client
            .post(endpoint)
            .json(&serde_json::json!({"number": number}))
            .bearer_auth(&self.token)
            .timeout(Duration::from_secs(1))
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::FORBIDDEN {
            return Ok(None);
        }
        Ok(Some(response.error_for_status()?.json().await?))
    }

    pub fn from_env() -> Self {
        Self {
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(15))
                .build()
                .expect("voice HTTP client"),
            endpoint: std::env::var("VOX_CORE_VOICE_URL").expect("VOX_CORE_VOICE_URL is required"),
            token: std::env::var("VOX_VOICE_SERVICE_TOKEN")
                .expect("VOX_VOICE_SERVICE_TOKEN is required"),
        }
    }
}

pub struct Transcript<'a> {
    pub order: Option<u64>,
    pub text: &'a str,
    pub finalized: bool,
}

#[derive(Default)]
pub struct VoicePipeline {
    pub identity: AgentIdentity,
    speaking: bool,
    last_final: Option<u64>,
    history: VecDeque<Exchange>,
    pending: Option<BoxFuture<'static, Result<Exchange, reqwest::Error>>>,
    playing: Option<(u64, Exchange)>,
}

impl VoicePipeline {
    /// Accept one STT update and signal when the transport should stop playback.
    pub(crate) fn is_stale(&self, order: Option<u64>) -> bool {
        order
            .zip(self.last_final)
            .is_some_and(|(new, last)| new <= last)
    }

    pub fn on_transcript(&mut self, turn: Transcript<'_>, core: &CoreVoice) -> bool {
        if self.is_stale(turn.order) {
            return false;
        }
        let interrupt = !self.speaking;
        if interrupt {
            self.interrupt();
        }
        self.speaking = !turn.finalized;
        if turn.finalized {
            self.last_final = turn.order.or(self.last_final);
            self.start(core.clone(), turn.text);
        }
        interrupt
    }

    pub fn has_pending_reply(&self) -> bool {
        self.pending.is_some()
    }

    pub fn ignore_final(&mut self, order: Option<u64>) {
        self.last_final = order.or(self.last_final);
    }

    pub fn set_playback_id(&mut self, id: u64) {
        if let Some((current, _)) = self.playing.as_mut() {
            *current = id;
        }
    }

    pub fn start_text(&mut self, text: &str, core: &CoreVoice) {
        self.interrupt();
        self.speaking = false;
        self.start(core.clone(), text);
    }

    fn interrupt(&mut self) {
        self.pending = None;
        self.playing = None;
    }

    fn start(&mut self, core: CoreVoice, transcript: &str) {
        let body = serde_json::json!({"history":self.history, "transcript":transcript, "identity":self.identity});
        let user = transcript.to_owned();
        self.pending = Some(Box::pin(async move {
            let reply = core
                .client
                .post(core.endpoint)
                .bearer_auth(core.token)
                .json(&body)
                .send()
                .await?
                .error_for_status()?
                .json::<Reply>()
                .await?;
            Ok(Exchange {
                user,
                assistant: reply.reply,
            })
        }));
    }

    pub async fn next_reply(&mut self, id: u64) -> String {
        let Some(request) = self.pending.as_mut() else {
            return pending().await;
        };
        let result = request.await;
        self.pending = None;
        match result {
            Ok(pair) => {
                let reply = pair.assistant.clone();
                self.playing = Some((id, pair));
                reply
            }
            Err(_) => "I couldn't get an answer just now. Could you try again?".into(),
        }
    }

    pub fn played(&mut self, id: u64) {
        if self
            .playing
            .as_ref()
            .is_some_and(|(current, _)| *current == id)
            && let Some((_, pair)) = self.playing.take()
        {
            if self.history.len() == 4 {
                self.history.pop_front();
            }
            self.history.push_back(pair);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completed(text: &str) -> BoxFuture<'static, Result<Exchange, reqwest::Error>> {
        let assistant = text.to_owned();
        Box::pin(async move {
            Ok(Exchange {
                user: "Hello".into(),
                assistant,
            })
        })
    }

    #[actix_web::test]
    async fn sends_one_authenticated_request_per_final_and_reuses_played_context() {
        use actix_web::{App, HttpRequest, HttpServer, web};
        use serde_json::{Value, json};
        use std::net::TcpListener;

        async fn reply(req: HttpRequest, turn: web::Json<Value>) -> web::Json<Value> {
            assert_eq!(
                req.headers().get("authorization").unwrap(),
                "Bearer fixture"
            );
            let text = turn["transcript"].as_str().unwrap();
            match text {
                "Hi" => assert_eq!(turn["history"], json!([])),
                "Again" => assert_eq!(turn["history"], json!([{"user":"Hi","assistant":"Hello."}])),
                _ => panic!("unexpected transcript"),
            }
            web::Json(json!({"reply":"Hello."}))
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/internal/voice/reply",
            listener.local_addr().unwrap()
        );
        let server =
            HttpServer::new(|| App::new().route("/internal/voice/reply", web::post().to(reply)))
                .workers(1)
                .listen(listener)
                .unwrap()
                .run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        let core = CoreVoice {
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            endpoint,
            token: "fixture".into(),
        };
        let mut pipeline = VoicePipeline::default();
        let turn = |order, text, finalized| Transcript {
            order: Some(order),
            text,
            finalized,
        };
        assert!(pipeline.on_transcript(turn(1, "H", false), &core));
        assert!(pipeline.pending.is_none());
        assert!(!pipeline.on_transcript(turn(1, "Hi", true), &core));
        assert_eq!(pipeline.next_reply(2).await, "Hello.");
        pipeline.played(2);
        assert!(!pipeline.on_transcript(turn(1, "Hi", true), &core));
        assert!(pipeline.pending.is_none());
        assert!(pipeline.on_transcript(turn(2, "Again", true), &core));
        assert_eq!(pipeline.next_reply(3).await, "Hello.");
        handle.stop(false).await;
    }

    #[tokio::test]
    async fn remembers_only_acknowledged_playback_and_discards_stale_marks() {
        let mut pipeline = VoicePipeline {
            pending: Some(completed("First.")),
            ..Default::default()
        };
        assert_eq!(pipeline.next_reply(1).await, "First.");
        pipeline.interrupt();
        pipeline.pending = Some(completed("Second."));
        assert_eq!(pipeline.next_reply(3).await, "Second.");
        pipeline.played(1);
        assert!(pipeline.history.is_empty());
        pipeline.played(3);
        assert_eq!(pipeline.history[0].assistant, "Second.");
        pipeline.played(3);
        assert_eq!(pipeline.history.len(), 1);
    }
}
