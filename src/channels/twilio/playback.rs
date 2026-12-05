use std::io;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::audio::assembly_ai::{self, AssemblyError, AssemblySocket};

#[derive(Default)]
pub struct Playback {
    next_flush_id: u64,
    active_flush_id: Option<u64>,
}

impl Playback {
    pub fn has_reply(&self) -> bool {
        self.next_flush_id != 0
    }

    pub async fn synthesize(
        &mut self,
        socket: &mut AssemblySocket,
        mut text: &str,
    ) -> Result<(), AssemblyError> {
        self.cancel(socket).await?;

        while !text.is_empty() {
            let end = text
                .char_indices()
                .nth(2000)
                .map_or(text.len(), |(end, _)| end);
            let (chunk, rest) = text.split_at(end);
            assembly_ai::send_event(socket, json!({"type": "Generate", "text": chunk})).await?;
            text = rest;
        }
        assembly_ai::send_event(socket, json!({"type": "Flush"})).await?;
        self.active_flush_id = Some(self.next_flush_id);
        self.next_flush_id += 1;
        Ok(())
    }

    pub async fn cancel(&mut self, socket: &mut AssemblySocket) -> Result<(), AssemblyError> {
        if self.active_flush_id.is_some() {
            assembly_ai::send_event(socket, json!({"type": "Cancel"})).await?;
            self.active_flush_id = None;
            // The provider advances its request ID on both Flush and Cancel.
            self.next_flush_id += 1;
        }
        Ok(())
    }

    pub fn media_message(
        &mut self,
        event: &Value,
        stream_sid: &str,
    ) -> Result<Option<Value>, AssemblyError> {
        let Some(flush_id) = event["flush_id"].as_u64() else {
            return Ok(None);
        };
        if self.active_flush_id != Some(flush_id) {
            return Ok(None);
        }
        match event["type"].as_str() {
            Some("Audio") => {
                let payload = event["audio"]
                    .as_str()
                    .filter(|payload| !payload.is_empty())
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "AssemblyAI TTS audio is missing",
                        )
                    })?;
                STANDARD.decode(payload)?;
                Ok(Some(json!({
                    "event": "media", "streamSid": stream_sid, "media": {"payload": payload},
                })))
            }
            Some("FlushDone") => {
                self.active_flush_id = None;
                Ok(None)
            }
            _ => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use serde_json::json;
    use tokio::{net::TcpListener, time::timeout};
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::protocol::Role};

    #[tokio::test]
    async fn finalized_turns_stream_audio_and_replacing_a_reply_drops_stale_chunks() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let (client, server) = tokio::join!(
            tokio::net::TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept(),
        );
        let mut tts = WebSocketStream::from_raw_socket(
            MaybeTlsStream::Plain(client.unwrap()),
            Role::Client,
            None,
        )
        .await;
        let mut provider =
            WebSocketStream::from_raw_socket(server.unwrap().0, Role::Server, None).await;
        let mut playback = Playback::default();

        let partial = json!({"type": "Turn", "end_of_turn": false, "transcript": "Hello"});
        let empty = json!({"type": "Turn", "end_of_turn": true, "transcript": "   "});
        assert!(assembly_ai::final_transcript(&partial).is_none());
        assert!(assembly_ai::final_transcript(&empty).is_none());
        let final_turn = json!({"type": "Turn", "end_of_turn": true, "transcript": "Hello there"});
        let text = assembly_ai::final_transcript(&final_turn).unwrap();

        playback.synthesize(&mut tts, text).await.unwrap();
        let first_audio = json!({"type": "Audio", "flush_id": 0, "audio": "/w=="});
        assert_eq!(
            playback.media_message(&first_audio, "MZ123").unwrap(),
            Some(json!({
                "event": "media", "streamSid": "MZ123", "media": {"payload": "/w=="},
            }))
        );

        playback.synthesize(&mut tts, "Second turn").await.unwrap();
        assert_eq!(playback.media_message(&first_audio, "MZ123").unwrap(), None);
        let next_audio = json!({"type": "Audio", "flush_id": 2, "audio": "fw=="});
        assert!(
            playback
                .media_message(&next_audio, "MZ123")
                .unwrap()
                .is_some()
        );

        for expected in [
            json!({"type": "Generate", "text": "Hello there"}),
            json!({"type": "Flush"}),
            json!({"type": "Cancel"}),
            json!({"type": "Generate", "text": "Second turn"}),
            json!({"type": "Flush"}),
        ] {
            let frame = timeout(std::time::Duration::from_secs(1), provider.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(frame.to_text().unwrap()).unwrap(),
                expected
            );
        }
    }
}
