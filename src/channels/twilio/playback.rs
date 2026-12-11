use std::io;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::audio::assembly_ai::{self, AssemblyError, AssemblySocket};

#[derive(Default)]
pub struct Playback {
    next_flush_id: u64,
    active_flush_id: Option<u64>,
    sent_audio_id: Option<u64>,
}

impl Playback {
    pub fn next_id(&self) -> u64 {
        self.next_flush_id
    }

    pub fn is_synthesizing(&self) -> bool {
        self.active_flush_id.is_some()
    }

    pub fn has_reply(&self) -> bool {
        self.active_flush_id.is_some() || self.sent_audio_id.is_some()
    }

    pub fn active_audio_sent(&self) -> bool {
        self.active_flush_id.is_some() && self.active_flush_id == self.sent_audio_id
    }

    pub fn played(&mut self, id: u64) {
        if self.sent_audio_id == Some(id) {
            self.sent_audio_id = None;
        }
    }

    pub async fn synthesize(
        &mut self,
        socket: &mut AssemblySocket,
        mut text: &str,
    ) -> Result<(), AssemblyError> {
        if self.is_synthesizing() {
            self.cancel(socket).await?;
        }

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
        self.sent_audio_id = None;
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
                self.sent_audio_id = Some(flush_id);
                Ok(Some(json!({
                    "event": "media", "streamSid": stream_sid, "media": {"payload": payload},
                })))
            }
            Some("FlushDone") => {
                self.active_flush_id = None;
                Ok(Some(
                    json!({"event":"mark","streamSid":stream_sid,"mark":{"name":flush_id.to_string()}}),
                ))
            }
            _ => Ok(None),
        }
    }
}
