use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use vox_db::{
    PgPool,
    models::voice_sessions::VoiceSessionStatus,
    queries::voice_sessions::{twilio_session_matches, update_session_status},
};

use crate::audio::assembly_ai::{self, AssemblySocket};

pub fn connected_handler(message: &Value) -> bool {
    message["protocol"].as_str() == Some("Call")
}

pub async fn start_handler(
    message: &Value,
    db: &PgPool,
    active_stream: &mut Option<(uuid::Uuid, String)>,
) -> bool {
    if active_stream.is_some() {
        return false;
    }

    let start_message = &message["start"];
    let session_id = start_message["customParameters"]["session_id"]
        .as_str()
        .and_then(|value| uuid::Uuid::parse_str(value).ok());

    let (Some(session_id), Some(account_sid), Some(call_sid), Some(stream_sid)) = (
        session_id,
        start_message["accountSid"].as_str(),
        start_message["callSid"].as_str(),
        start_message["streamSid"].as_str(),
    ) else {
        return false;
    };

    let media_format = &start_message["mediaFormat"];
    if media_format["encoding"].as_str() != Some("audio/x-mulaw")
        || media_format["sampleRate"].as_u64() != Some(8000)
        || media_format["channels"].as_u64() != Some(1)
    {
        return false;
    }

    if !matches!(
        twilio_session_matches(db, session_id, account_sid, call_sid).await,
        Ok(true)
    ) {
        return false;
    }

    if let Err(error) = update_session_status(db, session_id, VoiceSessionStatus::Active).await {
        eprintln!("Failed to activate session {session_id}: {error}");
        return false;
    }

    *active_stream = Some((session_id, stream_sid.to_owned()));
    true
}

pub async fn media_handler(
    message: &Value,
    active_stream: &Option<(uuid::Uuid, String)>,
    assembly_socket: &mut AssemblySocket,
    audio_buffer: &mut Vec<u8>,
) -> bool {
    let Some((session_id, stream_sid)) = active_stream.as_ref() else {
        return false;
    };
    if message["streamSid"].as_str() != Some(stream_sid.as_str()) {
        return false;
    }

    let Some(payload) = message["media"]["payload"].as_str() else {
        return false;
    };

    let Ok(audio_bytes) = STANDARD.decode(payload) else {
        return false;
    };

    if let Err(error) = assembly_ai::send_audio(assembly_socket, audio_buffer, &audio_bytes).await {
        eprintln!("Failed to send audio for session {session_id}: {error}");
        return false;
    }

    true
}
