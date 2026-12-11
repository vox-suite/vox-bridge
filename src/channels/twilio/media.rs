use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use std::{future::pending, time::Duration};

use actix_web::{Error, HttpRequest, HttpResponse, rt, web};
use actix_ws::{AggregatedMessage, Session};
use futures_util::StreamExt as _;
use serde_json::{Value, json};
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};
use vox_db::{
    models::voice_sessions::VoiceSessionStatus, queries::voice_sessions::update_session_status,
};

use crate::{
    audio::assembly_ai::{self, AssemblyError},
    channels::twilio::{events_handlers, playback::Playback, signature::validate_twilio_signature},
    state::AppState,
};

#[actix_web::get("/media")]
pub async fn twilio_media_websocket(
    req: HttpRequest,
    stream: web::Payload,
    data: web::Data<AppState>,
) -> Result<HttpResponse, Error> {
    if req.query_string() == "transport=desktop" {
        return voice_websocket(req, stream, data, true);
    }
    let Some(signature) = req
        .headers()
        .get("X-Twilio-Signature")
        .and_then(|value| value.to_str().ok())
    else {
        return Ok(HttpResponse::Unauthorized().finish());
    };

    let public_media_url = format!("wss://{}/twilio/media", data.vox_bridge_url);

    if !validate_twilio_signature(&data.twilio_auth_token, &public_media_url, &[], signature) {
        return Ok(HttpResponse::Forbidden().finish());
    }

    voice_websocket(req, stream, data, false)
}

#[actix_web::get("/bridge/desktop/voice")]
pub async fn desktop_voice_websocket(
    req: HttpRequest,
    stream: web::Payload,
    data: web::Data<AppState>,
) -> Result<HttpResponse, Error> {
    voice_websocket(req, stream, data, true)
}

fn voice_websocket(
    req: HttpRequest,
    stream: web::Payload,
    data: web::Data<AppState>,
    desktop: bool,
) -> Result<HttpResponse, Error> {
    let (res, mut session, stream) = actix_ws::handle(&req, stream)?;
    let mut stream = stream
        .aggregate_continuations()
        .max_continuation_size(if desktop { 8192 } else { 2_usize.pow(20) });

    let core_voice = data.core_voice.clone();
    let db = data.db.clone();
    let assembly_ai_api_key = data.assembly_ai_api_key.clone();

    let jev = data.jev.clone();
    rt::spawn(async move {
        let mut active_stream: Option<(uuid::Uuid, String)> = None;
        let mut pipeline = crate::audio::pipeline::VoicePipeline::default();
        let mut stt = None;
        let mut cues = crate::audio::jev::Cues::default();
        let mut cue_playing = false;
        let mut cue_audio_logged = false;
        let mut ready_reply = None;
        let mut desktop_audio_generation = None;
        let mut speech_started = None::<Instant>;
        let mut turn_finalized = None::<Instant>;
        let mut first_answer_audio = false;
        let mut answer_playback_id = None;
        let call_started = Instant::now();
        let mut turn_number = 0_u64;
        let mut tts = None;
        let mut playback = Playback::default();
        let mut audio_buffer = Vec::new();
        let mut terminal_status = VoiceSessionStatus::Failed;
        let mut close_reason = None;
        let keepalive_interval = Duration::from_secs(60);
        let start_deadline = tokio::time::sleep(Duration::from_secs(5));
        tokio::pin!(start_deadline);
        let mut keepalive = interval_at(Instant::now() + keepalive_interval, keepalive_interval);
        keepalive.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            let msg = tokio::select! {
                biased;
                _ = &mut start_deadline, if active_stream.is_none() => break,
                event = async {
                    match stt.as_mut() {
                        Some(socket) => assembly_ai::receive_event(socket).await,
                        None => pending().await,
                    }
                } => {
                    match event {
                        Ok(event) if event["type"].as_str() != Some("Termination") => {
                            if event["type"] == "SpeechStarted" {
                                speech_started = Some(Instant::now());
                            }
                            if let Some(turn) = assembly_ai::transcript(&event)
                                && !pipeline.is_stale(turn.order)
                            {
                                let (text, finalized) = (turn.text, turn.finalized);
                                let competing_audio = playback.has_reply()
                                    || pipeline.has_pending_reply() || ready_reply.is_some();
                                if competing_audio && !confirms_interruption(text, finalized) {
                                    if finalized {
                                        pipeline.ignore_final(turn.order);
                                        speech_started = None;
                                    }
                                    continue;
                                }
                                let interrupt = pipeline.on_transcript(turn, &core_voice);
                                if interrupt {
                                    cues.reset();
                                    cue_playing = false;
                                    ready_reply = None;
                                    first_answer_audio = false;
                                    answer_playback_id = None;
                                }
                                let resumed = if finalized {
                                    turn_number += 1;
                                    turn_finalized = Some(Instant::now());
                                    cues.final_turn(text, jev.as_ref());
                                    false
                                } else {
                                    cues.partial(text)
                                };
                                if !interrupt && !(resumed && cue_playing) {
                                    if finalized { speech_started = None; }
                                    continue;
                                }
                                cue_playing = false;
                                if let Some((session_id, stream_sid)) = &active_stream
                                    && playback.has_reply()
                                {
                                    if let Err(error) = send_output(&mut session, desktop, json!({"event":"clear","streamSid":stream_sid})).await {
                                        eprintln!("Failed to clear playback: {error}");
                                        break;
                                    }
                                    if let Some(start) = speech_started {
                                        eprintln!("voice_timing session={session_id} turn={turn_number} event=barge_in_clear_sent elapsed_ms={}", start.elapsed().as_millis());
                                    }
                                }
                                if let Some(socket) = tts.as_mut()
                                    && let Err(error) = playback.cancel(socket).await
                                {
                                    eprintln!("Failed to cancel speech: {error}");
                                    break;
                                }
                                if finalized { speech_started = None; }
                            }
                        }
                        Ok(_) => {
                            eprintln!("AssemblyAI STT terminated before the call ended");
                            break;
                        }
                        Err(error) => {
                            eprintln!("AssemblyAI STT receive failed: {error}");
                            break;
                        }
                    }
                    continue;
                }
                reply = pipeline.next_reply(playback.next_id()) => {
                    cues.reset();
                    speech_started = None;
                    if let (Some((session_id, _)), Some(start)) = (&active_stream, turn_finalized) {
                        eprintln!("voice_timing session={session_id} turn={turn_number} event=core_reply_ready elapsed_ms={}", start.elapsed().as_millis());
                    }
                    let Some(socket) = tts.as_mut() else { break; };
                    if cue_playing && playback.active_audio_sent() {
                        ready_reply = Some(reply);
                    } else {
                        if cue_playing && playback.cancel(socket).await.is_err() { break; }
                        cue_playing = false;
                        answer_playback_id = Some(playback.next_id());
                        pipeline.set_playback_id(playback.next_id());
                        if playback.synthesize(socket, &reply).await.is_err() { break; }
                        first_answer_audio = true;
                    }
                    continue;
                }
                event = async {
                    match tts.as_mut() {
                        Some(socket) => assembly_ai::receive_event(socket).await,
                        None => pending().await,
                    }
                } => {
                    match event {
                        Ok(event) if event["type"].as_str() != Some("Termination") => {
                            if let Some((session_id, stream_sid)) = &active_stream {
                                match playback.media_message(&event, stream_sid) {
                                    Ok(Some(message)) => {
                                        let audio = message["event"] == "media";
                                        let first_cue_audio = cue_playing && audio && !cue_audio_logged;
                                        let finished = message["event"] == "mark";
                                        if desktop && audio && desktop_audio_generation != event["flush_id"].as_u64() {
                                            desktop_audio_generation = event["flush_id"].as_u64();
                                            if send_json(&mut session, json!({"type":"audio_start","generation":desktop_audio_generation})).await.is_err() {
                                                break;
                                            }
                                        }
                                        if let Err(error) = send_output(&mut session, desktop, message).await {
                                            eprintln!("Failed to send voice audio: {error}");
                                            break;
                                        }
                                        if audio && first_answer_audio {
                                            first_answer_audio = false;
                                            if let Some(start) = turn_finalized {
                                                eprintln!("voice_timing session={session_id} turn={turn_number} event=first_answer_audio_sent elapsed_ms={}", start.elapsed().as_millis());
                                            }
                                        }
                                        if first_cue_audio {
                                            cue_audio_logged = true;
                                            if let Some(start) = turn_finalized {
                                                eprintln!("voice_timing session={session_id} turn={turn_number} event=first_cue_audio_sent elapsed_ms={}", start.elapsed().as_millis());
                                            }
                                        }
                                        if finished && cue_playing {
                                            cue_playing = false;
                                            if let Some(reply) = ready_reply.take() {
                                                let Some(socket) = tts.as_mut() else { break; };
                                                answer_playback_id = Some(playback.next_id());
                                                pipeline.set_playback_id(playback.next_id());
                                                if playback.synthesize(socket, &reply).await.is_err() { break; }
                                                first_answer_audio = true;
                                            }
                                        }
                                    }
                                    Ok(None) => {}
                                    Err(error) => {
                                        eprintln!("Invalid AssemblyAI TTS audio: {error}");
                                        break;
                                    }
                                }
                            }
                        }
                        Ok(_) => {
                            eprintln!("AssemblyAI TTS terminated before the call ended");
                            break;
                        }
                        Err(error) => {
                            eprintln!("AssemblyAI TTS receive failed: {error}");
                            break;
                        }
                    }
                    continue;
                }
                phrase = cues.next() => {
                    if let Some(phrase) = phrase
                        && !playback.is_synthesizing()
                        && !speech_started.is_some_and(|onset| onset.elapsed() < Duration::from_millis(300))
                        && let Some(socket) = tts.as_mut()
                    {
                        if playback.synthesize(socket, phrase).await.is_err() { break; }
                        cue_playing = true;
                        cue_audio_logged = false;
                    }
                    continue;
                }
                msg = stream.next() => {
                    let Some(msg) = msg else { break };
                    msg
                }
                _ = keepalive.tick(), if tts.is_some() => {
                    if let Some(socket) = tts.as_mut()
                        && let Err(error) = assembly_ai::send_event(socket, json!({"type": "KeepAlive"})).await
                    {
                        eprintln!("AssemblyAI TTS keepalive failed: {error}");
                        break;
                    }
                    continue;
                }
            };

            match msg {
                Ok(AggregatedMessage::Text(text)) => {
                    let Ok(message) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };

                    let event = if desktop {
                        match message["type"].as_str() {
                            Some("start") => Some("start"),
                            Some("playback_finished") => Some("mark"),
                            Some("text") => Some("desktop_text"),
                            _ => None,
                        }
                    } else {
                        message["event"].as_str()
                    };
                    match event {
                        Some("connected") => {
                            if !events_handlers::connected_handler(&message) {
                                break;
                            }
                        }
                        Some("start") => {
                            if desktop {
                                if active_stream.is_some() {
                                    break;
                                }
                                let Some(ticket) = message["ticket"]
                                    .as_str()
                                    .and_then(|value| value.parse().ok())
                                else {
                                    break;
                                };
                                let desktop_session = match core_voice.redeem_desktop(ticket).await
                                {
                                    Ok(value) => value,
                                    Err(_) => {
                                        let _ = send_json(
                                            &mut session,
                                            json!({"type":"error","code":"invalid_voice_session"}),
                                        )
                                        .await;
                                        break;
                                    }
                                };
                                active_stream = Some((
                                    desktop_session.session_id,
                                    desktop_session.session_id.to_string(),
                                ));
                                pipeline.identity = desktop_session.identity;
                            } else {
                                if !events_handlers::start_handler(
                                    &message,
                                    &db,
                                    &mut active_stream,
                                )
                                .await
                                {
                                    break;
                                }
                                pipeline.identity =
                                    message["start"]["customParameters"]["identity"]
                                        .as_str()
                                        .filter(|value| value.len() <= 500)
                                        .and_then(|value| URL_SAFE_NO_PAD.decode(value).ok())
                                        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                                        .unwrap_or_default();
                            }
                            let (stt_connection, tts_connection) = tokio::join!(
                                assembly_ai::connect_stt(&assembly_ai_api_key),
                                assembly_ai::connect_tts(
                                    &assembly_ai_api_key,
                                    &pipeline.identity.voice
                                ),
                            );
                            let connected = stt_connection.is_ok() && tts_connection.is_ok();
                            if connected && let Some((session_id, _)) = &active_stream {
                                eprintln!(
                                    "voice_timing session={session_id} event=providers_ready elapsed_ms={}",
                                    call_started.elapsed().as_millis()
                                );
                            }
                            stt = stt_connection
                                .map_err(|error| {
                                    eprintln!("AssemblyAI STT connection failed: {error}")
                                })
                                .ok();
                            tts = tts_connection
                                .map_err(|error| {
                                    eprintln!("AssemblyAI TTS connection failed: {error}")
                                })
                                .ok();
                            if !connected {
                                break;
                            }
                            if desktop
                                && send_json(&mut session, json!({"type":"connected","input_mode":"stream","audio_format":"mulaw","sample_rate":8000})).await.is_err()
                            {
                                break;
                            }
                            if let Some(socket) = tts.as_mut()
                                && let Err(error) = playback
                                    .synthesize(socket, "Hey. What's on your mind?")
                                    .await
                            {
                                eprintln!("AssemblyAI greeting failed: {error}");
                                break;
                            }
                        }
                        Some("media") => {
                            let Some(socket) = stt.as_mut() else {
                                break;
                            };

                            if !events_handlers::media_handler(
                                &message,
                                &active_stream,
                                socket,
                                &mut audio_buffer,
                            )
                            .await
                            {
                                break;
                            }
                        }
                        Some("mark") => {
                            let name = if desktop {
                                &message["name"]
                            } else {
                                &message["mark"]["name"]
                            };
                            if let Some(id) = name.as_str().and_then(|s| s.parse().ok()) {
                                if answer_playback_id == Some(id) {
                                    answer_playback_id = None;
                                    if let (Some((session_id, _)), Some(start)) =
                                        (&active_stream, turn_finalized)
                                    {
                                        eprintln!(
                                            "voice_timing session={session_id} turn={turn_number} event=answer_playback_mark elapsed_ms={}",
                                            start.elapsed().as_millis()
                                        );
                                    }
                                }
                                playback.played(id);
                                pipeline.played(id);
                            }
                        }
                        Some("desktop_text") => {
                            let Some((session_id, stream_sid)) = &active_stream else {
                                break;
                            };
                            let Some(text) = message["text"]
                                .as_str()
                                .map(str::trim)
                                .filter(|text| !text.is_empty() && text.len() <= 4096)
                            else {
                                continue;
                            };
                            pipeline.start_text(text, &core_voice);
                            ready_reply = None;
                            first_answer_audio = false;
                            answer_playback_id = None;
                            cue_playing = false;
                            turn_number += 1;
                            turn_finalized = Some(Instant::now());
                            speech_started = None;
                            cues.reset();
                            cues.final_turn(text, jev.as_ref());
                            if playback.has_reply()
                                && send_output(
                                    &mut session,
                                    true,
                                    json!({"event":"clear","streamSid":stream_sid}),
                                )
                                .await
                                .is_err()
                            {
                                break;
                            }
                            if let Some(socket) = tts.as_mut()
                                && playback.cancel(socket).await.is_err()
                            {
                                eprintln!("Failed to cancel Desktop playback: {session_id}");
                                break;
                            }
                        }
                        Some("stop") => {
                            terminal_status = VoiceSessionStatus::Ended;
                            break;
                        }
                        _ => {}
                    }
                }
                Ok(AggregatedMessage::Binary(bytes)) if desktop => {
                    let Some(socket) = stt.as_mut() else {
                        break;
                    };
                    if bytes.len() > 800
                        || assembly_ai::send_audio(socket, &mut audio_buffer, &bytes)
                            .await
                            .is_err()
                    {
                        break;
                    }
                }
                Ok(AggregatedMessage::Ping(bytes)) => {
                    if session.pong(&bytes).await.is_err() {
                        break;
                    }
                }
                Ok(AggregatedMessage::Close(reason)) => {
                    if reason
                        .as_ref()
                        .map_or(desktop && active_stream.is_some(), |reason| {
                            reason.code == actix_ws::CloseCode::Normal
                        })
                    {
                        terminal_status = VoiceSessionStatus::Ended;
                    }
                    close_reason = reason;
                    break;
                }
                Err(_) => break,
                _ => {}
            }
        }

        if desktop && terminal_status == VoiceSessionStatus::Failed {
            let _ = send_json(
                &mut session,
                json!({"type":"error","code":"voice_stream_failed"}),
            )
            .await;
        }
        let _ = timeout(Duration::from_secs(5), session.close(close_reason)).await;
        tokio::join!(
            async {
                if let Some(socket) = stt.as_mut()
                    && let Err(error) = assembly_ai::finish_stt(socket, &mut audio_buffer).await
                {
                    eprintln!("Failed to finish AssemblyAI STT session: {error}");
                    terminal_status = VoiceSessionStatus::Failed;
                }
            },
            async {
                if let Some(socket) = tts.as_mut() {
                    let _ = playback.cancel(socket).await;
                    if let Err(error) = assembly_ai::terminate(socket).await {
                        eprintln!("Failed to finish AssemblyAI TTS session: {error}");
                    }
                }
            },
        );

        if let Some((session_id, _)) = active_stream
            && let Err(error) = update_session_status(&db, session_id, terminal_status).await
        {
            eprintln!("Failed to finish session {session_id}: {error}");
        }
    });

    Ok(res)
}

async fn send_output(
    session: &mut Session,
    desktop: bool,
    message: Value,
) -> Result<(), AssemblyError> {
    if !desktop {
        return send_json(session, message).await;
    }
    match message["event"].as_str() {
        Some("media") => {
            let payload = message["media"]["payload"].as_str().unwrap_or_default();
            let audio = STANDARD.decode(payload)?;
            for chunk in audio.chunks(4096) {
                timeout(Duration::from_secs(5), session.binary(chunk.to_vec())).await??;
            }
            Ok(())
        }
        Some("mark") => {
            send_json(
                session,
                json!({"type":"mark","name":message["mark"]["name"]}),
            )
            .await
        }
        Some("clear") => send_json(session, json!({"type":"clear"})).await,
        _ => Ok(()),
    }
}

async fn send_json(session: &mut Session, message: Value) -> Result<(), AssemblyError> {
    timeout(Duration::from_secs(5), session.text(message.to_string())).await??;
    Ok(())
}

/// Wait for a stable partial before cutting off speech; single-word corrections can arrive as finals.
fn confirms_interruption(text: &str, finalized: bool) -> bool {
    let phrase = text
        .trim_matches(|c: char| !c.is_alphabetic())
        .to_ascii_lowercase();
    let acknowledgment = matches!(
        phrase.as_str(),
        "yeah"
            | "yes"
            | "yep"
            | "okay"
            | "ok"
            | "right"
            | "uh-huh"
            | "uh huh"
            | "mm-hmm"
            | "mm hmm"
            | "hmm"
            | "um"
            | "uh"
            | "acha"
            | "achha"
    );
    !acknowledgment
        && (finalized
            || phrase.split_whitespace().nth(1).is_some()
            || matches!(phrase.as_str(), "stop" | "wait" | "no"))
}

#[cfg(test)]
mod tests {
    use super::confirms_interruption;

    #[test]
    fn acknowledgments_are_distinct_from_real_interruptions() {
        assert!(!confirms_interruption("Yeah.", true));
        assert!(!confirms_interruption("Ye", false));
        assert!(!confirms_interruption("Mm-hmm.", true));
        assert!(confirms_interruption("Yeah, wait.", false));
        assert!(confirms_interruption("Stop.", false));
        assert!(confirms_interruption("No.", false));
    }
}
