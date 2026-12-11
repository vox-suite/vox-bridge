use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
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

    let (res, mut session, stream) = actix_ws::handle(&req, stream)?;
    let mut stream = stream
        .aggregate_continuations()
        .max_continuation_size(2_usize.pow(20));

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
        let mut tts = None;
        let mut playback = Playback::default();
        let mut audio_buffer = Vec::new();
        let mut terminal_status = VoiceSessionStatus::Failed;
        let mut close_reason = None;
        let keepalive_interval = Duration::from_secs(60);
        let mut keepalive = interval_at(Instant::now() + keepalive_interval, keepalive_interval);
        keepalive.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            let msg = tokio::select! {
                msg = stream.next() => {
                    let Some(msg) = msg else { break };
                    msg
                }
                event = async {
                    match stt.as_mut() {
                        Some(socket) => assembly_ai::receive_event(socket).await,
                        None => pending().await,
                    }
                } => {
                    match event {
                        Ok(event) if event["type"].as_str() != Some("Termination") => {
                            if let Some(turn) = assembly_ai::transcript(&event)
                                && !pipeline.is_stale(turn.order)
                            {
                                let (text, finalized) = (turn.text, turn.finalized);
                                let interrupt = pipeline.on_transcript(turn, &core_voice);
                                if interrupt {
                                    cues.reset();
                                    cue_playing = false;
                                }
                                let resumed = if finalized {
                                    cues.final_turn(text, jev.as_ref());
                                    false
                                } else {
                                    cues.partial(text)
                                };
                                if !interrupt && !(resumed && cue_playing) { continue; }
                                cue_playing = false;
                                if let Some(socket) = tts.as_mut()
                                    && let Err(error) = playback.cancel(socket).await
                                {
                                    eprintln!("Failed to cancel speech: {error}");
                                    break;
                                }
                                if playback.has_reply() && let Some((_, stream_sid)) = &active_stream
                                    && let Err(error) = send_twilio(&mut session, json!({"event":"clear","streamSid":stream_sid})).await
                                {
                                    eprintln!("Failed to clear playback: {error}");
                                    break;
                                }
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
                event = async {
                    match tts.as_mut() {
                        Some(socket) => assembly_ai::receive_event(socket).await,
                        None => pending().await,
                    }
                } => {
                    match event {
                        Ok(event) if event["type"].as_str() != Some("Termination") => {
                            if let Some((_, stream_sid)) = &active_stream {
                                match playback.media_message(&event, stream_sid) {
                                    Ok(Some(message)) => {
                                        if let Err(error) = send_twilio(&mut session, message).await {
                                            eprintln!("Failed to send Twilio audio: {error}");
                                            break;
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
                        && let Some(socket) = tts.as_mut()
                    {
                        if playback.synthesize(socket, phrase).await.is_err() { break; }
                        cue_playing = true;
                    }
                    continue;
                }
                reply = pipeline.next_reply(playback.next_id()), if !(cue_playing && playback.is_synthesizing()) => {
                    cues.reset();
                    cue_playing = false;
                    let Some(socket) = tts.as_mut() else { break; };
                    if playback.synthesize(socket, &reply).await.is_err() { break; }
                    continue;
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

                    match message["event"].as_str() {
                        Some("connected") => {
                            if !events_handlers::connected_handler(&message) {
                                break;
                            }
                        }
                        Some("start") => {
                            if !events_handlers::start_handler(&message, &db, &mut active_stream)
                                .await
                            {
                                break;
                            }

                            pipeline.identity = message["start"]["customParameters"]["identity"]
                                .as_str()
                                .filter(|value| value.len() <= 500)
                                .and_then(|value| URL_SAFE_NO_PAD.decode(value).ok())
                                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                                .unwrap_or_default();
                            let (stt_connection, tts_connection) = tokio::join!(
                                assembly_ai::connect_stt(&assembly_ai_api_key),
                                assembly_ai::connect_tts(
                                    &assembly_ai_api_key,
                                    &pipeline.identity.voice
                                ),
                            );
                            let connected = stt_connection.is_ok() && tts_connection.is_ok();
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
                            if let Some(id) = message["mark"]["name"]
                                .as_str()
                                .and_then(|s| s.parse().ok())
                            {
                                pipeline.played(id);
                            }
                        }
                        Some("stop") => {
                            terminal_status = VoiceSessionStatus::Ended;
                            break;
                        }
                        _ => {}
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
                        .is_some_and(|reason| reason.code == actix_ws::CloseCode::Normal)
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

async fn send_twilio(session: &mut Session, message: Value) -> Result<(), AssemblyError> {
    timeout(Duration::from_secs(5), session.text(message.to_string())).await??;
    Ok(())
}
