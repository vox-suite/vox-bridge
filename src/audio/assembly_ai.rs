use std::{io, time::Duration};

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

pub type AssemblySocket = WebSocketStream<MaybeTlsStream<TcpStream>>;
pub type AssemblyError = Box<dyn std::error::Error + Send + Sync>;

pub async fn connect_stt(api_key: &str) -> Result<AssemblySocket, AssemblyError> {
    let url = "wss://streaming.assemblyai.com/v3/ws\
        ?speech_model=assemblyai-stt-3-7-realtime-agent&sample_rate=8000&encoding=pcm_mulaw";
    let (socket, _) = connect(url, api_key).await?;
    Ok(socket)
}

pub async fn connect_tts(api_key: &str, voice: &str) -> Result<AssemblySocket, AssemblyError> {
    let mut url = reqwest::Url::parse(
        "wss://tts.us.assemblyai.com/v1/ws?language=english&sample_rate=8000&encoding=pcm_mulaw&word_boundaries=false",
    )?;
    url.query_pairs_mut().append_pair("voice_id", voice);
    let (socket, begin) = connect(url.as_str(), api_key).await?;
    let config = &begin["configuration"];
    if config["sample_rate"].as_u64() != Some(8000)
        || config["encoding"].as_str() != Some("pcm_mulaw")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Unexpected AssemblyAI TTS audio format",
        )
        .into());
    }
    Ok(socket)
}

async fn connect(url: &str, api_key: &str) -> Result<(AssemblySocket, Value), AssemblyError> {
    let mut request = url.into_client_request()?;

    request
        .headers_mut()
        .insert("Authorization", api_key.parse()?);

    timeout(Duration::from_secs(10), async {
        let (mut socket, _) = connect_async(request).await?;
        let begin = receive_event(&mut socket).await?;
        if begin["type"].as_str() != Some("Begin") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Expected AssemblyAI Begin message",
            )
            .into());
        }
        Ok((socket, begin))
    })
    .await?
}

pub fn transcript(event: &Value) -> Option<super::pipeline::Transcript<'_>> {
    if event["type"] != "Turn" {
        return None;
    }
    let text = event["transcript"].as_str()?.trim();
    (!text.is_empty()).then_some(super::pipeline::Transcript {
        text,
        order: event["turn_order"].as_u64(),
        finalized: event["end_of_turn"].as_bool()?,
    })
}

pub async fn send_event(socket: &mut AssemblySocket, event: Value) -> Result<(), AssemblyError> {
    timeout(
        Duration::from_secs(5),
        socket.send(Message::Text(event.to_string().into())),
    )
    .await??;
    Ok(())
}

pub async fn send_audio(
    socket: &mut AssemblySocket,
    buffer: &mut Vec<u8>,
    audio_bytes: &[u8],
) -> Result<(), AssemblyError> {
    // 60 ms of 8 kHz mono mu-law audio, at one byte per sample.
    const CHUNK_BYTES: usize = 480;

    buffer.extend_from_slice(audio_bytes);

    while buffer.len() >= CHUNK_BYTES {
        let chunk: Vec<u8> = buffer.drain(..CHUNK_BYTES).collect();
        timeout(
            Duration::from_secs(5),
            socket.send(Message::Binary(chunk.into())),
        )
        .await??;
    }

    Ok(())
}

pub async fn receive_event(socket: &mut AssemblySocket) -> Result<Value, AssemblyError> {
    loop {
        let message = socket.next().await.ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "AssemblyAI disconnected")
        })??;

        match message {
            Message::Text(text) => {
                let event: Value = serde_json::from_str(&text)?;
                if event["type"].as_str() == Some("Error") {
                    return Err(io::Error::other(format!(
                        "AssemblyAI error code {}",
                        event["error_code"]
                    ))
                    .into());
                }
                return Ok(event);
            }
            Message::Close(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "AssemblyAI closed the connection",
                )
                .into());
            }
            _ => {}
        }
    }
}

pub async fn finish_stt(
    socket: &mut AssemblySocket,
    buffer: &mut Vec<u8>,
) -> Result<(), AssemblyError> {
    timeout(Duration::from_secs(10), async {
        if !buffer.is_empty() {
            // Pad a short tail to 50 ms with mu-law silence (0xff).
            buffer.resize(buffer.len().max(400), 0xff);
            let tail = std::mem::take(buffer);
            socket.send(Message::Binary(tail.into())).await?;
        }

        terminate(socket).await
    })
    .await?
}

pub async fn terminate(socket: &mut AssemblySocket) -> Result<(), AssemblyError> {
    timeout(Duration::from_secs(5), async {
        send_event(socket, serde_json::json!({"type": "Terminate"})).await?;
        while receive_event(socket).await?["type"].as_str() != Some("Termination") {}
        let _ = socket.close(None).await;
        Ok(())
    })
    .await?
}
