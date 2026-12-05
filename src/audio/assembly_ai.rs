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

pub async fn connect_tts(api_key: &str) -> Result<AssemblySocket, AssemblyError> {
    let url = "wss://tts.us.assemblyai.com/v1/ws\
        ?voice_id=aai-kyla&language=english&sample_rate=8000&encoding=pcm_mulaw&word_boundaries=false";
    let (socket, begin) = connect(url, api_key).await?;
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

pub fn final_transcript(event: &Value) -> Option<&str> {
    if event["type"].as_str() != Some("Turn") || event["end_of_turn"].as_bool() != Some(true) {
        return None;
    }
    let transcript = event["transcript"].as_str()?.trim();
    (!transcript.is_empty()).then_some(transcript)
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
    // 100 ms of 8 kHz mono mu-law audio, at one byte per sample.
    const CHUNK_BYTES: usize = 800;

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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::protocol::Role;

    async fn socket_pair() -> (AssemblySocket, WebSocketStream<TcpStream>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
        let (server, _) = server.unwrap();

        let client = WebSocketStream::from_raw_socket(
            MaybeTlsStream::Plain(client.unwrap()),
            Role::Client,
            None,
        )
        .await;
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        (client, server)
    }

    #[tokio::test]
    async fn sends_complete_audio_chunks_in_order_and_keeps_the_remainder() {
        let (mut client, mut server) = socket_pair().await;
        let mut buffer = Vec::new();
        let audio: Vec<u8> = (0..2160).map(|index| (index % 256) as u8).collect();

        send_audio(&mut client, &mut buffer, &audio[..160])
            .await
            .unwrap();
        assert_eq!(buffer, audio[..160]);

        send_audio(&mut client, &mut buffer, &audio[160..])
            .await
            .unwrap();

        for expected in audio[..1600].as_chunks::<800>().0 {
            let message = timeout(Duration::from_secs(1), server.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(message, Message::Binary(expected.to_vec().into()));
        }
        assert_eq!(buffer, audio[1600..]);
    }

    #[tokio::test]
    async fn finish_flushes_short_audio_tail_and_waits_for_termination() {
        let (mut client, mut server) = socket_pair().await;
        let server_task = tokio::spawn(async move {
            let Message::Binary(audio) = server.next().await.unwrap().unwrap() else {
                panic!("Expected final audio before Terminate");
            };
            assert_eq!(&audio[..160], &[0x12; 160]);
            assert_eq!(&audio[160..], &[0xff; 240]);

            let Message::Text(text) = server.next().await.unwrap().unwrap() else {
                panic!("Expected Terminate after final audio");
            };
            assert_eq!(
                serde_json::from_str::<Value>(&text).unwrap()["type"],
                "Terminate"
            );

            server
                .send(Message::Text(
                    r#"{"type":"Turn","turn_order":0,"end_of_turn":true,"transcript":"Hello"}"#
                        .into(),
                ))
                .await
                .unwrap();
            server
                .send(Message::Text(r#"{"type":"Termination"}"#.into()))
                .await
                .unwrap();
            assert!(matches!(server.next().await, Some(Ok(Message::Close(_)))));
        });

        let mut buffer = vec![0x12; 160];
        finish_stt(&mut client, &mut buffer).await.unwrap();
        assert!(buffer.is_empty());
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn receive_event_reports_unexpected_socket_close() {
        let (mut client, mut server) = socket_pair().await;
        server.close(None).await.unwrap();

        let error = receive_event(&mut client).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::ConnectionAborted,
        );
    }
}
