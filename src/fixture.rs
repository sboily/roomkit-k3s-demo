//! A local stand-in for the OpenAI requests used by the demo.
use anyhow::Result;
use axum::{
    Json, Router,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde_json::{Value, json};
use std::f32::consts::TAU;
use uuid::Uuid;

async fn chat(Json(request): Json<Value>) -> Response {
    if request["audio"]["format"] == "wav" {
        return speech();
    }
    let last = request["messages"].as_array().and_then(|m| m.last());
    let id = Uuid::new_v4().to_string();
    let (mut message, reason) = if let Some(tool) = last.filter(|m| m["role"] == "tool") {
        let worker = tool["content"].as_str().unwrap_or_default();
        (
            json!({"role":"assistant","content":format!("This turn ran on {worker}.")}),
            "stop",
        )
    } else {
        (
            json!({"role":"assistant","content":null,"tool_calls":[{"id":format!("call-{id}"),"type":"function","function":{"name":"locate_agent","arguments":"{}"}}]}),
            "tool_calls",
        )
    };
    if request["stream"] == true {
        if let Some(calls) = message["tool_calls"].as_array_mut() {
            calls[0]["index"] = 0.into();
        }
        let chunk = json!({"id":id,"object":"chat.completion.chunk","model":"fixture","choices":[{"index":0,"delta":message,"finish_reason":reason}]});
        return (
            [(header::CONTENT_TYPE, "text/event-stream")],
            format!("data: {chunk}\n\ndata: [DONE]\n\n"),
        )
            .into_response();
    }
    Json(json!({"id":id,"object":"chat.completion","model":"fixture","choices":[{"index":0,"message":message,"finish_reason":reason}]})).into_response()
}

async fn transcribe(body: Bytes) -> Response {
    // Inspect the WAV file inside the multipart upload. An empty or silent track fails rehearsal.
    let pcm = body
        .windows(4)
        .position(|s| s == b"RIFF")
        .and_then(|start| {
            let wav = body.get(start..)?;
            if wav.get(8..12)? != b"WAVE" || wav.get(36..40)? != b"data" {
                return None;
            }
            let size = u32::from_le_bytes(wav.get(40..44)?.try_into().ok()?) as usize;
            wav.get(44..44 + size)
        });
    if !pcm.is_some_and(|data| {
        data.as_chunks::<2>()
            .0
            .iter()
            .filter(|s| i16::from_le_bytes([s[0], s[1]]).unsigned_abs() > 400)
            .take(480)
            .count()
            >= 480
    }) {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            "no audible microphone signal",
        )
            .into_response();
    }
    Json(json!({"text":"Which pod is running this turn?"})).into_response()
}

fn speech() -> Response {
    let pcm: Vec<u8> = (0..14400)
        .flat_map(|i| (((TAU * 880.0 * i as f32 / 24000.0).sin() * 9000.0) as i16).to_le_bytes())
        .collect();
    let data = STANDARD.encode(crate::speech::encode_wav(&pcm, 24000));
    Json(json!({"choices":[{"message":{"audio":{"data":data}}}]})).into_response()
}

pub async fn run() -> Result<()> {
    let routes = Router::new()
        .route("/v1/chat/completions", post(chat))
        .route("/v1/audio/transcriptions", post(transcribe));
    axum::serve(tokio::net::TcpListener::bind("0.0.0.0:8080").await?, routes)
        .with_graceful_shutdown(crate::shutdown())
        .await?;
    Ok(())
}
