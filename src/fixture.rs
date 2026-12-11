//! A local stand-in for the three OpenAI APIs the demo calls: Responses (the
//! agent on the workers), Images, and the GPT-Live WebSocket. It needs no key and costs nothing, and the rest of the path
//! (WebRTC, TURN, Redis, tool calls, pods) runs for real.
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{
        WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::header,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::f32::consts::TAU;
use uuid::Uuid;

const IMAGE: &[u8] = include_bytes!("fixture.png");
/// What the fixture "hears" on each spoken turn, in turn.
const HEARD: [&str; 2] = [
    "Which pod are you running on?",
    "Draw me a lighthouse at sunset.",
];
/// Word stems for each request. They match English and the page's French
/// suggestions alike; "dessin" is the one French stem, for "Dessine…".
const SWITCH: &[&str] = &["switch", "chang", "move"];
const POD: &[&str] = &["pod", "worker"];
const EXPLAIN: &[&str] = &["expl", "platform", "architect"];
const DRAW: &[&str] = &["draw", "picture", "image", "illustr", "dessin"];

fn mentions(text: &str, stems: &[&str]) -> bool {
    let text = text.to_lowercase();
    stems.iter().any(|stem| text.contains(stem))
}

/// A voice delegation carries the conversation: its last user line is the request.
fn request_of(text: &str) -> &str {
    text.rsplit_once("USER: ")
        .map_or(text, |(_, rest)| rest.lines().next().unwrap_or(rest))
}

/// The newest user words and whether that message carries an image.
fn user_input(item: &Value) -> (String, bool) {
    match &item["content"] {
        Value::String(text) => (text.clone(), false),
        Value::Array(parts) => (
            parts
                .iter()
                .filter_map(|p| p["text"].as_str())
                .collect::<Vec<_>>()
                .join(" "),
            parts.iter().any(|p| p["type"] == "input_image"),
        ),
        _ => (String::new(), false),
    }
}

fn message(text: &str) -> Value {
    json!({"type":"message","id":format!("msg_{}", Uuid::new_v4().simple()),"role":"assistant","status":"completed",
        "content":[{"type":"output_text","text":text,"annotations":[]}]})
}

fn call(name: &str, arguments: Value) -> Value {
    json!({"type":"function_call","id":format!("fc_{}", Uuid::new_v4().simple()),"call_id":format!("call_{}", Uuid::new_v4().simple()),
        "name":name,"arguments":arguments.to_string(),"status":"completed"})
}

/// The agent: an image is described; a request to change pod, to explain
/// the platform or to draw calls its tool; anything else calls locate_agent.
/// A tool's result is then reported.
async fn responses(Json(request): Json<Value>) -> Response {
    let input = request["input"].as_array().cloned().unwrap_or_default();
    let last = input.last().cloned().unwrap_or(Value::Null);
    let item = if last["type"] == "function_call_output" {
        let name = input
            .iter()
            .rev()
            .find(|i| i["type"] == "function_call" && i["call_id"] == last["call_id"])
            .and_then(|i| i["name"].as_str())
            .unwrap_or_default();
        let output = last["output"].as_str().unwrap_or_default();
        let result: Value = serde_json::from_str(output).unwrap_or(Value::Null);
        message(&match name {
            "locate_agent" => format!(
                "This turn ran on {}, one of {} workers.",
                result["pod"].as_str().unwrap_or(output),
                result["workers_in_pool"]
            ),
            "switch_pod" if result["moved"] == true => format!(
                "Moving from {} to {}.",
                result["from"].as_str().unwrap_or_default(),
                result["to"].as_str().unwrap_or_default()
            ),
            "switch_pod" => "I am the only worker in the pool.".into(),
            "activate_skill" => "The room holds the conversation; turns run on the workers.".into(),
            _ => "Here is the drawing.".into(),
        })
    } else {
        let (text, image) = user_input(&last);
        let text = request_of(&text);
        if image {
            message("I see a lighthouse under a cyan sun.")
        } else if mentions(text, SWITCH) && mentions(text, POD) {
            call("switch_pod", json!({}))
        } else if mentions(text, EXPLAIN) {
            call("activate_skill", json!({"name": "roomkit-platform"}))
        } else if mentions(text, DRAW) {
            call("generate_image", json!({"prompt": text}))
        } else {
            call("locate_agent", json!({}))
        }
    };
    let response = json!({"id":format!("resp_{}", Uuid::new_v4().simple()),"object":"response","status":"completed",
        "model":"fixture","output":[item],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}});
    let event = json!({"type":"response.completed","response":response});
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!("event: response.completed\ndata: {event}\n\n"),
    )
        .into_response()
}

async fn images(Json(request): Json<Value>) -> Response {
    let count = request["n"].as_u64().unwrap_or(1).clamp(1, 4) as usize;
    let data = vec![json!({"b64_json": STANDARD.encode(IMAGE)}); count];
    Json(json!({"created":0,"data":data,"output_format":"png","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}))
        .into_response()
}

async fn live(ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(|socket| async move {
        if let Err(error) = session(socket).await {
            eprintln!("Fixture live session ended: {error}");
        }
    })
}

async fn emit(socket: &mut WebSocket, event: Value) -> Result<()> {
    socket.send(Message::Text(event.to_string().into())).await?;
    Ok(())
}

/// GPT-Live, reduced to its client delegation: after a quarter second of
/// sound and a short pause, it "hears" a request, delegates it to the
/// application, then speaks the answer it gets back as an 880 Hz tone.
async fn session(mut socket: WebSocket) -> Result<()> {
    let (mut session, mut rate) = (Value::Null, 24_000_usize);
    let (mut loud, mut quiet, mut deaf, mut turns) = (0, 0, 0, 0_usize);
    while let Some(message) = socket.recv().await {
        let Message::Text(text) = message? else {
            continue;
        };
        let event: Value = serde_json::from_str(&text)?;
        match event["type"].as_str().unwrap_or_default() {
            "session.start" => {
                session = event["session"].clone();
                rate = session
                    .pointer("/audio/format/rate")
                    .and_then(Value::as_u64)
                    .unwrap_or(24_000) as usize;
                emit(
                    &mut socket,
                    json!({"type":"session.started","session":session}),
                )
                .await?;
            }
            "session.input_audio.append" => {
                let pcm = STANDARD
                    .decode(event["audio"].as_str().unwrap_or_default())
                    .unwrap_or_default();
                let samples = pcm.len() / 2;
                if deaf > 0 {
                    // Ignore our own answer coming back through the microphone.
                    deaf -= samples.min(deaf);
                    continue;
                }
                let audible = pcm
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .filter(|s| i16::from_le_bytes(**s).unsigned_abs() > 1500)
                    .count();
                if audible * 10 > samples {
                    (loud, quiet) = (loud + samples, 0);
                } else if loud > 0 {
                    quiet += samples;
                }
                if loud >= rate / 4 && quiet >= rate * 2 / 5 {
                    let heard = HEARD[turns % HEARD.len()];
                    (loud, quiet, turns) = (0, 0, turns + 1);
                    emit(
                        &mut socket,
                        json!({"type":"session.input_transcript.delta","delta":heard}),
                    )
                    .await?;
                    emit(&mut socket, json!({"type":"session.delegation.created","delegation":{"type":"delegation","id":format!("delegation-{turns}"),"target":"client"}})).await?;
                }
            }
            // The application's answer to a delegation: say it.
            "session.commentary.append" if event["delegation_id"].is_string() => {
                let said = event["content"].as_str().unwrap_or_default();
                emit(
                    &mut socket,
                    json!({"type":"session.output_transcript.delta","delta":said}),
                )
                .await?;
                let tone: Vec<u8> = (0..rate * 3 / 5)
                    .flat_map(|i| {
                        (((TAU * 880.0 * i as f32 / rate as f32).sin() * 9000.0) as i16)
                            .to_le_bytes()
                    })
                    .collect();
                for chunk in tone.chunks(rate / 5) {
                    emit(
                        &mut socket,
                        json!({"type":"session.output_audio.delta","delta":STANDARD.encode(chunk)}),
                    )
                    .await?;
                }
                deaf = rate * 2;
            }
            "session.close" => {
                emit(
                    &mut socket,
                    json!({"type":"session.closed","session":session}),
                )
                .await?;
                break;
            }
            _ => {}
        }
    }
    Ok(())
}

pub async fn run() -> Result<()> {
    let routes = Router::new()
        .route("/v1/responses", post(responses))
        .route("/v1/images/generations", post(images))
        .route("/v1/live/sessions", get(live));
    axum::serve(
        tokio::net::TcpListener::bind(crate::address("PORT", 8080)).await?,
        routes,
    )
    .with_graceful_shutdown(crate::shutdown())
    .await?;
    Ok(())
}
