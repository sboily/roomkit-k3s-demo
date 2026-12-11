use crate::speech::{Call, Speech};
use anyhow::{Result, anyhow, bail, ensure};
use axum::{
    Json, Router,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use roomkit::{
    AgentIdentity, AttachChannelOptions, ChannelDeclaration, ConversationStore,
    ProcessInboundOptions, RoomKit, RoomKitOptions, TransportChannel,
    model::{
        ChannelCategory, ChannelType, EventContent, EventType, InboundMessage, RoomId, TextContent,
    },
    turns::{TurnBackendHandle, TurnRegistry},
};
use roomkit_providers_redis::RedisTurnBackend;
use serde_json::{Value, json};
use std::{env, sync::Arc, time::Duration};

#[derive(Clone)]
struct App {
    kit: RoomKit,
    backend: RedisTurnBackend,
    speech: Speech,
    pod: String,
    relay: Value,
    mode: String,
}

pub async fn run(backend: RedisTurnBackend) -> Result<()> {
    let kit = RoomKit::new(RoomKitOptions {
        turn_backend: Some(TurnBackendHandle::new(Arc::new(backend.clone()))),
        ..Default::default()
    });
    for (id, kind) in [
        ("chat", ChannelType::WEBSOCKET),
        ("voice", ChannelType::VOICE),
    ] {
        kit.register_channel(TransportChannel::new(id.parse()?, kind, Default::default()))?;
    }
    kit.register_channel(ChannelDeclaration {
        identity: Some(AgentIdentity::default()),
        ..ChannelDeclaration::new("assistant".parse()?)
    })?;
    let relay = match env::var("TURN_URL") {
        Ok(url) => {
            json!({"iceServers":[{"urls":url,"username":"roomkit","credential":env::var("TURN_PASSWORD")?}],"iceTransportPolicy":"relay"})
        }
        Err(_) => json!({}),
    };
    let app = App {
        kit: kit.clone(),
        backend,
        speech: Speech::new()?,
        pod: env::var("HOSTNAME")?,
        relay,
        mode: env::var("DEMO_MODE").unwrap_or_else(|_| "openai".into()),
    };
    let routes = Router::new()
        .route("/", get(async || Html(include_str!("../web/index.html"))))
        .route(
            "/app.js",
            get(async || {
                (
                    [(header::CONTENT_TYPE, "text/javascript")],
                    include_str!("../web/app.js"),
                )
            }),
        )
        .route(
            "/ready",
            get(|State(app): State<App>| async move {
                match app.kit.executors().await {
                    Ok(workers)
                        if workers.iter().any(|w| {
                            w.online && w.hosts.as_ref().is_some_and(|h| h.contains("assistant"))
                        }) =>
                    {
                        StatusCode::OK
                    }
                    _ => StatusCode::SERVICE_UNAVAILABLE,
                }
            }),
        )
        .route(
            "/config",
            get(|State(app): State<App>| async move {
                (
                    [(header::CACHE_CONTROL, "no-store")],
                    Json(json!({"mode":app.mode,"rtc":app.relay})),
                )
            }),
        )
        .route("/ws", get(upgrade))
        .with_state(app);
    axum::serve(tokio::net::TcpListener::bind("0.0.0.0:8080").await?, routes)
        .with_graceful_shutdown(crate::shutdown())
        .await?;
    kit.close().await?;
    Ok(())
}

async fn upgrade(State(app): State<App>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    if let Some(origin) = headers.get(header::ORIGIN) {
        let authority = origin.to_str().ok().and_then(|s| {
            s.strip_prefix("https://")
                .or_else(|| s.strip_prefix("http://"))
        });
        if authority.is_none()
            || authority != headers.get(header::HOST).and_then(|h| h.to_str().ok())
        {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    ws.max_message_size(128 * 1024)
        .max_frame_size(128 * 1024)
        .on_upgrade(move |mut socket| async move {
            if let Err(e) = connection(&app, &mut socket).await {
                eprintln!("Session ended: {e}");
            }
        })
}

async fn send(socket: &mut WebSocket, frame: Value) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(10),
        socket.send(Message::Text(frame.to_string().into())),
    )
    .await??;
    Ok(())
}

async fn connection(app: &App, socket: &mut WebSocket) -> Result<()> {
    let room = app.kit.create_room(Default::default()).await?.id;
    let mut call = None;
    let outcome = async {
        for id in ["chat", "voice", "assistant"] {
            let mut options = AttachChannelOptions::default();
            if id == "assistant" {
                options.category = Some(ChannelCategory::Intelligence);
            }
            app.kit.attach_channel(&room, &id.parse()?, options).await?;
        }
        send(
            socket,
            json!({"type":"ready","gateway":app.pod,"room":room.as_str(),"mode":app.mode}),
        )
        .await?;
        while let Some(frame) =
            tokio::time::timeout(Duration::from_secs(300), socket.recv()).await?
        {
            match frame? {
                Message::Text(text) => {
                    let frame = serde_json::from_str(&text)?;
                    if let Err(error) = handle(app, socket, &room, &mut call, frame).await {
                        eprintln!("Room {room}: {error}");
                        send(
                            socket,
                            json!({"type":"error","message":"Turn failed. See gateway logs."}),
                        )
                        .await?;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        Ok(())
    }
    .await;
    if let Some(call) = call {
        call.close().await;
    }
    // Detach while the binding exists so the workers release room state and Redis forgets placement.
    let detached = app
        .kit
        .detach_channel(&room, &"assistant".parse()?, Default::default())
        .await;
    app.kit.close_room(&room, Default::default()).await?;
    app.kit.store().delete_room(&room).await?;
    detached?;
    outcome
}

async fn handle(
    app: &App,
    socket: &mut WebSocket,
    room: &RoomId,
    call: &mut Option<Call>,
    frame: Value,
) -> Result<()> {
    let (source, text) = match frame["type"].as_str() {
        Some("offer") => {
            ensure!(call.is_none(), "one peer per room");
            let sdp = frame["sdp"]
                .as_str()
                .ok_or_else(|| anyhow!("missing SDP"))?;
            let (peer, answer) = Call::answer(sdp, room).await?;
            *call = Some(peer);
            return send(socket, json!({"type":"answer","sdp":answer})).await;
        }
        Some("record") => {
            call.as_ref()
                .ok_or_else(|| anyhow!("connect voice first"))?
                .record()?;
            return send(socket, json!({"type":"recording"})).await;
        }
        Some("stop") => {
            let pcm = call
                .as_ref()
                .ok_or_else(|| anyhow!("connect voice first"))?
                .finish()?;
            ("voice", app.speech.transcribe(pcm).await?)
        }
        Some("chat") => {
            let text = frame["text"]
                .as_str()
                .ok_or_else(|| anyhow!("missing text"))?
                .trim();
            ensure!(
                !text.is_empty() && text.len() <= 4000,
                "expected 1 to 4000 bytes of text"
            );
            ("chat", text.to_owned())
        }
        _ => bail!("unknown message"),
    };
    let result = app
        .kit
        .process_inbound(
            InboundMessage::new(source.parse()?, "guest", TextContent::new(&text)),
            ProcessInboundOptions {
                room_id: Some(room.clone()),
                ..Default::default()
            },
        )
        .await?;
    ensure!(
        !result.blocked && result.error.is_none(),
        "agent turn failed: {:?}",
        result.error
    );
    let answer = result
        .response_events
        .iter()
        .rev()
        .find_map(|event| {
            if event.r#type == EventType::Message
                && event.source.channel_id.as_str() == "assistant"
                && let EventContent::Text(content) = &event.content
            {
                return Some(&content.body);
            }
            None
        })
        .ok_or_else(|| anyhow!("no agent reply"))?;
    let holder = app
        .backend
        .registry()
        .holder("assistant", room.as_str())
        .await?
        .ok_or_else(|| anyhow!("no executor for completed turn"))?;
    let worker = holder.rsplit(':').next().unwrap_or(&holder);
    send(socket, json!({"type":"reply","room":room.as_str(),"source":source,"transcript":text,"text":answer,"worker":worker})).await?;
    if source == "voice"
        && let Some(call) = call
    {
        let audio = app.speech.synthesize(answer).await?;
        call.play(audio).await?;
        send(socket, json!({"type":"played"})).await?;
    }
    Ok(())
}
