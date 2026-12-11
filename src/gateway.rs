//! The edge. Each visitor gets a room on the gateway that accepted the
//! WebSocket. GPT-Live listens and speaks here, beside the call it holds.
//! Every turn of the room's agent, written in the chat or delegated by the
//! voice, runs on the worker Redis places the room on.
use crate::frames::{CallState, Inbound, Outbound, Problem, Via, Who};
use crate::media::{self, Media};
use anyhow::{Result, anyhow, bail, ensure};
use axum::{
    Json, Router,
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::FutureExt;
use roomkit::{
    AgentIdentity, AttachChannelOptions, ChannelDeclaration, ChannelError, ConversationStore,
    HookOptions, HookTrigger, ProcessInboundOptions, RoomKit, RoomKitOptions, TransportChannel,
    model::{
        ChannelCategory, ChannelDirection, ChannelType, EventContent, EventId, EventType,
        InboundMessage, RoomContext, RoomEvent, RoomId, TextContent, Visibility,
    },
    store::ListEventsOptions,
    turns::{TurnBackendHandle, TurnRegistry},
};
use roomkit_providers_openai::live::{LiveDelegationPolicy, OpenAILiveProvider, OpenAiLiveConfig};
use roomkit_providers_redis::RedisTurnBackend;
use roomkit_providers_webrtc::{WebRtcConfig, WebRtcConnection, WebRtcVoiceBackend};
use roomkit_realtime::{
    RealtimeVoiceChannel, RealtimeVoiceChannelOptions, ReasoningBackend, ReasoningOutput,
    ReasoningRequest, ReasoningStream, RenderTranscriptRequestOptions, StartSessionOptions,
    TranscriptionRole, render_transcript_request,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    env,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};

const VOICE_PROMPT: &str = "You are the voice of a live conference demo about RoomKit on Kubernetes. \
Speak the language the user speaks. Keep every answer to one or two short sentences. \
You listen and speak; an agent running on a Kubernetes worker pod thinks for you. It sees the chat beside you, \
draws images into it, knows which pod it runs on, can move the conversation to another pod, and explains the platform. \
Hand every request to it except greetings and small talk, then relay its answer in your own words, briefly.";
const VOICE_INSTRUCTION: &str = "Act on the user's most recent request in the voice conversation above. \
The voice agent will speak your answer: one or two short sentences, no list, no formatting. \
Name a pod only by the part after its last hyphen, such as p9rtm.";

/// What the gateway knows of a connected visitor: where their browser
/// reads, and their voice session while a call is live.
struct Visitor {
    out: mpsc::Sender<Outbound>,
}

/// A visitor's voice line: the WebRTC peer of the current call, the calls'
/// count, which numbers each call's frames so that the page can tell the
/// last frames of a call it hung up, and the tasks running the calls'
/// GPT-Live sessions.
#[derive(Default)]
struct Line {
    peer: Option<Arc<WebRtcConnection>>,
    calls: u64,
    sessions: JoinSet<()>,
}
type Visitors = Arc<Mutex<HashMap<String, Visitor>>>;

#[derive(Clone)]
struct App {
    kit: RoomKit,
    backend: RedisTurnBackend,
    voice: RealtimeVoiceChannel,
    media: Media,
    visitors: Visitors,
    pod: String,
    relay: Value,
    mode: String,
}

pub async fn run(backend: RedisTurnBackend) -> Result<()> {
    let kit = RoomKit::new(RoomKitOptions {
        turn_backend: Some(TurnBackendHandle::new(Arc::new(backend.clone()))),
        ..Default::default()
    });
    kit.register_channel(TransportChannel::new(
        "chat".parse()?,
        ChannelType::WEBSOCKET,
        Default::default(),
    ))?;
    // One turn at a time in a room: a turn waits for the one before it and
    // reads its answer, so a voice "yes" during a drawing never draws again.
    kit.register_channel(ChannelDeclaration {
        identity: Some(AgentIdentity::default()),
        serializes_room_turns: true,
        ..ChannelDeclaration::new("assistant".parse()?)
    })?;
    let pod = env::var("HOSTNAME")?;
    let media = Media::connect().await?;
    let visitors = Visitors::default();
    let voice = voice_channel(WorkerReasoning {
        kit: kit.clone(),
        backend: backend.clone(),
        visitors: visitors.clone(),
    })?;
    kit.register_channel(voice.clone())?;
    let watched = visitors.clone();
    kit.hook(
        HookTrigger::AfterBroadcast,
        move |event: RoomEvent, _: RoomContext| {
            forward(&watched, &event);
            async {}
        },
        HookOptions {
            name: "browser".into(),
            ..Default::default()
        },
    )?;
    let relay = match env::var("TURN_URL") {
        Ok(url) => {
            json!({"iceServers":[{"urls":url,"username":"roomkit","credential":env::var("TURN_PASSWORD")?}],"iceTransportPolicy":"relay"})
        }
        Err(_) => json!({}),
    };
    let app = App {
        kit: kit.clone(),
        backend,
        voice,
        media,
        visitors,
        pod,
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
        .route("/fonts/{name}", get(font))
        .route("/media/{id}", get(image))
        .route("/ws", get(upgrade))
        .with_state(app);
    axum::serve(
        tokio::net::TcpListener::bind(crate::address("PORT", 8080)).await?,
        routes,
    )
    .with_graceful_shutdown(crate::shutdown())
    .await?;
    kit.close().await?;
    Ok(())
}

/// GPT-Live listens and speaks; each delegation it makes goes to the
/// application, which hands it to the room's agent on its worker.
fn voice_channel(reasoning: WorkerReasoning) -> Result<RealtimeVoiceChannel> {
    let mut config = OpenAiLiveConfig::integrator(env::var("OPENAI_API_KEY")?);
    if let Ok(model) = env::var("LIVE_MODEL") {
        config.model = model;
    }
    if let Ok(url) = env::var("LIVE_URL") {
        config.base_url = url;
    }
    config.delegation_policy = Some(LiveDelegationPolicy::default());
    // A short breath inside a sentence should not split it into two chat bubbles.
    config.turn_gap = Duration::from_millis(1500);
    let provider = OpenAILiveProvider::new(config).map_err(anyhow::Error::from_boxed)?;
    RealtimeVoiceChannel::new(
        "voice".parse()?,
        Arc::new(provider),
        Arc::new(WebRtcVoiceBackend::default()),
        RealtimeVoiceChannelOptions {
            system_prompt: Some(VOICE_PROMPT.into()),
            voice: env::var("LIVE_VOICE").ok().filter(|v| !v.is_empty()),
            reasoning_backend: Some(Arc::new(reasoning)),
            reasoning_timeout_s: Duration::from_secs(90),
            ..Default::default()
        },
    )
    .map_err(anyhow::Error::from_boxed)
}

/// The voice's thinking, done by the room's agent: each delegation becomes
/// a roomkit instruction, placed on the room's worker like any other turn.
struct WorkerReasoning {
    kit: RoomKit,
    backend: RedisTurnBackend,
    visitors: Visitors,
}

impl ReasoningBackend for WorkerReasoning {
    fn run(&self, request: ReasoningRequest) -> ReasoningStream<'_> {
        Box::pin(futures_util::stream::once(async move {
            let room = request.session.room_id.clone();
            let options = RenderTranscriptRequestOptions {
                instruction: VOICE_INSTRUCTION.into(),
            };
            let asked = request
                .transcript
                .iter()
                .rev()
                .find(|line| line.role == TranscriptionRole::User)
                .map_or_else(String::new, |line| crate::clip(&line.text, 80));
            println!(
                "{} · voice delegation \"{asked}\" → turn",
                crate::tag(Some(&room))
            );
            let words = render_transcript_request(&request.transcript, request.first, &options);
            let out = lock(&self.visitors)
                .get(room.as_str())
                .map(|v| v.out.clone());
            if let Some(out) = &out {
                let _ = out.send(Outbound::Working { via: Via::Voice }).await;
            }
            let start = Instant::now();
            let ask = |via| {
                placed(
                    &self.kit,
                    &self.backend,
                    &room,
                    instruct(&self.kit, &room, via, words.clone()),
                )
            };
            let mut outcome = ask(Via::Voice).await;
            if let Err(error) = &outcome
                && error.is::<WorkerLost>()
            {
                let frame = lost(&room, Via::Voice, error);
                if let Some(out) = &out {
                    let _ = out.send(frame).await;
                }
                outcome = ask(Via::Replay).await;
            }
            match outcome {
                Ok((answer, served, moved)) => {
                    if let Some(out) = out {
                        let _ = out
                            .send(turn_frame(&room, Via::Voice, &served, moved, start))
                            .await;
                    }
                    Ok(ReasoningOutput {
                        text: answer,
                        spoken: true,
                        is_final: true,
                    })
                }
                Err(error) => {
                    eprintln!("{} · voice turn failed: {error:#}", crate::tag(Some(&room)));
                    if let Some(out) = out {
                        let _ = out
                            .send(problem(Problem::VoiceTurnFailed, "the voice turn failed"))
                            .await;
                    }
                    Err(ChannelError::from(error.to_string()))
                }
            }
        }))
    }
}

/// One instruction to the room's agent: the room never stores it, only the
/// agent's answer, which responds to it.
async fn instruct(
    kit: &RoomKit,
    room: &RoomId,
    via: Via,
    words: String,
) -> Result<(String, EventId)> {
    let mut message = InboundMessage::new("chat".parse()?, "guest", TextContent::new(&words));
    message.event_type = EventType::Instruction;
    // Tells the worker's log why the turn runs: a voice delegation, or a replay.
    message.metadata.insert("via".into(), via.as_str().into());
    message.addressed_to = Some(vec!["assistant".parse()?]);
    let result = kit
        .process_inbound(
            message,
            ProcessInboundOptions {
                room_id: Some(room.clone()),
                ..Default::default()
            },
        )
        .await?;
    settled(result.blocked, result.error.as_ref())?;
    let id = result
        .event
        .ok_or_else(|| anyhow!("instruction not decided"))?
        .id;
    // The turn's answers, else the room's latest events, oldest first.
    let mut events = result.response_events;
    if !events.iter().any(|e| e.responds_to.as_ref() == Some(&id)) {
        let recent = ListEventsOptions {
            limit: 100,
            newest_first: true,
            ..Default::default()
        };
        events = kit.store().list_events(room, recent).await?;
        events.reverse();
    }
    let answers: Vec<&RoomEvent> = events
        .iter()
        .filter(|e| e.responds_to.as_ref() == Some(&id) && e.r#type == EventType::Message)
        .collect();
    let answer = answers
        .iter()
        .filter_map(|e| match &e.content {
            EventContent::Text(text) => Some(text.body.trim()),
            EventContent::Media(image) => image.caption.as_deref().map(str::trim),
            _ => None,
        })
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if answer.is_empty()
        && answers
            .iter()
            .any(|e| matches!(e.content, EventContent::Media(_)))
    {
        return Ok(("The picture is in the chat.".into(), id));
    }
    ensure!(!answer.is_empty(), "the agent gave no answer");
    Ok((answer, id))
}

/// The worker that answered `id`: roomkit stamps the turn's last message
/// with the executor that ran it.
async fn executor_of(kit: &RoomKit, room: &RoomId, id: &EventId) -> Result<Option<String>> {
    let recent = ListEventsOptions {
        limit: 100,
        newest_first: true,
        ..Default::default()
    };
    Ok(kit
        .store()
        .list_events(room, recent)
        .await?
        .into_iter()
        .filter(|e| e.responds_to.as_ref() == Some(id))
        .find_map(|e| e.metadata.get("executor_id")?.as_str().map(str::to_owned)))
}

/// The worker holding the room's agent, by pod name.
async fn holder(backend: &RedisTurnBackend, room: &RoomId) -> Result<Option<String>> {
    Ok(backend
        .registry()
        .holder("assistant", room.as_str())
        .await?
        .map(|held| held.rsplit(':').next().unwrap_or(&held).to_owned()))
}

/// The workers taking the agent's turns now, by pod name.
async fn workers(kit: &RoomKit) -> Result<Vec<String>> {
    let mut names: Vec<String> = kit
        .executors()
        .await?
        .into_iter()
        .filter(|w| w.online && w.hosts.as_ref().is_some_and(|h| h.contains("assistant")))
        .map(|w| w.executor_id)
        .collect();
    names.sort();
    names.dedup();
    Ok(names)
}

/// Run one turn and tell which worker served it: the executor stamped on
/// its answer, else the room's holder before the turn when it is still
/// online, else the one roomkit placed it on. A holder that changed during
/// the turn (switch_pod) is where the room goes next. Only the turn itself
/// can fail: once it answered, a worker that cannot be named is "unknown".
async fn placed<T>(
    kit: &RoomKit,
    backend: &RedisTurnBackend,
    room: &RoomId,
    work: impl Future<Output = Result<(T, EventId)>>,
) -> Result<(T, String, Option<String>)> {
    let before = holder(backend, room).await.ok().flatten();
    let (value, id) = work.await?;
    let after = holder(backend, room).await.ok().flatten();
    let served = match executor_of(kit, room, &id).await.ok().flatten() {
        Some(executor) => executor,
        None => {
            let online = workers(kit).await.unwrap_or_default();
            before
                .filter(|before| online.contains(before))
                .or_else(|| after.clone())
                .unwrap_or_else(|| "unknown".into())
        }
    };
    let moved = after.filter(|after| *after != served);
    Ok((value, served, moved))
}

/// Tell the browser, and the pod's log, which worker served a turn.
fn turn_frame(
    room: &RoomId,
    via: Via,
    served: &str,
    moved: Option<String>,
    start: Instant,
) -> Outbound {
    let ms = start.elapsed().as_millis() as u64;
    println!(
        "{} · {via} turn served by {served} in {ms} ms",
        crate::tag(Some(room))
    );
    if let Some(next) = &moved {
        println!("{} · room now held by {next}", crate::tag(Some(room)));
    }
    Outbound::Turn {
        via,
        worker: served.to_owned(),
        moved,
        ms,
    }
}

fn lock(visitors: &Visitors) -> std::sync::MutexGuard<'_, HashMap<String, Visitor>> {
    visitors.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The room's messages reach the visitor's browser: what they wrote and what
/// the agent answered. Spoken words reach it over the call's data channel
/// instead, in the order they were said.
fn forward(visitors: &Visitors, event: &RoomEvent) {
    let Some(out) = lock(visitors)
        .get(event.room_id.as_str())
        .map(|v| v.out.clone())
    else {
        return;
    };
    let channel = event.source.channel_id.as_str();
    if event.r#type == EventType::ToolCallStart {
        if let EventContent::ToolCall(tool) = &event.content {
            let _ = out.try_send(Outbound::Tool {
                name: tool.tool_name.clone(),
            });
        }
        return;
    }
    if event.r#type != EventType::Message {
        return;
    }
    // The agent's answer to a voice delegation is spoken by GPT-Live, whose words the chat shows.
    if channel == "assistant"
        && event.metadata.contains_key("instruction")
        && matches!(event.content, EventContent::Text(_))
    {
        return;
    }
    let who = match channel {
        "chat" => Who::You,
        "assistant" => Who::Agent,
        _ => return,
    };
    let (text, image) = match &event.content {
        EventContent::Text(content) => (content.body.clone(), None),
        EventContent::Media(content) => (
            content.caption.clone().unwrap_or_default(),
            content
                .url
                .strip_prefix(media::SCHEME)
                .map(|id| format!("/media/{id}")),
        ),
        _ => return,
    };
    let _ = out.try_send(Outbound::Message { who, text, image });
}

async fn image(State(app): State<App>, Path(id): Path<String>) -> Response {
    match app.media.get(&id).await {
        Ok(Some((mime, _, data))) => (
            [
                (header::CONTENT_TYPE, mime),
                (header::CACHE_CONTROL, "private, max-age=3600".to_owned()),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
            ],
            data,
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

/// The roomkit typefaces, served with the page so the demo needs no CDN.
async fn font(Path(name): Path<String>) -> Response {
    let bytes: &'static [u8] = match name.as_str() {
        "space-grotesk.woff2" => include_bytes!("../web/fonts/space-grotesk.woff2"),
        "inter.woff2" => include_bytes!("../web/fonts/inter.woff2"),
        "jetbrains-mono.woff2" => include_bytes!("../web/fonts/jetbrains-mono.woff2"),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (
        [
            (header::CONTENT_TYPE, "font/woff2"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        bytes,
    )
        .into_response()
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
    // An image is downscaled by the browser, then base64-encoded in one frame.
    ws.max_message_size(6 * 1024 * 1024)
        .max_frame_size(6 * 1024 * 1024)
        .on_upgrade(move |mut socket| async move {
            if let Err(e) = connection(&app, &mut socket).await {
                eprintln!("Session ended: {e}");
            }
        })
}

async fn send(socket: &mut WebSocket, frame: &Outbound) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(10),
        socket.send(Message::Text(serde_json::to_string(frame)?.into())),
    )
    .await??;
    Ok(())
}

async fn connection(app: &App, socket: &mut WebSocket) -> Result<()> {
    let room = app.kit.create_room(Default::default()).await?.id;
    let (out, mut outbox) = mpsc::channel(256);
    lock(&app.visitors).insert(room.as_str().to_owned(), Visitor { out: out.clone() });
    let mut line = Line::default();
    let mut tasks = JoinSet::new();
    let outcome = async {
        for (id, options) in [
            ("chat", AttachChannelOptions::default()),
            (
                // The voice's own words reach the chat, never the agent: it answers delegations alone.
                "voice",
                AttachChannelOptions {
                    direction: Some(ChannelDirection::Inbound),
                    visibility: Visibility::Transport,
                    ..Default::default()
                },
            ),
            (
                "assistant",
                AttachChannelOptions {
                    category: Some(ChannelCategory::Intelligence),
                    ..Default::default()
                },
            ),
        ] {
            app.kit.attach_channel(&room, &id.parse()?, options).await?;
        }
        let ready = Outbound::Ready {
            gateway: app.pod.clone(),
            room: room.as_str().to_owned(),
            mode: app.mode.clone(),
        };
        send(socket, &ready).await?;
        println!("{} · opened", crate::tag(Some(&room)));
        // The browser shows the worker pool and the room's holder as they change.
        let (mut ticker, mut shown, mut seen) = (
            tokio::time::interval(Duration::from_millis(1500)),
            None,
            Instant::now(),
        );
        loop {
            tokio::select! {
                frame = socket.recv() => {
                    let Some(frame) = frame else { break };
                    seen = Instant::now();
                    match frame? {
                        Message::Text(text) => {
                            let handled = match serde_json::from_str::<Inbound>(&text) {
                                Ok(frame) => handle(app, &room, &out, &mut line, &mut tasks, frame).await,
                                Err(error) => Err(error.into()),
                            };
                            match handled {
                                Ok(Some(reply)) => send(socket, &reply).await?,
                                Ok(None) => {}
                                Err(error) => {
                                    eprintln!("Room {room}: {error}");
                                    let code = error.downcast_ref::<Refusal>().map_or(Problem::BadFrame, |r| r.0);
                                    send(socket, &problem(code, &error.to_string())).await?;
                                }
                            }
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
                Some(frame) = outbox.recv() => send(socket, &frame).await?,
                _ = ticker.tick() => {
                    // A call talks over WebRTC, not this socket: it keeps the room open.
                    if line.peer.is_some() {
                        seen = Instant::now();
                    }
                    ensure!(seen.elapsed() < Duration::from_secs(600), "idle for ten minutes");
                    if let (Ok(pool), Ok(held)) = (workers(&app.kit).await, holder(&app.backend, &room).await) {
                        let frame = Some(Outbound::Pool { workers: pool, holder: held });
                        if frame != shown {
                            if let Some(frame) = &frame {
                                send(socket, frame).await?;
                            }
                            shown = frame;
                        }
                    }
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Some(peer) = line.peer.take() {
        peer.close().await;
    }
    // Nothing reads the outbox now: the tasks' last frames go nowhere.
    drop(outbox);
    // Let each call end its GPT-Live session, a session still opening
    // included, then drop pending turns.
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while line.sessions.join_next().await.is_some() {}
    })
    .await;
    line.sessions.shutdown().await;
    tasks.shutdown().await;
    lock(&app.visitors).remove(room.as_str());
    // Detach while the binding exists so the workers release room state and Redis forgets placement.
    let detached = app
        .kit
        .detach_channel(&room, &"assistant".parse()?, Default::default())
        .await;
    app.kit.close_room(&room, Default::default()).await?;
    app.kit.store().delete_room(&room).await?;
    detached?;
    println!("{} · closed", crate::tag(Some(&room)));
    outcome
}

/// Act on one frame from the browser. A reply goes straight to the socket:
/// the loop calling this is the one that drains the outbox, so it never
/// waits on it.
async fn handle(
    app: &App,
    room: &RoomId,
    out: &mpsc::Sender<Outbound>,
    line: &mut Line,
    tasks: &mut JoinSet<()>,
    frame: Inbound,
) -> Result<Option<Outbound>> {
    match frame {
        Inbound::Offer { sdp } => {
            // A call that ended on its own left its peer closed: it is over.
            if line
                .peer
                .as_ref()
                .is_some_and(|peer| peer.closed().now_or_never().is_some())
            {
                line.peer = None;
            }
            ensure!(
                line.peer.is_none(),
                Refusal(Problem::OneCall, "one call at a time")
            );
            let config = WebRtcConfig {
                bind_address: (env::var("POD_IP")?.parse::<std::net::IpAddr>()?, 0).into(),
                ..Default::default()
            };
            let (connection, answer) = WebRtcConnection::answer(sdp, config)
                .await
                .map_err(anyhow::Error::from_boxed)?;
            line.peer = Some(connection.clone());
            line.calls += 1;
            let number = line.calls;
            let (app, room, out) = (app.clone(), room.clone(), out.clone());
            line.sessions
                .spawn(async move { call(app, room, out, connection, number).await });
            Ok(Some(Outbound::Answer {
                sdp: answer,
                call: number,
            }))
        }
        Inbound::Hangup => {
            if let Some(peer) = line.peer.take() {
                peer.close().await;
            }
            Ok(None)
        }
        Inbound::Chat { text, image } => {
            let text = text.trim().to_owned();
            ensure!(
                text.len() <= 4000,
                Refusal(Problem::TooLong, "message too long")
            );
            let content: EventContent = match image {
                Some(data) => {
                    ensure!(
                        data.len() <= media::MAX_BYTES / 3 * 4 + 4,
                        Refusal(Problem::TooHeavy, "image too large")
                    );
                    let bytes = STANDARD.decode(data)?;
                    let mime = media::sniff(&bytes).ok_or(Refusal(
                        Problem::ImageType,
                        "send a PNG, JPEG, WebP or GIF image",
                    ))?;
                    let mut image = app.media.put(room, &bytes, mime).await?;
                    image.caption = Some(text).filter(|t| !t.is_empty());
                    EventContent::Media(image)
                }
                None => {
                    ensure!(!text.is_empty(), Refusal(Problem::Empty, "empty message"));
                    TextContent::new(&text).into()
                }
            };
            let said = match &content {
                EventContent::Media(image) => format!("photo ({})", image.mime_type),
                EventContent::Text(text) => format!("\"{}\"", crate::clip(&text.body, 80)),
                _ => "message".into(),
            };
            println!("{} · chat {said} → turn", crate::tag(Some(room)));
            let (app, room, out) = (app.clone(), room.clone(), out.clone());
            tasks.spawn(async move {
                let start = Instant::now();
                let mut outcome = placed(
                    &app.kit,
                    &app.backend,
                    &room,
                    turn(&app.kit, &room, content),
                )
                .await;
                if let Err(error) = &outcome
                    && error.is::<WorkerLost>()
                {
                    let _ = out.send(lost(&room, Via::Chat, error)).await;
                    // The user's message is in the room already: the agent
                    // answers it again, and the page shows that answer.
                    let replay = async {
                        let (answer, id) =
                            instruct(&app.kit, &room, Via::Replay, REPLAY.into()).await?;
                        let _ = out
                            .send(Outbound::Message {
                                who: Who::Agent,
                                text: answer,
                                image: None,
                            })
                            .await;
                        Ok(((), id))
                    };
                    outcome = placed(&app.kit, &app.backend, &room, replay).await;
                }
                let frame = match outcome {
                    Ok(((), served, moved)) => turn_frame(&room, Via::Chat, &served, moved, start),
                    Err(error) => {
                        eprintln!("{} · chat turn failed: {error:#}", crate::tag(Some(&room)));
                        problem(Problem::TurnFailed, "the turn failed")
                    }
                };
                let _ = out.send(frame).await;
            });
            Ok(None)
        }
    }
}

/// A frame the gateway refuses. The browser words the problem from its code,
/// in the page's language; the message is for logs and scripts.
#[derive(Debug)]
struct Refusal(Problem, &'static str);

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.1)
    }
}

impl std::error::Error for Refusal {}

fn problem(code: Problem, message: &str) -> Outbound {
    Outbound::Error {
        code,
        message: message.to_owned(),
    }
}

/// One chat message, answered on the worker Redis places the room on.
async fn turn(kit: &RoomKit, room: &RoomId, content: EventContent) -> Result<((), EventId)> {
    let result = kit
        .process_inbound(
            InboundMessage::new("chat".parse()?, "guest", content),
            ProcessInboundOptions {
                room_id: Some(room.clone()),
                ..Default::default()
            },
        )
        .await?;
    settled(result.blocked, result.error.as_ref())?;
    let id = result
        .event
        .ok_or_else(|| anyhow!("message not decided"))?
        .id;
    Ok(((), id))
}

/// The worker running a turn died: it never took the turn, or its heartbeat
/// went silent. The turn can run again on a live worker.
#[derive(Debug)]
struct WorkerLost(String);

impl std::fmt::Display for WorkerLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "worker lost: {}", self.0)
    }
}

impl std::error::Error for WorkerLost {}

fn settled(blocked: bool, error: Option<&roomkit::model::ErrorRecord>) -> Result<()> {
    match error {
        Some(error) if error.error_type == "TurnLinkError" => {
            bail!(WorkerLost(error.message.clone()))
        }
        Some(error) => bail!("{}: {}", error.error_type, error.message),
        None if blocked => bail!("the turn was blocked"),
        None => Ok(()),
    }
}

/// What the agent hears when a crash cost it a chat turn.
const REPLAY: &str = "The worker that was answering the user's last message crashed before it finished. Answer that message now.";

/// Tell the browser, and the pod's log, that a turn is replayed elsewhere.
fn lost(room: &RoomId, via: Via, error: &anyhow::Error) -> Outbound {
    println!(
        "{} · {via} turn lost with its worker ({}) → replaying on a live worker",
        crate::tag(Some(room)),
        crate::clip(&error.to_string(), 90)
    );
    Outbound::Lost { via }
}

/// A GPT-Live session lives as long as the browser's WebRTC call. Its frames
/// carry the call's number. A session is always ended, even one the call
/// outlived by a second while it opened.
async fn call(
    app: App,
    room: RoomId,
    out: mpsc::Sender<Outbound>,
    peer: Arc<WebRtcConnection>,
    number: u64,
) {
    let ended = Outbound::Voice {
        state: CallState::Ended,
        call: number,
    };
    let Ok(guest) = "guest".parse() else { return };
    let start = app.voice.start_session(
        room.clone(),
        guest,
        peer.clone(),
        StartSessionOptions::default(),
    );
    tokio::pin!(start);
    let started = tokio::select! {
        session = &mut start => session,
        () = peer.closed() => {
            if let Ok(Ok(session)) = tokio::time::timeout(Duration::from_secs(5), start).await {
                app.voice.end_session(&session).await;
            }
            let _ = out.send(ended).await;
            return;
        }
    };
    match started {
        Ok(session) => {
            println!("{} · voice call live", crate::tag(Some(&room)));
            let _ = out
                .send(Outbound::Voice {
                    state: CallState::Live,
                    call: number,
                })
                .await;
            peer.closed().await;
            app.voice.end_session(&session).await;
            println!("{} · voice call ended", crate::tag(Some(&room)));
        }
        Err(error) => {
            eprintln!("Room {room}: voice session failed: {error}");
            let _ = out
                .send(problem(
                    Problem::VoiceFailed,
                    "the voice session did not start",
                ))
                .await;
            peer.close().await;
        }
    }
    let _ = out.send(ended).await;
}
