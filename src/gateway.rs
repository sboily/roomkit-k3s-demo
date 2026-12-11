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
    net::IpAddr,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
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

/// What the agent hears when a crash cost it a chat turn.
const REPLAY: &str = "The worker that was answering the user's last message crashed before it finished. Answer that message now.";

/// Where each visitor's browser reads, by room. A visit enters and leaves;
/// the room's hook and the voice's turns look it up.
#[derive(Clone, Default)]
struct Visitors(Arc<Mutex<HashMap<String, mpsc::Sender<Outbound>>>>);

impl Visitors {
    fn map(&self) -> MutexGuard<'_, HashMap<String, mpsc::Sender<Outbound>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn enter(&self, room: &RoomId, out: mpsc::Sender<Outbound>) {
        self.map().insert(room.as_str().to_owned(), out);
    }

    fn leave(&self, room: &RoomId) {
        self.map().remove(room.as_str());
    }

    fn outbox(&self, room: &RoomId) -> Option<mpsc::Sender<Outbound>> {
        self.map().get(room.as_str()).cloned()
    }
}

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
    let visitors = Visitors::default();
    let (kit, voice) = kit(&backend, &visitors)?;
    let app = App {
        kit: kit.clone(),
        backend,
        voice,
        media: Media::connect().await?,
        visitors,
        pod: env::var("HOSTNAME")?,
        relay: relay()?,
        mode: env::var("DEMO_MODE").unwrap_or_else(|_| "openai".into()),
    };
    axum::serve(
        tokio::net::TcpListener::bind(crate::address("PORT", 8080)).await?,
        routes(app),
    )
    .with_graceful_shutdown(crate::shutdown())
    .await?;
    kit.close().await?;
    Ok(())
}

/// The gateway's kit: the chat, the voice, and the agent whose turns run
/// on the workers. What the room says reaches the visitors' browsers.
fn kit(backend: &RedisTurnBackend, visitors: &Visitors) -> Result<(RoomKit, RealtimeVoiceChannel)> {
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
    Ok((kit, voice))
}

/// The TURN relay the browser's calls go through, when the cluster runs one.
fn relay() -> Result<Value> {
    let Ok(url) = env::var("TURN_URL") else {
        return Ok(json!({}));
    };
    Ok(
        json!({"iceServers":[{"urls":url,"username":"roomkit","credential":env::var("TURN_PASSWORD")?}],"iceTransportPolicy":"relay"}),
    )
}

fn routes(app: App) -> Router {
    Router::new()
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
        .route("/ready", get(ready))
        .route("/config", get(config))
        .route("/fonts/{name}", get(font))
        .route("/media/{id}", get(image))
        .route("/ws", get(upgrade))
        .with_state(app)
}

/// Ready while a worker takes the agent's turns.
async fn ready(State(app): State<App>) -> StatusCode {
    match workers(&app.kit).await {
        Ok(pool) if !pool.is_empty() => StatusCode::OK,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}

async fn config(State(app): State<App>) -> impl IntoResponse {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"mode":app.mode,"rtc":app.relay})),
    )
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
            println!(
                "{} · voice delegation \"{}\" → turn",
                crate::tag(Some(&room)),
                asked(&request)
            );
            let options = RenderTranscriptRequestOptions {
                instruction: VOICE_INSTRUCTION.into(),
            };
            let words = render_transcript_request(&request.transcript, request.first, &options);
            let out = self.visitors.outbox(&room);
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
            let outcome = replayed(
                &room,
                Via::Voice,
                out.as_ref(),
                ask(Via::Voice),
                ask(Via::Replay),
            )
            .await;
            let frame = ended(&room, Via::Voice, start, &outcome);
            if let Some(out) = &out {
                let _ = out.send(frame).await;
            }
            outcome
                .map(|(text, ..)| ReasoningOutput {
                    text,
                    spoken: true,
                    is_final: true,
                })
                .map_err(|error| ChannelError::from(error.to_string()))
        }))
    }
}

/// The user's last words in a delegation, for the pod's log.
fn asked(request: &ReasoningRequest) -> String {
    request
        .transcript
        .iter()
        .rev()
        .find(|line| line.role == TranscriptionRole::User)
        .map_or_else(String::new, |line| crate::clip(&line.text, 80))
}

/// A turn whose worker died runs once more, on a live worker: the page
/// hears that the turn was lost, then gets the replay's outcome.
async fn replayed<T>(
    room: &RoomId,
    via: Via,
    out: Option<&mpsc::Sender<Outbound>>,
    turn: impl Future<Output = Result<T>>,
    replay: impl Future<Output = Result<T>>,
) -> Result<T> {
    match turn.await {
        Err(error) if error.is::<WorkerLost>() => {
            let frame = lost(room, via, &error);
            if let Some(out) = out {
                let _ = out.send(frame).await;
            }
            replay.await
        }
        outcome => outcome,
    }
}

/// Hand a message to the room and wait for its turn: the message's id, and
/// the answers the turn returned.
async fn decided(
    kit: &RoomKit,
    room: &RoomId,
    message: InboundMessage,
) -> Result<(EventId, Vec<RoomEvent>)> {
    let options = ProcessInboundOptions {
        room_id: Some(room.clone()),
        ..Default::default()
    };
    let result = kit.process_inbound(message, options).await?;
    settled(result.blocked, result.error.as_ref())?;
    let event = result
        .event
        .ok_or_else(|| anyhow!("the room did not decide the message"))?;
    Ok((event.id, result.response_events))
}

/// One chat message, answered on the worker Redis places the room on.
async fn turn(kit: &RoomKit, room: &RoomId, content: EventContent) -> Result<((), EventId)> {
    let message = InboundMessage::new("chat".parse()?, "guest", content);
    let (id, _) = decided(kit, room, message).await?;
    Ok(((), id))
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
    let (id, mut events) = decided(kit, room, message).await?;
    // The turn's answers, else the room's latest events.
    if !events.iter().any(|e| e.responds_to.as_ref() == Some(&id)) {
        events = recent(kit, room).await?;
    }
    Ok((answer_of(&events, &id)?, id))
}

/// The agent's answer to `id`, in words: its messages' text, or, when it
/// only drew, where the picture is.
fn answer_of(events: &[RoomEvent], id: &EventId) -> Result<String> {
    let answers: Vec<&RoomEvent> = events
        .iter()
        .filter(|e| e.responds_to.as_ref() == Some(id) && e.r#type == EventType::Message)
        .collect();
    let answer = answers
        .iter()
        .filter_map(|e| words_of(&e.content))
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if answer.is_empty()
        && answers
            .iter()
            .any(|e| matches!(e.content, EventContent::Media(_)))
    {
        return Ok("The picture is in the chat.".into());
    }
    ensure!(!answer.is_empty(), "the agent gave no answer");
    Ok(answer)
}

fn words_of(content: &EventContent) -> Option<&str> {
    match content {
        EventContent::Text(text) => Some(text.body.trim()),
        EventContent::Media(image) => image.caption.as_deref().map(str::trim),
        _ => None,
    }
}

/// The room's latest events, oldest first.
async fn recent(kit: &RoomKit, room: &RoomId) -> Result<Vec<RoomEvent>> {
    let options = ListEventsOptions {
        limit: 100,
        newest_first: true,
        ..Default::default()
    };
    let mut events = kit.store().list_events(room, options).await?;
    events.reverse();
    Ok(events)
}

/// The worker that answered `id`: roomkit stamps the turn's last message
/// with the executor that ran it.
async fn executor_of(kit: &RoomKit, room: &RoomId, id: &EventId) -> Result<Option<String>> {
    Ok(recent(kit, room)
        .await?
        .into_iter()
        .rev()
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
        .filter(crate::takes_turns)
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

/// What a finished turn tells the page, and the pod's log: the worker that
/// served it and the one the room moves to, or that it failed.
fn ended<T>(
    room: &RoomId,
    via: Via,
    start: Instant,
    outcome: &Result<(T, String, Option<String>)>,
) -> Outbound {
    let tag = crate::tag(Some(room));
    let (served, moved) = match outcome {
        Ok((_, served, moved)) => (served, moved),
        Err(error) => {
            eprintln!("{tag} · {via} turn failed: {error:#}");
            return match via {
                Via::Voice => problem(Problem::VoiceTurnFailed, "the voice turn failed"),
                _ => problem(Problem::TurnFailed, "the turn failed"),
            };
        }
    };
    let ms = start.elapsed().as_millis() as u64;
    println!("{tag} · {via} turn served by {served} in {ms} ms");
    if let Some(next) = moved {
        println!("{tag} · room now held by {next}");
    }
    Outbound::Turn {
        via,
        worker: served.clone(),
        moved: moved.clone(),
        ms,
    }
}

/// The room's messages reach the visitor's browser: what they wrote and what
/// the agent answered. Spoken words reach it over the call's data channel
/// instead, in the order they were said.
fn forward(visitors: &Visitors, event: &RoomEvent) {
    if let Some(frame) = frame_of(event)
        && let Some(out) = visitors.outbox(&event.room_id)
    {
        let _ = out.try_send(frame);
    }
}

/// The frame a room event makes for the page, if the page shows it.
fn frame_of(event: &RoomEvent) -> Option<Outbound> {
    match (&event.r#type, &event.content) {
        (EventType::ToolCallStart, EventContent::ToolCall(tool)) => Some(Outbound::Tool {
            name: tool.tool_name.clone(),
        }),
        (EventType::Message, _) => message_of(event),
        _ => None,
    }
}

fn message_of(event: &RoomEvent) -> Option<Outbound> {
    let who = match event.source.channel_id.as_str() {
        "chat" => Who::You,
        // The agent's answer to a voice delegation is spoken by GPT-Live, whose words the call shows.
        "assistant" if spoken(event) => return None,
        "assistant" => Who::Agent,
        _ => return None,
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
        _ => return None,
    };
    Some(Outbound::Message { who, text, image })
}

/// Whether the agent wrote this answer for the voice to speak.
fn spoken(event: &RoomEvent) -> bool {
    event.metadata.contains_key("instruction") && matches!(event.content, EventContent::Text(_))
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

/// A visitor's stay, from the socket's opening to its end. The room goes
/// with them, even when it failed to open.
async fn connection(app: &App, socket: &mut WebSocket) -> Result<()> {
    let room = app.kit.create_room(Default::default()).await?.id;
    let (out, mut outbox) = mpsc::channel(256);
    app.visitors.enter(&room, out.clone());
    let mut visit = Visit {
        app: app.clone(),
        room,
        out,
        line: Line::default(),
        turns: JoinSet::new(),
    };
    let outcome = visit.serve(socket, &mut outbox).await;
    // Nothing reads the outbox now: the tasks' last frames go nowhere.
    drop(outbox);
    visit.leave().await?;
    outcome
}

/// A visitor on this gateway: their room, the queue to their browser,
/// their voice line and their chat turns in flight.
struct Visit {
    app: App,
    room: RoomId,
    out: mpsc::Sender<Outbound>,
    line: Line,
    turns: JoinSet<()>,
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

impl Line {
    async fn hang_up(&mut self) {
        if let Some(peer) = self.peer.take() {
            peer.close().await;
        }
    }

    /// Hang up, then let each call end its GPT-Live session, a session
    /// still opening included.
    async fn end(&mut self) {
        self.hang_up().await;
        let _ = tokio::time::timeout(Duration::from_secs(10), async {
            while self.sessions.join_next().await.is_some() {}
        })
        .await;
        self.sessions.shutdown().await;
    }
}

impl Visit {
    /// Open the room to the browser, then serve it until the socket closes
    /// or stays idle for ten minutes. The browser shows the worker pool and
    /// the room's holder as they change.
    async fn serve(
        &mut self,
        socket: &mut WebSocket,
        outbox: &mut mpsc::Receiver<Outbound>,
    ) -> Result<()> {
        self.open(socket).await?;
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
                            if let Some(reply) = self.reply(&text).await {
                                send(socket, &reply).await?;
                            }
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
                Some(frame) = outbox.recv() => send(socket, &frame).await?,
                _ = ticker.tick() => {
                    // A call talks over WebRTC, not this socket: it keeps the room open.
                    if self.line.peer.is_some() {
                        seen = Instant::now();
                    }
                    ensure!(seen.elapsed() < Duration::from_secs(600), "idle for ten minutes");
                    if let Some(frame) = self.pool().await && Some(&frame) != shown.as_ref() {
                        send(socket, &frame).await?;
                        shown = Some(frame);
                    }
                }
            }
        }
        Ok(())
    }

    /// Bind the room's channels, then tell the browser it is open.
    async fn open(&self, socket: &mut WebSocket) -> Result<()> {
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
            self.app
                .kit
                .attach_channel(&self.room, &id.parse()?, options)
                .await?;
        }
        let ready = Outbound::Ready {
            gateway: self.app.pod.clone(),
            room: self.room.as_str().to_owned(),
            mode: self.app.mode.clone(),
        };
        send(socket, &ready).await?;
        println!("{} · opened", crate::tag(Some(&self.room)));
        Ok(())
    }

    /// The worker pool and the room's holder, when both can be read.
    async fn pool(&self) -> Option<Outbound> {
        let workers = workers(&self.app.kit).await.ok()?;
        let holder = holder(&self.app.backend, &self.room).await.ok()?;
        Some(Outbound::Pool { workers, holder })
    }

    /// Act on one text frame from the browser: its reply, or the problem it
    /// raised. A reply goes straight to the socket: the loop calling this is
    /// the one that drains the outbox, so it never waits on it.
    async fn reply(&mut self, text: &str) -> Option<Outbound> {
        let handled = match serde_json::from_str::<Inbound>(text) {
            Ok(frame) => self.handle(frame).await,
            Err(error) => Err(error.into()),
        };
        handled.unwrap_or_else(|error| {
            eprintln!("Room {}: {error}", self.room);
            let code = error
                .downcast_ref::<Refusal>()
                .map_or(Problem::BadFrame, |r| r.0);
            Some(problem(code, &error.to_string()))
        })
    }

    async fn handle(&mut self, frame: Inbound) -> Result<Option<Outbound>> {
        match frame {
            Inbound::Offer { sdp } => self.offer(sdp).await.map(Some),
            Inbound::Hangup => {
                self.line.hang_up().await;
                Ok(None)
            }
            Inbound::Chat { text, image } => {
                self.chat(text, image).await?;
                Ok(None)
            }
        }
    }

    /// Answer a call's offer, one call at a time. The call's GPT-Live
    /// session runs beside the socket until the peer closes.
    async fn offer(&mut self, sdp: String) -> Result<Outbound> {
        let line = &mut self.line;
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
            bind_address: (env::var("POD_IP")?.parse::<IpAddr>()?, 0).into(),
            ..Default::default()
        };
        let (connection, answer) = WebRtcConnection::answer(sdp, config)
            .await
            .map_err(anyhow::Error::from_boxed)?;
        line.peer = Some(connection.clone());
        line.calls += 1;
        let number = line.calls;
        let (app, room, out) = (self.app.clone(), self.room.clone(), self.out.clone());
        line.sessions
            .spawn(async move { call(app, room, out, connection, number).await });
        Ok(Outbound::Answer {
            sdp: answer,
            call: number,
        })
    }

    /// A chat message becomes a turn of the room's agent, run beside the socket.
    async fn chat(&mut self, text: String, image: Option<String>) -> Result<()> {
        let content = content_of(&self.app.media, &self.room, text, image).await?;
        println!(
            "{} · chat {} → turn",
            crate::tag(Some(&self.room)),
            said(&content)
        );
        let (app, room, out) = (self.app.clone(), self.room.clone(), self.out.clone());
        self.turns
            .spawn(async move { chat_turn(app, room, out, content).await });
        Ok(())
    }

    /// The visitor left: their calls end, their turns in flight stop, and
    /// the room goes.
    async fn leave(mut self) -> Result<()> {
        self.line.end().await;
        self.turns.shutdown().await;
        let (kit, room) = (&self.app.kit, &self.room);
        self.app.visitors.leave(room);
        // Detach while the binding exists so the workers release room state and Redis forgets placement.
        let detached = kit
            .detach_channel(room, &"assistant".parse()?, Default::default())
            .await;
        kit.close_room(room, Default::default()).await?;
        kit.store().delete_room(room).await?;
        detached?;
        println!("{} · closed", crate::tag(Some(room)));
        Ok(())
    }
}

/// What the visitor wrote, checked: a text, or a picture with its caption.
async fn content_of(
    media: &Media,
    room: &RoomId,
    text: String,
    image: Option<String>,
) -> Result<EventContent> {
    let text = text.trim().to_owned();
    ensure!(
        text.len() <= 4000,
        Refusal(Problem::TooLong, "message too long")
    );
    let Some(data) = image else {
        ensure!(!text.is_empty(), Refusal(Problem::Empty, "empty message"));
        return Ok(TextContent::new(&text).into());
    };
    ensure!(
        data.len() <= media::MAX_BYTES / 3 * 4 + 4,
        Refusal(Problem::TooHeavy, "image too large")
    );
    let bytes = STANDARD.decode(data)?;
    let mime = media::sniff(&bytes).ok_or(Refusal(
        Problem::ImageType,
        "send a PNG, JPEG, WebP or GIF image",
    ))?;
    let mut image = media.put(room, &bytes, mime).await?;
    image.caption = Some(text).filter(|t| !t.is_empty());
    Ok(EventContent::Media(image))
}

/// How the pod's log names a chat message.
fn said(content: &EventContent) -> String {
    match content {
        EventContent::Media(image) => format!("photo ({})", image.mime_type),
        EventContent::Text(text) => format!("\"{}\"", crate::clip(&text.body, 80)),
        _ => "message".into(),
    }
}

/// A chat turn, on the worker holding the room. When that worker dies, the
/// user's message is in the room already: the agent answers it again, and
/// the page shows that answer.
async fn chat_turn(app: App, room: RoomId, out: mpsc::Sender<Outbound>, content: EventContent) {
    let start = Instant::now();
    let first = placed(
        &app.kit,
        &app.backend,
        &room,
        turn(&app.kit, &room, content),
    );
    let replay = async {
        let (text, id) = instruct(&app.kit, &room, Via::Replay, REPLAY.into()).await?;
        let _ = out
            .send(Outbound::Message {
                who: Who::Agent,
                text,
                image: None,
            })
            .await;
        Ok(((), id))
    };
    let again = placed(&app.kit, &app.backend, &room, replay);
    let outcome = replayed(&room, Via::Chat, Some(&out), first, again).await;
    let _ = out.send(ended(&room, Via::Chat, start, &outcome)).await;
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
