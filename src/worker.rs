//! The agent that thinks. Any worker serves any room's turn: the gateway owns
//! the room and sends its recent events with each turn, images as references.
//! Chat messages and the voice agent's delegations both reach it as turns, so
//! the text and the voice share one mind, on whichever worker holds the room.
use crate::media::{self, Media};
use crate::tag;
use anyhow::Result;
use roomkit::{
    HookExecution, HookTrigger, RoomKitError, SendEventOptions, ToolCallEvent, TurnExecutor,
    TurnExecutorOptions,
    model::{EventType, RoomContext},
    turns::{HookOptions, TurnRegistry},
};
use roomkit_ai::{
    AiChannel, AiChannelOptions, AiGenerationEvent, AiResponseEvent, AiTool, DiscoverOptions,
    SkillRegistry, ToolError, ToolHandler, ToolResult,
};
use roomkit_providers_openai::{OpenAi, OpenAiApi, OpenAiConfig};
use roomkit_providers_redis::RedisTurnBackend;
use serde_json::{Value, json};
use std::{env, sync::Arc, time::Instant};

const PROMPT: &str = "You are the agent of a live conference demo about RoomKit on Kubernetes. \
You answer the chat and you think for a voice agent: an instruction holding a voice conversation comes from the voice agent, \
so answer it in one or two short sentences meant to be spoken, without lists or markdown, naming a pod only by the part after its last hyphen, such as p9rtm. \
Otherwise reply in the user's language in two or three short sentences. You can see the images the user sends. \
When the user asks for a picture, call generate_image with a vivid, detailed description, then say in one sentence what you drew. \
Never draw a picture the conversation already shows: a yes or an okay after a drawing confirms it, so say it is in the chat. \
When asked where you run or about your pod, call locate_agent and give the pod and how many workers share the load; name the node only when asked. \
When asked to change, switch or move pod or worker, call switch_pod and say which pod the conversation moves to. \
When asked how the demo, the platform, RoomKit or the Kubernetes setup works, activate the roomkit-platform skill before answering, \
once per conversation: once active, answer from it.";

/// What `locate_agent` and `switch_pod` need to know about this process.
#[derive(Clone)]
struct Pod {
    name: String,
    node: String,
    ip: String,
    model: String,
    started: Instant,
    backend: RedisTurnBackend,
}

impl Pod {
    /// The workers taking the agent's turns now: executor id and process, sorted.
    async fn pool(&self) -> Result<Vec<(String, Option<String>)>, ToolError> {
        let mut workers: Vec<_> = self
            .backend
            .executors()
            .await
            .map_err(failed)?
            .into_iter()
            .filter(|e| e.online && e.hosts.as_ref().is_some_and(|h| h.contains("assistant")))
            .map(|e| (e.executor_id, e.node))
            .collect();
        workers.sort();
        workers.dedup_by(|a, b| a.0 == b.0);
        Ok(workers)
    }

    async fn locate(&self) -> Result<String, ToolError> {
        let pool: Vec<String> = self.pool().await?.into_iter().map(|w| w.0).collect();
        let up = self.started.elapsed().as_secs();
        Ok(json!({
            "pod": self.name,
            "node": self.node,
            "pod_ip": self.ip,
            "up_for": if up < 120 { format!("{up} s") } else { format!("{} min", up / 60) },
            "model": self.model,
            "workers_in_pool": pool.len(),
            "pool": pool,
        })
        .to_string())
    }

    /// Point the room at another worker in the registry: roomkit places the
    /// room's next turn there, with the room's history, as it would after a failure.
    async fn switch(&self, wanted: Option<&str>) -> Result<String, ToolError> {
        let room = roomkit_ai::current_tool_room_id()
            .ok_or_else(|| ToolError::Failed("no room for this turn".into()))?;
        let pool = self.pool().await?;
        let others: Vec<_> = pool.iter().filter(|(id, _)| *id != self.name).collect();
        let target = wanted
            .and_then(|w| others.iter().find(|(id, _)| id == w || id.ends_with(w)))
            .or_else(|| others.iter().find(|(id, _)| *id > self.name))
            .or_else(|| others.first())
            .copied();
        let Some((to, Some(node))) = target else {
            return Ok(json!({
                "moved": false,
                "pod": self.name,
                "reason": "This worker is alone in the pool. Add replicas: ./demo kube scale deployment/worker --replicas=3",
            })
            .to_string());
        };
        self.backend
            .registry()
            .hold("assistant", room.as_str(), &format!("{node}:{to}"))
            .await
            .map_err(failed)?;
        Ok(json!({
            "moved": true,
            "from": self.name,
            "to": to,
            "workers_in_pool": pool.len(),
            "note": "This turn ends here; the conversation's next turn runs on the new pod, with the full history.",
        })
        .to_string())
    }
}

/// Each turn leaves a trace in the pod's log: what started it, every tool
/// it called with its result, and how long the model took. `./demo logs`
/// follows these lines live.
fn trace(executor: &TurnExecutor, model: String) -> Result<()> {
    let observer = |name: &str| HookOptions {
        name: name.into(),
        execution: HookExecution::Async,
        ..Default::default()
    };
    executor.hook(
        HookTrigger::BeforeAiGeneration,
        |event: AiGenerationEvent, _: RoomContext| {
            // An instruction says why it runs; a message is a chat turn.
            let via = event
                .trigger
                .as_ref()
                .filter(|e| e.r#type == EventType::Instruction)
                .map_or("chat", |e| {
                    e.metadata
                        .get("via")
                        .and_then(|v| v.as_str())
                        .unwrap_or("voice")
                })
                .to_owned();
            println!("{} · {via} turn started", tag(event.room_id.as_ref()));
            async {}
        },
        observer("trace-turn"),
    )?;
    executor.hook(
        HookTrigger::OnToolCall,
        |event: ToolCallEvent, _: RoomContext| {
            let arguments = if event.arguments.is_empty() {
                String::new()
            } else {
                format!(
                    " {}",
                    crate::clip(&Value::Object(event.arguments.clone()).to_string(), 70)
                )
            };
            let outcome = match (&event.result, &event.error_detail) {
                (_, Some(error)) if event.is_error => {
                    format!("failed: {}", crate::clip(error, 100))
                }
                (Some(Value::String(text)), _) => crate::clip(text, 110),
                (Some(value), _) => crate::clip(&value.to_string(), 110),
                (None, _) => "no result".into(),
            };
            println!(
                "{} · tool {}{} → {outcome}",
                tag(event.room_id.as_ref()),
                event.name,
                arguments
            );
            async {}
        },
        observer("trace-tool"),
    )?;
    executor.hook(
        HookTrigger::OnAiResponse,
        move |event: AiResponseEvent, _: RoomContext| {
            let tokens = ["input_tokens", "output_tokens"]
                .map(|key| event.usage.get(key).and_then(Value::as_u64).unwrap_or(0));
            println!(
                "{} · {model} answered in {:.1} s · {} tool call(s) · {} tokens in, {} out",
                tag(event.room_id.as_ref()),
                event.latency_ms as f64 / 1000.0,
                event.tool_calls_count,
                tokens[0],
                tokens[1]
            );
            async {}
        },
        observer("trace-answer"),
    )?;
    Ok(())
}

fn failed(error: impl std::fmt::Display) -> ToolError {
    ToolError::Failed(error.to_string())
}

fn tool(name: &str, description: &str, parameters: Value) -> Result<AiTool> {
    let mut tool = AiTool::new(name, description)?;
    tool.parameters = parameters;
    Ok(tool)
}

pub async fn run(backend: RedisTurnBackend) -> Result<()> {
    let id = env::var("HOSTNAME")?;
    let media = Media::connect().await?;
    let model = env::var("REASONING_MODEL").unwrap_or_else(|_| "gpt-6.1-terra".into());
    let mut config = OpenAiConfig::new(env::var("OPENAI_API_KEY")?, model.clone());
    config.base_url = env::var("OPENAI_BASE_URL").ok();
    // GPT-6.1 Terra calls tools through the Responses API only.
    config.api = OpenAiApi::Responses;
    // Less thinking, a faster answer: the voice waits on every call.
    config.reasoning_effort = env::var("REASONING_EFFORT").ok().filter(|e| !e.is_empty());
    let provider = OpenAi::new(config)?;
    let skills = SkillRegistry::default();
    let directory = env::var("SKILLS_DIR").unwrap_or_else(|_| "skills".into());
    let found = skills.discover(&[directory.as_str()], DiscoverOptions::default())?;
    let pod = Pod {
        name: id.clone(),
        node: env::var("NODE_NAME").unwrap_or_else(|_| "local".into()),
        ip: env::var("POD_IP").unwrap_or_else(|_| "127.0.0.1".into()),
        model: model.clone(),
        started: Instant::now(),
        backend: backend.clone(),
    };
    let images = media.clone();
    let handler = ToolHandler::new(move |name, arguments| {
        let (pod, images) = (pod.clone(), images.clone());
        async move {
            match name.as_str() {
                "locate_agent" => pod.locate().await.map(ToolResult::Text),
                "switch_pod" => pod
                    .switch(
                        arguments
                            .get("pod")
                            .and_then(Value::as_str)
                            .filter(|p| !p.is_empty()),
                    )
                    .await
                    .map(ToolResult::Text),
                media::DRAW => {
                    let prompt = media::prompt_of(&arguments)
                        .ok_or_else(|| ToolError::Refused("prompt is required".into()))?;
                    let (host, room) = roomkit::current_turn_host()
                        .zip(roomkit_ai::current_tool_room_id())
                        .ok_or_else(|| ToolError::Failed("no room for this turn".into()))?;
                    let image = images.draw(&room, &prompt).await.map_err(failed)?;
                    // The worker does not own the room: the gateway commits and delivers the event.
                    let channel = "assistant".parse().map_err(failed)?;
                    host.send_event(&room, &channel, image, SendEventOptions::default())
                        .await
                        .map_err(failed)?;
                    Ok(ToolResult::Text(format!(
                        "The image is now shown in the chat. It was drawn by worker {}.",
                        pod.name
                    )))
                }
                _ => Err(ToolError::unserved(name)),
            }
        }
    });
    let agent_options = AiChannelOptions {
        tools: vec![
            tool(
                "locate_agent",
                "Describe the Kubernetes pod executing this turn: pod, node, IP, uptime, model, and the worker pool.",
                json!({"type":"object","properties":{},"additionalProperties":false}),
            )?
            .into(),
            tool(
                "switch_pod",
                "Move this conversation to another worker pod: its next turn runs there, with the full history.",
                json!({"type":"object","properties":{"pod":{"type":"string","description":"The worker pod to move to, when the user names one. Leave empty for the next pod in the pool."}},"additionalProperties":false}),
            )?
            .into(),
            media::draw_tool()?.into(),
        ],
        tool_handler: Some(handler),
        system_prompt: Some(PROMPT.into()),
        image_resolver: Some(Arc::new(media)),
        skills: Some(skills),
        serialize_room_turns: true,
        ..Default::default()
    };
    let executor = TurnExecutor::new(
        move |channel| {
            let agent = AiChannel::new(channel, provider.clone(), agent_options.clone());
            async move {
                agent
                    .map(Some)
                    .map_err(|e| RoomKitError::Value(e.to_string()))
            }
        },
        TurnExecutorOptions {
            executor_id: Some(id.clone()),
            hosts: Some(["assistant".into()].into()),
            ..Default::default()
        },
    )?;
    trace(&executor, model.clone())?;
    backend.serve(executor.clone()).await?;
    println!("{id} serving turns · model {model} · {found} skill(s) from {directory}");
    let listener = tokio::net::TcpListener::bind(crate::address("READY_PORT", 8081)).await?;
    let state = Arc::new((backend.clone(), id));
    let ready = axum::routing::get(move || {
        let state = state.clone();
        async move {
            match state.0.executors().await {
                Ok(list) if list.iter().any(|e| e.online && e.executor_id == state.1) => {
                    axum::http::StatusCode::OK
                }
                _ => axum::http::StatusCode::SERVICE_UNAVAILABLE,
            }
        }
    });
    axum::serve(listener, axum::Router::new().route("/ready", ready))
        .with_graceful_shutdown(crate::shutdown())
        .await?;
    backend.close().await?;
    executor.close().await;
    Ok(())
}
