use anyhow::Result;
use roomkit::{RoomKitError, TurnExecutor, TurnExecutorOptions};
use roomkit_ai::{AiChannel, AiChannelOptions, AiTool, ToolError, ToolHandler, ToolResult};
use roomkit_providers_openai::{OpenAi, OpenAiConfig};
use roomkit_providers_redis::RedisTurnBackend;
use serde_json::json;
use std::{env, sync::Arc};

pub async fn run(backend: RedisTurnBackend) -> Result<()> {
    let id = env::var("HOSTNAME")?;
    let mut config = OpenAiConfig::new(
        env::var("OPENAI_API_KEY")?,
        env::var("CHAT_MODEL").unwrap_or_else(|_| "gpt-5.4-mini".into()),
    );
    config.base_url = env::var("OPENAI_BASE_URL").ok();
    let provider = OpenAi::new(config)?;
    let mut tool = AiTool::new(
        "locate_agent",
        "Return the Kubernetes pod executing this turn.",
    )?;
    tool.parameters = json!({"type":"object","properties":{},"additionalProperties":false});
    let hostname = id.clone();
    let handler = ToolHandler::new(move |name, _| {
        let pod = hostname.clone();
        async move {
            if name != "locate_agent" {
                return Err(ToolError::unserved(name));
            }
            Ok(ToolResult::Text(pod))
        }
    });
    let agent_options = AiChannelOptions {
        tools: vec![tool.into()],
        tool_handler: Some(handler),
        system_prompt: Some("You are a concise conference assistant. When asked where you are running, call locate_agent and include its exact result in your answer. Reply in the user's language.".into()),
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
    backend.serve(executor.clone()).await?;
    println!("Serving turns as {id}");
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8081").await?;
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
