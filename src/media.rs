//! Images shared by every pod. Their bytes live in Redis for an hour and room
//! events carry only a `media://<id>` reference, so a turn request never
//! moves an image between pods.
use anyhow::{Context, Result, anyhow, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use redis::{AsyncCommands, aio::ConnectionManager};
use roomkit::model::{MediaContent, RoomId};
use roomkit_ai::{
    AiTool, ImageResolver,
    image::{GenerateOptions, ImageProvider},
};
use roomkit_core::rules::transcript::Image;
use roomkit_providers_openai::{OpenAiImage, OpenAiImageConfig};
use serde_json::{Value, json};
use std::{env, future::Future, pin::Pin, sync::Arc};

pub const SCHEME: &str = "media://";
/// Largest image a visitor may send, after the browser has downscaled it.
pub const MAX_BYTES: usize = 4 * 1024 * 1024;
const TTL_SECONDS: i64 = 3600;
pub const DRAW: &str = "generate_image";
const DRAW_DESCRIPTION: &str = "Draw an image from a detailed visual description and show it to the user in the chat. Use it whenever the user asks for a picture, drawing, illustration or photo.";

#[derive(Clone)]
pub struct Media {
    redis: ConnectionManager,
    images: Arc<OpenAiImage>,
}

impl Media {
    pub async fn connect() -> Result<Self> {
        let client = redis::Client::open(env::var("REDIS_URL")?)?;
        let redis = ConnectionManager::new(client).await?;
        let mut config = OpenAiImageConfig::new(
            env::var("OPENAI_API_KEY")?,
            env::var("IMAGE_MODEL").unwrap_or_else(|_| "gpt-image-2.6-flare".into()),
        );
        config.base_url = env::var("OPENAI_BASE_URL").ok();
        config.quality = Some(env::var("IMAGE_QUALITY").unwrap_or_else(|_| "medium".into()));
        config.output_format = Some("jpeg".into());
        Ok(Self {
            redis,
            images: Arc::new(OpenAiImage::new(config)?),
        })
    }

    fn key(id: &str) -> String {
        format!("roomkit:cncf:media:{id}")
    }

    /// Store an image for `room` and return its room reference.
    pub async fn put(&self, room: &RoomId, bytes: &[u8], mime: &str) -> Result<MediaContent> {
        ensure!(bytes.len() <= MAX_BYTES, "image larger than 4 MiB");
        let id = uuid::Uuid::new_v4().to_string();
        let key = Self::key(&id);
        let mut redis = self.redis.clone();
        redis::pipe()
            .hset(&key, "mime", mime)
            .hset(&key, "room", room.as_str())
            .hset(&key, "data", bytes)
            .expire(&key, TTL_SECONDS)
            .query_async::<()>(&mut redis)
            .await?;
        Ok(MediaContent::new(format!("{SCHEME}{id}"), mime)?)
    }

    /// The image's type, room and bytes, while it lives.
    pub async fn get(&self, id: &str) -> Result<Option<(String, String, Vec<u8>)>> {
        uuid::Uuid::parse_str(id)?;
        let mut redis = self.redis.clone();
        let (mime, room, data): (Option<String>, Option<String>, Option<Vec<u8>>) = redis
            .hmget(Self::key(id), &["mime", "room", "data"])
            .await?;
        Ok(mime.zip(room).zip(data).map(|((m, r), d)| (m, r, d)))
    }

    /// Draw `prompt` and store the image for `room`.
    pub async fn draw(&self, room: &RoomId, prompt: &str) -> Result<MediaContent> {
        let image = self
            .images
            .generate(prompt, GenerateOptions::default())
            .await
            .map_err(|e| anyhow!("image generation failed: {e}"))?
            .into_iter()
            .next()
            .context("the image model returned no image")?;
        let payload = image
            .data
            .split_once(";base64,")
            .context("image is not base64")?
            .1;
        let mut media = self
            .put(room, &STANDARD.decode(payload)?, &image.mime_type)
            .await?;
        media.caption = Some(prompt.chars().take(300).collect());
        Ok(media)
    }
}

/// The type of an image the browser sent, read from its first bytes.
pub fn sniff(bytes: &[u8]) -> Option<&'static str> {
    match bytes {
        [0x89, b'P', b'N', b'G', ..] => Some("image/png"),
        [0xff, 0xd8, 0xff, ..] => Some("image/jpeg"),
        [
            b'R',
            b'I',
            b'F',
            b'F',
            _,
            _,
            _,
            _,
            b'W',
            b'E',
            b'B',
            b'P',
            ..,
        ] => Some("image/webp"),
        [b'G', b'I', b'F', b'8', ..] => Some("image/gif"),
        _ => None,
    }
}

/// The image a worker shows the model, read from Redis at each turn.
impl ImageResolver for Media {
    fn resolve<'a>(
        &'a self,
        image: &'a Image,
        room: &'a RoomId,
    ) -> Pin<Box<dyn Future<Output = Option<Image>> + Send + 'a>> {
        Box::pin(async move {
            let id = image.url().strip_prefix(SCHEME)?;
            let (mime, owner, data) = self.get(id).await.ok().flatten()?;
            (owner == room.as_str()).then_some(())?;
            Image::from_bytes(&data, &mime)
        })
    }
}

pub fn draw_tool() -> Result<AiTool> {
    let mut tool = AiTool::new(DRAW, DRAW_DESCRIPTION)?;
    tool.parameters = json!({"type":"object","properties":{"prompt":{"type":"string","description":"What the image shows, its style and its framing."}},"required":["prompt"],"additionalProperties":false});
    Ok(tool)
}

pub fn prompt_of(arguments: &serde_json::Map<String, Value>) -> Option<String> {
    arguments
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(|p| p.chars().take(2000).collect())
}
