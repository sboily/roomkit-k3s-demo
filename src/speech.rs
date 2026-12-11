use anyhow::{Result, anyhow, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use reqwest::{Client, multipart};
use roomkit::{
    model::RoomId,
    voice::{AudioChunk, VoiceAudio, VoiceBackend, VoiceSession},
};
use roomkit_providers_webrtc::{WebRtcConfig, WebRtcConnection, WebRtcVoiceBackend};
use serde_json::{Value, json};
use std::{
    env,
    sync::{Arc, Mutex},
    time::Duration,
};

const MAX_PCM: usize = 48_000 * 2 * 20;

pub fn encode_wav(pcm: &[u8], rate: u32) -> Vec<u8> {
    let size = pcm.len() as u32;
    let mut wav = Vec::with_capacity(44 + pcm.len());
    wav.extend(b"RIFF");
    wav.extend((36 + size).to_le_bytes());
    wav.extend(b"WAVEfmt ");
    wav.extend(16u32.to_le_bytes());
    wav.extend(1u16.to_le_bytes());
    wav.extend(1u16.to_le_bytes());
    wav.extend(rate.to_le_bytes());
    wav.extend((rate * 2).to_le_bytes());
    wav.extend(2u16.to_le_bytes());
    wav.extend(16u16.to_le_bytes());
    wav.extend(b"data");
    wav.extend(size.to_le_bytes());
    wav.extend(pcm);
    wav
}

#[derive(Clone)]
pub struct Speech {
    http: Client,
    base: String,
    key: String,
}

impl Speech {
    pub fn new() -> Result<Self> {
        Ok(Self {
            http: Client::builder().timeout(Duration::from_secs(35)).build()?,
            base: env::var("OPENAI_BASE_URL")
                .unwrap_or_else(|_| "https://api.openai.com/v1".into()),
            key: env::var("OPENAI_API_KEY")?,
        })
    }

    pub async fn transcribe(&self, pcm: Vec<u8>) -> Result<String> {
        let wav = encode_wav(&pcm, 48_000);
        let file = multipart::Part::bytes(wav)
            .file_name("turn.wav")
            .mime_str("audio/wav")?;
        let form = multipart::Form::new()
            .text("model", "gpt-transcribe")
            .part("file", file);
        let response: Value = self
            .http
            .post(format!("{}/audio/transcriptions", self.base))
            .bearer_auth(&self.key)
            .multipart(form)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(response["text"]
            .as_str()
            .filter(|t| !t.trim().is_empty())
            .ok_or_else(|| anyhow!("empty transcript"))?
            .to_owned())
    }

    pub async fn synthesize(&self, text: &str) -> Result<AudioChunk> {
        let result: Value = self.http.post(format!("{}/chat/completions", self.base))
            .bearer_auth(&self.key)
            .json(&json!({"model":"gpt-audio-1.5","modalities":["text","audio"],"audio":{"voice":"alloy","format":"wav"},
                "messages":[{"role":"system","content":"Read the user's supplied text aloud verbatim in its original language."},{"role":"user","content":text}]}))
            .send().await?.error_for_status()?.json().await?;
        let data = result
            .pointer("/choices/0/message/audio/data")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("missing synthesized WAV"))?;
        let wav = STANDARD.decode(data)?;
        let mut reader = hound::WavReader::new(wav.as_slice())?;
        let spec = reader.spec();
        ensure!(
            spec.bits_per_sample == 16
                && spec.channels == 1
                && spec.sample_format == hound::SampleFormat::Int,
            "expected mono PCM16 WAV"
        );
        let mut pcm = Vec::with_capacity(wav.len());
        for sample in reader.samples::<i16>() {
            pcm.extend(sample?.to_le_bytes());
        }
        ensure!(!pcm.is_empty(), "empty synthesis");
        Ok(AudioChunk {
            sample_rate: spec.sample_rate,
            ..AudioChunk::new(Bytes::from(pcm))
        })
    }
}

pub struct Call {
    peer: Arc<WebRtcConnection>,
    backend: WebRtcVoiceBackend,
    session: Arc<VoiceSession>,
    capture: Arc<Mutex<Option<Vec<u8>>>>,
}

impl Call {
    pub async fn answer(sdp: &str, room: &RoomId) -> Result<(Self, String)> {
        let config = WebRtcConfig {
            bind_address: (env::var("POD_IP")?.parse::<std::net::IpAddr>()?, 0).into(),
            ..Default::default()
        };
        let (peer, answer) = WebRtcConnection::answer(sdp.to_owned(), config)
            .await
            .map_err(anyhow::Error::from_boxed)?;
        let backend = WebRtcVoiceBackend::default();
        let session = Arc::new(VoiceSession::new(
            uuid::Uuid::new_v4().to_string(),
            room.clone(),
            "guest".parse()?,
            "voice".parse()?,
            Default::default(),
        ));
        let capture = Arc::new(Mutex::new(None::<Vec<u8>>));
        let buffer = capture.clone();
        backend.on_audio_received(Arc::new(move |_, pcm| {
            if let Some(samples) = buffer.lock().unwrap().as_mut() {
                // Keep one extra frame as an over-limit marker.
                if samples.len() <= MAX_PCM {
                    samples.extend_from_slice(&pcm);
                }
            }
            Box::pin(async { Ok(()) })
        }));
        backend
            .attach(session.clone(), peer.clone())
            .map_err(anyhow::Error::from_boxed)?;
        Ok((
            Self {
                peer,
                backend,
                session,
                capture,
            },
            answer,
        ))
    }

    pub fn record(&self) -> Result<()> {
        let mut buffer = self.capture.lock().unwrap();
        ensure!(buffer.is_none(), "recording already started");
        *buffer = Some(Vec::new());
        Ok(())
    }

    pub fn finish(&self) -> Result<Vec<u8>> {
        let samples = self
            .capture
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| anyhow!("start recording first"))?;
        ensure!(
            (9600..=MAX_PCM).contains(&samples.len()),
            "record between 0.1 and 20 seconds"
        );
        Ok(samples)
    }

    pub async fn play(&self, chunk: AudioChunk) -> Result<()> {
        let stream = futures_util::stream::iter([Ok(chunk)]);
        tokio::time::timeout(
            Duration::from_secs(60),
            self.backend
                .send_audio(&self.session, VoiceAudio::Stream(Box::pin(stream))),
        )
        .await?
        .map_err(anyhow::Error::from_boxed)?;
        self.backend.end_of_response(&self.session);
        Ok(())
    }

    pub async fn close(&self) {
        self.peer.close().await;
    }
}
