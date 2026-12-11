//! What the page and its gateway say to each other, as JSON over the
//! WebSocket. A frame from the page is parsed once, where it comes in; a
//! frame to the page is built from one type, so no field goes astray.
use serde::{Deserialize, Serialize, Serializer};

/// A frame from the page.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Inbound {
    /// The WebRTC offer of a call.
    Offer { sdp: String },
    /// The page hangs up its call.
    Hangup,
    /// A message written in the chat, with a picture in base64 when one is attached.
    Chat {
        #[serde(default)]
        text: String,
        image: Option<String>,
    },
}

/// A frame to the page.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Outbound {
    /// The room is open on this gateway.
    Ready {
        gateway: String,
        room: String,
        mode: String,
    },
    /// The workers taking the agent's turns, and the one holding the room.
    Pool {
        workers: Vec<String>,
        holder: Option<String>,
    },
    /// The answer to a call's offer, with the call's number.
    Answer { sdp: String, call: u64 },
    /// A call went live, or ended.
    Voice { state: CallState, call: u64 },
    /// A message for the chat.
    Message {
        who: Who,
        text: String,
        image: Option<String>,
    },
    /// The agent calls a tool.
    Tool { name: String },
    /// A voice turn started.
    Working { via: Via },
    /// A turn's worker died: the turn runs again on a live one.
    Lost { via: Via },
    /// A turn ended: the worker that served it, the one the room moves to,
    /// and how long it took.
    Turn {
        via: Via,
        worker: String,
        moved: Option<String>,
        ms: u64,
    },
    /// A problem, named by a code the page words in its language.
    Error { code: Problem, message: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CallState {
    Live,
    Ended,
}

/// Who wrote a message the chat shows.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub enum Who {
    #[serde(rename = "you")]
    You,
    /// The agent, in writing.
    #[serde(rename = "text")]
    Agent,
}

/// Why a turn runs: a chat message, a voice delegation, or a replay after
/// its worker crashed. The worker's log reads it from the instruction.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Via {
    Chat,
    Voice,
    Replay,
}

impl Via {
    pub fn as_str(self) -> &'static str {
        match self {
            Via::Chat => "chat",
            Via::Voice => "voice",
            Via::Replay => "replay",
        }
    }
}

impl std::fmt::Display for Via {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for Via {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

/// The problems the page words.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Problem {
    BadFrame,
    OneCall,
    TooLong,
    TooHeavy,
    ImageType,
    Empty,
    TurnFailed,
    VoiceTurnFailed,
    VoiceFailed,
}
