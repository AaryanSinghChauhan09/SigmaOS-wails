//! SigmaOS-wails — desktop application bridge.
//!
//! JSON-RPC-style bridge between a native backend and a webview
//! frontend: length-prefixed message envelopes, a call registry with
//! id correlation, event subscription, and batched dispatch. Transport
//! agnostic — the runtime binds it to the webview channel.

#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Bridge protocol version.
pub const BRIDGE_VERSION: u8 = 1;

/// Errors from the bridge.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BridgeError {
    #[error("malformed message: {0}")]
    Malformed(String),
    #[error("unknown method '{0}'")]
    UnknownMethod(String),
    #[error("call '{0}' already registered")]
    DuplicateCall(u64),
    #[error("no pending call with id {0}")]
    NoPendingCall(u64),
    #[error("handler error for '{0}': {1}")]
    Handler(String, String),
    #[error("event buffer overflow (max {0})")]
    EventOverflow(usize),
}

/// Message kinds on the bridge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageKind {
    /// Frontend → backend call.
    Call,
    /// Backend → frontend result.
    Result,
    /// Backend → frontend error.
    Error,
    /// Either direction event notification.
    Event,
}

/// Wire envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub v: u8,
    pub kind: MessageKind,
    /// Correlation id for call/result pairing; 0 for events.
    #[serde(default)]
    pub id: u64,
    /// Method name for calls, event name for events.
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub payload: Value,
    /// Human-readable error text (Error kind only).
    #[serde(default)]
    pub message: String,
}

impl Envelope {
    pub fn call(id: u64, method: impl Into<String>, payload: Value) -> Self {
        Self {
            v: BRIDGE_VERSION,
            kind: MessageKind::Call,
            id,
            name: method.into(),
            payload,
            message: String::new(),
        }
    }

    pub fn result(id: u64, payload: Value) -> Self {
        Self {
            v: BRIDGE_VERSION,
            kind: MessageKind::Result,
            id,
            name: String::new(),
            payload,
            message: String::new(),
        }
    }

    pub fn error(id: u64, message: impl Into<String>) -> Self {
        Self {
            v: BRIDGE_VERSION,
            kind: MessageKind::Error,
            id,
            name: String::new(),
            payload: Value::Null,
            message: message.into(),
        }
    }

    pub fn event(name: impl Into<String>, payload: Value) -> Self {
        Self {
            v: BRIDGE_VERSION,
            kind: MessageKind::Event,
            id: 0,
            name: name.into(),
            payload,
            message: String::new(),
        }
    }

    /// Serialize as length-prefixed JSON for the channel.
    pub fn encode(&self) -> Result<Vec<u8>, BridgeError> {
        let json = serde_json::to_vec(self).map_err(|e| BridgeError::Malformed(e.to_string()))?;
        let mut out = Vec::with_capacity(4 + json.len());
        out.extend_from_slice(&(json.len() as u32).to_be_bytes());
        out.extend_from_slice(&json);
        Ok(out)
    }

    /// Parse one envelope from a byte stream; returns (envelope, rest).
    pub fn decode(data: &[u8]) -> Result<(Self, &[u8]), BridgeError> {
        if data.len() < 4 {
            return Err(BridgeError::Malformed("truncated header".into()));
        }
        let len = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
        if data.len() < 4 + len {
            return Err(BridgeError::Malformed("incomplete body".into()));
        }
        let env: Envelope = serde_json::from_slice(&data[4..4 + len])
            .map_err(|e| BridgeError::Malformed(e.to_string()))?;
        if env.v != BRIDGE_VERSION {
            return Err(BridgeError::Malformed(format!(
                "unsupported bridge version {}",
                env.v
            )));
        }
        Ok((env, &data[4 + len..]))
    }
}

/// A registered call handler.
pub type Handler = Box<dyn Fn(&Value) -> Result<Value, String> + Send>;

/// Backend-side bridge: registers handlers, dispatches calls,
/// correlates pending frontend calls, buffers events.
pub struct Bridge {
    next_id: u64,
    handlers: BTreeMap<String, Handler>,
    pending: BTreeMap<u64, String>, // id -> method (awaiting result)
    event_buffer: Vec<Envelope>,
    max_events: usize,
}

impl Bridge {
    pub fn new() -> Self {
        Self {
            next_id: 1,
            handlers: BTreeMap::new(),
            pending: BTreeMap::new(),
            event_buffer: Vec::new(),
            max_events: 1024,
        }
    }

    pub fn with_event_capacity(mut self, n: usize) -> Self {
        self.max_events = n;
        self
    }

    /// Allocate the next correlation id.
    pub fn next_call_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    /// Register a method handler.
    pub fn register(&mut self, method: impl Into<String>, handler: Handler) {
        self.handlers.insert(method.into(), handler);
    }

    /// Dispatch an incoming call envelope; returns the response
    /// envelope (Result or Error).
    pub fn dispatch(&mut self, env: &Envelope) -> Result<Envelope, BridgeError> {
        if env.kind != MessageKind::Call {
            return Err(BridgeError::Malformed("expected call envelope".into()));
        }
        let handler = self
            .handlers
            .get(&env.name)
            .ok_or_else(|| BridgeError::UnknownMethod(env.name.clone()))?;
        match handler(&env.payload) {
            Ok(v) => Ok(Envelope::result(env.id, v)),
            Err(e) => Ok(Envelope::error(env.id, format!("{}: {e}", env.name))),
        }
    }

    /// Track an outbound call awaiting its result.
    pub fn track_call(&mut self, id: u64, method: impl Into<String>) -> Result<(), BridgeError> {
        if self.pending.insert(id, method.into()).is_some() {
            return Err(BridgeError::DuplicateCall(id));
        }
        Ok(())
    }

    /// Resolve a pending call with its result envelope.
    pub fn resolve(&mut self, env: &Envelope) -> Result<Option<String>, BridgeError> {
        if env.kind != MessageKind::Result && env.kind != MessageKind::Error {
            return Err(BridgeError::Malformed("expected result/error".into()));
        }
        self.pending
            .remove(&env.id)
            .ok_or(BridgeError::NoPendingCall(env.id))
            .map(Some)
    }

    /// Queue an event for the next flush.
    pub fn emit_event(
        &mut self,
        name: impl Into<String>,
        payload: Value,
    ) -> Result<(), BridgeError> {
        if self.event_buffer.len() >= self.max_events {
            return Err(BridgeError::EventOverflow(self.max_events));
        }
        self.event_buffer.push(Envelope::event(name, payload));
        Ok(())
    }

    /// Drain queued events (caller writes them to the channel).
    pub fn flush_events(&mut self) -> Vec<Envelope> {
        std::mem::take(&mut self.event_buffer)
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }
}

impl Default for Bridge {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn envelope_roundtrips_through_bytes() {
        // Arrange
        let env = Envelope::call(7, "getVersion", json!({}));
        // Act
        let bytes = env.encode().unwrap();
        let (decoded, rest) = Envelope::decode(&bytes).unwrap();
        // Assert
        assert!(rest.is_empty());
        assert_eq!(decoded, env);
    }

    #[test]
    fn decode_rejects_truncated_and_bad_version() {
        // Arrange
        let good = Envelope::event("e", json!(1)).encode().unwrap();
        // Act & Assert
        assert!(Envelope::decode(&good[..3]).is_err());
        assert!(Envelope::decode(&good[..good.len() - 2]).is_err());
        let mut bad = good.clone();
        bad[4] = 99; // version byte inside JSON won't work — craft instead
        let _ = bad;
        let env = Envelope {
            v: 99,
            ..Envelope::event("x", Value::Null)
        };
        assert!(Envelope::decode(&env.encode().unwrap()).is_err());
    }

    #[test]
    fn dispatch_calls_registered_handler() {
        // Arrange
        let mut b = Bridge::new();
        b.register(
            "add",
            Box::new(|p| {
                let a = p["a"].as_i64().unwrap();
                let c = p["b"].as_i64().unwrap();
                Ok(json!(a + c))
            }),
        );
        let call = Envelope::call(1, "add", json!({"a": 2, "b": 3}));
        // Act
        let resp = b.dispatch(&call).unwrap();
        // Assert
        assert_eq!(resp.kind, MessageKind::Result);
        assert_eq!(resp.id, 1);
        assert_eq!(resp.payload, json!(5));
    }

    #[test]
    fn dispatch_unknown_method_fails_fast() {
        // Arrange
        let mut b = Bridge::new();
        let call = Envelope::call(9, "nope", Value::Null);
        // Act & Assert
        assert!(matches!(
            b.dispatch(&call),
            Err(BridgeError::UnknownMethod(m)) if m == "nope"
        ));
    }

    #[test]
    fn dispatch_handler_failure_returns_error_kind() {
        // Arrange
        let mut b = Bridge::new();
        b.register("fail", Box::new(|_| Err("boom".to_string())));
        // Act
        let resp = b.dispatch(&Envelope::call(3, "fail", Value::Null)).unwrap();
        // Assert
        assert_eq!(resp.kind, MessageKind::Error);
        assert!(resp.message.contains("boom"));
    }

    #[test]
    fn pending_call_lifecycle() {
        // Arrange
        let mut b = Bridge::new();
        let id = b.next_call_id();
        // Act
        b.track_call(id, "doThing").unwrap();
        assert_eq!(b.pending_count(), 1);
        let resp = Envelope::result(id, json!("done"));
        let method = b.resolve(&resp).unwrap();
        // Assert
        assert_eq!(method.as_deref(), Some("doThing"));
        assert_eq!(b.pending_count(), 0);
        assert!(matches!(
            b.resolve(&resp),
            Err(BridgeError::NoPendingCall(_))
        ));
    }

    #[test]
    fn events_buffer_and_flush() {
        // Arrange
        let mut b = Bridge::with_event_capacity(Bridge::new(), 2);
        // Act & Assert
        b.emit_event("ready", json!({})).unwrap();
        b.emit_event("progress", json!({"pct": 50})).unwrap();
        assert!(b.emit_event("overflow", Value::Null).is_err());
        let events = b.flush_events();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].name, "ready");
        assert!(b.flush_events().is_empty());
    }

    #[test]
    fn duplicate_call_id_rejected() {
        // Arrange
        let mut b = Bridge::new();
        b.track_call(5, "a").unwrap();
        // Act & Assert
        assert!(matches!(
            b.track_call(5, "b"),
            Err(BridgeError::DuplicateCall(5))
        ));
    }

    #[test]
    fn non_call_envelope_rejected_by_dispatch() {
        // Arrange
        let mut b = Bridge::new();
        // Act & Assert
        assert!(b.dispatch(&Envelope::event("x", Value::Null)).is_err());
    }
}
