//! P-baseline and implementation conformance helpers.

use carrot_core::codec::CodecError;
use carrot_core::crc::crc16_ccitt_false;
use carrot_core::frame::{AckFrame, DataFrame, DiscoveryFrame, Frame};
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Deserialize)]
pub struct Trace {
    #[serde(rename = "schemaVersion")]
    pub schema_version: String,
    #[serde(rename = "scenarioId")]
    pub scenario_id: String,
    #[serde(rename = "requirementIds")]
    pub requirement_ids: Vec<String>,
    pub bounds: Bounds,
    pub schedule: Option<Schedule>,
    pub events: Vec<TraceEvent>,
}

#[derive(Debug, Deserialize)]
pub struct Bounds {
    pub nodes: u32,
    #[serde(rename = "maxSteps")]
    pub max_steps: u32,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Schedule {
    pub strategy: Option<String>,
    pub seed: Option<i64>,
    pub id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum Timestamp {
    Integer(u64),
    Text(String),
}

impl Timestamp {
    pub fn as_u64(&self) -> Result<u64, ConformanceError> {
        match self {
            Timestamp::Integer(value) => Ok(*value),
            Timestamp::Text(value) => value
                .parse::<u64>()
                .map_err(|_| ConformanceError::InvalidTimestamp(value.clone())),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct TraceEvent {
    pub step: u32,
    pub event: String,
    #[serde(rename = "logicalTime")]
    pub logical_time: Timestamp,
    pub sender: Option<u16>,
    pub receiver: Option<u16>,
    pub frame: Option<TraceFrame>,
    pub datagram: Option<TraceDatagram>,
    pub fault: Option<String>,
    pub details: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceFrame {
    pub kind: String,
    pub sender: Option<u16>,
    pub sequence: Option<u16>,
    pub chunk: Option<u32>,
    pub more: Option<bool>,
    pub retry: Option<bool>,
    pub retry_ordinal: Option<u8>,
    pub rollover: Option<bool>,
    pub time_misalign: Option<bool>,
    pub payload: Option<Vec<u8>>,
    pub crc: Option<u16>,
    pub origin_ns: Option<Timestamp>,
    pub receiver: Option<u16>,
    pub origin: Option<u16>,
    pub ok: Option<bool>,
    pub late: Option<bool>,
    pub skipped: Option<bool>,
    pub cumulative: Option<bool>,
    pub has_timestamp: Option<bool>,
    pub missed: Option<u8>,
    pub rx_ns: Option<Timestamp>,
    pub established: Option<bool>,
    pub conflict: Option<bool>,
    pub announce_request: Option<bool>,
    pub id_request: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceDatagram {
    pub batched: bool,
    pub mtu: usize,
    pub frames: Vec<TraceFrame>,
    pub wire_bytes: Option<Vec<u8>>,
}

#[derive(Debug)]
pub enum ConformanceError {
    Json(serde_json::Error),
    MissingField(&'static str),
    InvalidKind(String),
    InvalidTimestamp(String),
    Codec(CodecError),
}

impl From<serde_json::Error> for ConformanceError {
    fn from(value: serde_json::Error) -> Self {
        ConformanceError::Json(value)
    }
}

impl From<CodecError> for ConformanceError {
    fn from(value: CodecError) -> Self {
        ConformanceError::Codec(value)
    }
}

pub fn load_trace(json: &str) -> Result<Trace, ConformanceError> {
    Ok(serde_json::from_str(json)?)
}

fn required<T>(value: Option<T>, name: &'static str) -> Result<T, ConformanceError> {
    value.ok_or(ConformanceError::MissingField(name))
}

fn timestamp(value: Option<&Timestamp>, name: &'static str) -> Result<u64, ConformanceError> {
    required(value, name)?.as_u64()
}

pub fn frame_to_core(frame: &TraceFrame) -> Result<Frame<'_>, ConformanceError> {
    match frame.kind.as_str() {
        "DATA" => {
            let payload = frame.payload.as_deref().unwrap_or(&[]);
            Ok(Frame::Data(DataFrame {
                sender: required(frame.sender, "sender")?,
                sequence: required(frame.sequence, "sequence")?,
                chunk: required(frame.chunk, "chunk")?,
                more: required(frame.more, "more")?,
                retry: required(frame.retry, "retry")?,
                retry_ordinal: required(frame.retry_ordinal, "retryOrdinal")?,
                rollover: required(frame.rollover, "rollover")?,
                time_misalign: required(frame.time_misalign, "timeMisalign")?,
                request_ack: false,
                payload,
                crc: required(frame.crc, "crc")?,
                origin_ns: timestamp(frame.origin_ns.as_ref(), "originNs")?,
            }))
        }
        "ACK" => Ok(Frame::Ack(AckFrame {
            receiver: required(frame.receiver, "receiver")?,
            origin: required(frame.origin, "origin")?,
            sequence: required(frame.sequence, "sequence")?,
            ok: required(frame.ok, "ok")?,
            late: required(frame.late, "late")?,
            skipped: required(frame.skipped, "skipped")?,
            cumulative: required(frame.cumulative, "cumulative")?,
            time_misalign: required(frame.time_misalign, "timeMisalign")?,
            has_timestamp: required(frame.has_timestamp, "hasTimestamp")?,
            missed: required(frame.missed, "missed")?,
            rx_ns: timestamp(frame.rx_ns.as_ref(), "rxNs")?,
            flow_control: false,
            free_slots: 0,
            free_bytes: 0,
        })),
        "DISCOVERY" => Ok(Frame::Discovery(DiscoveryFrame {
            sender: required(frame.sender, "sender")?,
            established: required(frame.established, "established")?,
            conflict: required(frame.conflict, "conflict")?,
            announce_request: required(frame.announce_request, "announceRequest")?,
            id_request: required(frame.id_request, "idRequest")?,
            retry_ordinal: required(frame.retry_ordinal, "retryOrdinal")?,
            origin_ns: timestamp(frame.origin_ns.as_ref(), "originNs")?,
        })),
        other => Err(ConformanceError::InvalidKind(other.to_string())),
    }
}

pub fn datagram_to_core(datagram: &TraceDatagram) -> Result<Vec<Frame<'_>>, ConformanceError> {
    datagram.frames.iter().map(frame_to_core).collect()
}

pub fn crc_for_payload(payload: &[u8]) -> u16 {
    crc16_ccitt_false(payload)
}
