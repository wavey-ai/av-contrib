use crate::fmp4_bridge::{
    h264_to_annex_b, is_supported_audio, probe_h264_dimensions, AccessUnitSink, Fmp4PartPublisher,
    Fmp4Segmenter, TimestampInput,
};
use access_unit::{AccessUnit, PSI_STREAM_H264};
use bytes::Bytes;
use playlists::Playlists;
use serde::Serialize;
use std::collections::{HashSet, VecDeque};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info, warn};

/// Minimum interval between forced IDR keyframes requested by external join
/// events (e.g. `RLD1`), preventing join bursts from collapsing video quality.
pub const MIN_IDR_REQUEST_INTERVAL: Duration = Duration::from_millis(250);

/// MPEG-TS stream_type for ITU-T Rec. H.265 / HEVC video.
pub const PSI_STREAM_H265: u8 = 0x24;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VideoCodec {
    H264,
    H265,
}

impl VideoCodec {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::H264 => "h264",
            Self::H265 => "h265",
        }
    }

    pub const fn psi_stream_type(self) -> u8 {
        match self {
            Self::H264 => PSI_STREAM_H264,
            Self::H265 => PSI_STREAM_H265,
        }
    }

    pub const fn from_psi_stream_type(stream_type: u8) -> Option<Self> {
        match stream_type {
            PSI_STREAM_H264 => Some(Self::H264),
            PSI_STREAM_H265 => Some(Self::H265),
            _ => None,
        }
    }
}

impl FromStr for VideoCodec {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "h264" | "avc" | "avc1" => Ok(Self::H264),
            "h265" | "hevc" | "hvc1" => Ok(Self::H265),
            other => Err(format!(
                "unsupported video codec `{other}` (expected `h264` or `h265`)"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum TranscodeBackendKind {
    NetintQuadra,
    Passthrough,
}

impl TranscodeBackendKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NetintQuadra => "netint-quadra",
            Self::Passthrough => "passthrough",
        }
    }
}

impl FromStr for TranscodeBackendKind {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "netint-quadra" | "quadra" | "netint" => Ok(Self::NetintQuadra),
            "passthrough" | "copy" => Ok(Self::Passthrough),
            other => Err(format!(
                "unsupported transcoder backend `{other}` (expected `netint-quadra` or `passthrough`)"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RenditionSpec {
    pub stream_id: u64,
    pub width: u16,
    pub height: u16,
    pub average_bandwidth_bps: u32,
    pub peak_bandwidth_bps: u32,
    pub codec: VideoCodec,
}

impl RenditionSpec {
    pub fn hls_rendition_argument(
        self,
        master_stream_id: u64,
        frame_rate_millihertz: u32,
    ) -> String {
        format!(
            "{master_stream_id}:{}:{}:{}:{}x{}:{frame_rate_millihertz}",
            self.stream_id,
            self.peak_bandwidth_bps,
            self.average_bandwidth_bps,
            self.width,
            self.height,
        )
    }
}

impl FromStr for RenditionSpec {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let fields = value.split(':').collect::<Vec<_>>();
        if fields.len() != 4 && fields.len() != 5 {
            return Err(
                "expected STREAM_ID:WIDTHxHEIGHT:AVERAGE_BANDWIDTH:PEAK_BANDWIDTH[:CODEC]"
                    .to_owned(),
            );
        }
        let stream_id = parse_positive_u64(fields[0], "stream ID")?;
        let (width, height) = fields[1]
            .split_once('x')
            .ok_or_else(|| "rendition resolution must be WIDTHxHEIGHT".to_owned())?;
        let average_bandwidth_bps = parse_positive_u32(fields[2], "average bandwidth")?;
        let peak_bandwidth_bps = parse_positive_u32(fields[3], "peak bandwidth")?;
        if average_bandwidth_bps > peak_bandwidth_bps {
            return Err("average bandwidth cannot exceed peak bandwidth".to_owned());
        }
        let codec = if fields.len() == 5 {
            fields[4].parse()?
        } else {
            VideoCodec::H264
        };
        Ok(Self {
            stream_id,
            width: parse_positive_u16(width, "width")?,
            height: parse_positive_u16(height, "height")?,
            average_bandwidth_bps,
            peak_bandwidth_bps,
            codec,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceVideoFormat {
    pub width: u16,
    pub height: u16,
    pub frame_rate_millihertz: u32,
    pub codec: VideoCodec,
    pub bit_depth: u8,
}

impl SourceVideoFormat {
    pub fn frame_rate(self) -> f64 {
        f64::from(self.frame_rate_millihertz) / 1_000.0
    }
}

#[derive(Debug, Clone)]
pub struct RenditionPipelineConfig {
    pub source_stream_id: u64,
    pub backend: TranscodeBackendKind,
    pub source_width: u16,
    pub source_height: u16,
    pub auto_probe_source: bool,
    pub frame_rate_millihertz: u32,
    pub bit_depth: u8,
    pub hardware_id: Option<i32>,
    pub multicore_joint_mode: bool,
    pub queue_capacity: usize,
    pub derived_only: bool,
    pub ingest_protocols: Vec<&'static str>,
    pub renditions: Vec<RenditionSpec>,
}

impl RenditionPipelineConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.source_stream_id == 0 {
            return Err("rendition source stream ID must be positive".to_owned());
        }
        if self.source_width == 0 || self.source_height == 0 {
            return Err("rendition source dimensions must be positive".to_owned());
        }
        if self.source_width % 2 != 0 || self.source_height % 2 != 0 {
            return Err("rendition source dimensions must be even".to_owned());
        }
        if self.frame_rate_millihertz == 0 {
            return Err("rendition frame rate must be positive".to_owned());
        }
        if !matches!(self.bit_depth, 8 | 10) {
            return Err(format!(
                "unsupported bit depth {} (expected 8 or 10)",
                self.bit_depth
            ));
        }
        if self.queue_capacity == 0 {
            return Err("rendition access-unit queue capacity must be positive".to_owned());
        }
        if self.renditions.is_empty() {
            return Err("at least one rendition is required".to_owned());
        }

        let mut stream_ids = HashSet::with_capacity(self.renditions.len());
        let mut shapes = HashSet::with_capacity(self.renditions.len());
        for rendition in &self.renditions {
            if rendition.stream_id == self.source_stream_id {
                return Err(format!(
                    "rendition stream {} conflicts with the source stream",
                    rendition.stream_id
                ));
            }
            if !stream_ids.insert(rendition.stream_id) {
                return Err(format!(
                    "duplicate rendition stream {}",
                    rendition.stream_id
                ));
            }
            if !shapes.insert((
                rendition.width,
                rendition.height,
                rendition.average_bandwidth_bps,
                rendition.peak_bandwidth_bps,
                rendition.codec,
            )) {
                return Err(format!(
                    "duplicate rendition {}x{}@{}/{} ({})",
                    rendition.width,
                    rendition.height,
                    rendition.average_bandwidth_bps,
                    rendition.peak_bandwidth_bps,
                    rendition.codec.as_str()
                ));
            }
            if rendition.width % 2 != 0 || rendition.height % 2 != 0 {
                return Err(format!(
                    "rendition {} dimensions must be even",
                    rendition.stream_id
                ));
            }
            if !self.auto_probe_source
                && (rendition.width > self.source_width || rendition.height > self.source_height)
            {
                return Err(format!(
                    "rendition {} cannot upscale beyond source {}x{}",
                    rendition.stream_id, self.source_width, self.source_height
                ));
            }
        }
        Ok(())
    }

    pub fn frame_rate(&self) -> f64 {
        f64::from(self.frame_rate_millihertz) / 1_000.0
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RenditionTarget {
    pub spec: RenditionSpec,
    pub stream_idx: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VideoFrameTiming {
    pub key: bool,
    pub pts: u64,
    pub dts: u64,
    pub id: u64,
}

#[derive(Debug, Clone)]
pub struct EncodedRenditionFrame {
    pub rendition_index: usize,
    pub access_unit: AccessUnit,
}

/// Hardware or software video transcode session for one continuous ingest feed.
///
/// Sessions are created, driven, flushed, and dropped on a single dedicated
/// blocking worker thread so hardware handles such as `XcoderDecoder` do not
/// need to be `Send`.
pub trait VideoTranscoderSession {
    fn active_rendition_mask(&self) -> &[bool];

    /// Feed one video access unit and drain all ready encoded frames across
    /// active renditions. Returns `(decoded_frames_count, encoded_frames)`.
    fn push_video_frame(
        &mut self,
        data: Vec<u8>,
        timing: VideoFrameTiming,
    ) -> Result<(u64, Vec<EncodedRenditionFrame>), String>;

    /// Request an immediate IDR / keyframe on the next encoded video frame
    /// across active renditions (e.g. on an `RLD1` viewer join event).
    fn request_idr(&mut self) {}

    /// Drain all buffered frames from decoder and encoders at session end or
    /// before reconfiguring for a new source resolution/codec.
    fn flush(&mut self) -> Result<Vec<EncodedRenditionFrame>, String>;
}

/// Factory for opening hardware or software transcoding sessions.
pub trait VideoTranscoderBackend: Send + Sync {
    fn kind(&self) -> TranscodeBackendKind;

    /// Perform one-time startup validation / hardware initialization.
    fn initialize(&self) -> Result<(), String> {
        Ok(())
    }

    /// Open a session for `source`, encoding only rungs where `active_targets[i]`
    /// is `Some(spec)`.
    fn open_session(
        &self,
        source: SourceVideoFormat,
        active_targets: &[Option<RenditionSpec>],
    ) -> Result<Box<dyn VideoTranscoderSession>, String>;

    /// Whether the backend requires Annex-B byte-stream framing for H.264 input.
    fn requires_annex_b(&self) -> bool {
        false
    }
}

/// Software passthrough backend for cross-platform testing and CI without VPU
/// hardware. Emits the incoming video access unit unchanged to every active
/// rendition rung so full SRT/RIST/RTMP -> ABR ladder -> av-mesh plumbing can
/// be verified on any host.
pub struct PassthroughBackend;

struct PassthroughSession {
    targets: Vec<Option<RenditionSpec>>,
    active_mask: Vec<bool>,
}

impl VideoTranscoderBackend for PassthroughBackend {
    fn kind(&self) -> TranscodeBackendKind {
        TranscodeBackendKind::Passthrough
    }

    fn open_session(
        &self,
        _source: SourceVideoFormat,
        active_targets: &[Option<RenditionSpec>],
    ) -> Result<Box<dyn VideoTranscoderSession>, String> {
        let active_mask = active_targets.iter().map(Option::is_some).collect();
        Ok(Box::new(PassthroughSession {
            targets: active_targets.to_vec(),
            active_mask,
        }))
    }
}

impl VideoTranscoderSession for PassthroughSession {
    fn active_rendition_mask(&self) -> &[bool] {
        &self.active_mask
    }

    fn push_video_frame(
        &mut self,
        data: Vec<u8>,
        timing: VideoFrameTiming,
    ) -> Result<(u64, Vec<EncodedRenditionFrame>), String> {
        let payload = Bytes::from(data);
        let mut out = Vec::with_capacity(self.targets.len());
        for (rendition_index, spec) in self.targets.iter().enumerate() {
            let Some(spec) = spec else {
                continue;
            };
            out.push(EncodedRenditionFrame {
                rendition_index,
                access_unit: AccessUnit {
                    key: timing.key,
                    pts: timing.pts,
                    dts: timing.dts,
                    data: payload.clone(),
                    stream_type: spec.codec.psi_stream_type(),
                    id: timing.id,
                },
            });
        }
        Ok((1, out))
    }

    fn flush(&mut self) -> Result<Vec<EncodedRenditionFrame>, String> {
        Ok(Vec::new())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RenditionStatusSnapshot {
    pub stream_id: String,
    pub width: u16,
    pub height: u16,
    pub average_bandwidth_bps: u32,
    pub peak_bandwidth_bps: u32,
    pub codec: &'static str,
    pub active: bool,
    pub encoded_frames: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TranscoderStatusSnapshot {
    pub enabled: bool,
    pub backend: &'static str,
    pub state: &'static str,
    pub derived_only: bool,
    pub ingest_protocols: Vec<&'static str>,
    pub source_stream_id: String,
    pub source_width: u16,
    pub source_height: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_codec: Option<&'static str>,
    pub frame_rate_millihertz: u32,
    pub auto_probe_source: bool,
    pub multicore_joint_mode: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hardware_id: Option<i32>,
    pub sessions_started: u64,
    pub sessions_finished: u64,
    pub reconfigurations: u64,
    pub decoded_frames: u64,
    pub encoded_frames: u64,
    pub dropped_audio_frames: u64,
    pub errors: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub renditions: Vec<RenditionStatusSnapshot>,
}

#[derive(Debug)]
struct TranscoderMutableState {
    state: &'static str,
    source_width: u16,
    source_height: u16,
    source_codec: Option<&'static str>,
    active_mask: Vec<bool>,
    last_error: Option<String>,
}

#[derive(Debug)]
pub struct TranscoderTelemetry {
    backend: TranscodeBackendKind,
    derived_only: bool,
    ingest_protocols: Vec<&'static str>,
    source_stream_id: u64,
    frame_rate_millihertz: u32,
    auto_probe_source: bool,
    multicore_joint_mode: bool,
    hardware_id: Option<i32>,
    renditions: Vec<RenditionSpec>,
    sessions_started: AtomicU64,
    sessions_finished: AtomicU64,
    reconfigurations: AtomicU64,
    decoded_frames: AtomicU64,
    encoded_frames: AtomicU64,
    dropped_audio_frames: AtomicU64,
    errors: AtomicU64,
    per_rendition_frames: Vec<AtomicU64>,
    mutable: RwLock<TranscoderMutableState>,
}

impl TranscoderTelemetry {
    pub fn new(config: &RenditionPipelineConfig) -> Self {
        let count = config.renditions.len();
        Self {
            backend: config.backend,
            derived_only: config.derived_only,
            ingest_protocols: config.ingest_protocols.clone(),
            source_stream_id: config.source_stream_id,
            frame_rate_millihertz: config.frame_rate_millihertz,
            auto_probe_source: config.auto_probe_source,
            multicore_joint_mode: config.multicore_joint_mode,
            hardware_id: config.hardware_id,
            renditions: config.renditions.clone(),
            sessions_started: AtomicU64::new(0),
            sessions_finished: AtomicU64::new(0),
            reconfigurations: AtomicU64::new(0),
            decoded_frames: AtomicU64::new(0),
            encoded_frames: AtomicU64::new(0),
            dropped_audio_frames: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            per_rendition_frames: (0..count).map(|_| AtomicU64::new(0)).collect(),
            mutable: RwLock::new(TranscoderMutableState {
                state: "starting",
                source_width: config.source_width,
                source_height: config.source_height,
                source_codec: None,
                active_mask: vec![false; count],
                last_error: None,
            }),
        }
    }

    fn set_state(&self, state: &'static str) {
        if let Ok(mut guard) = self.mutable.write() {
            guard.state = state;
        }
    }

    fn record_session_open(&self, source: SourceVideoFormat, active_mask: &[bool]) {
        if let Ok(mut guard) = self.mutable.write() {
            guard.state = "active";
            guard.source_width = source.width;
            guard.source_height = source.height;
            guard.source_codec = Some(source.codec.as_str());
            guard.active_mask = active_mask.to_vec();
        }
    }

    fn record_error(&self, message: String) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut guard) = self.mutable.write() {
            guard.state = "error";
            guard.last_error = Some(message);
        }
    }

    pub fn snapshot(&self) -> TranscoderStatusSnapshot {
        let (state, source_width, source_height, source_codec, active_mask, last_error) =
            match self.mutable.read() {
                Ok(guard) => (
                    guard.state,
                    guard.source_width,
                    guard.source_height,
                    guard.source_codec,
                    guard.active_mask.clone(),
                    guard.last_error.clone(),
                ),
                Err(_) => (
                    "unknown",
                    0,
                    0,
                    None,
                    vec![false; self.renditions.len()],
                    None,
                ),
            };
        let renditions = self
            .renditions
            .iter()
            .enumerate()
            .map(|(index, spec)| RenditionStatusSnapshot {
                stream_id: spec.stream_id.to_string(),
                width: spec.width,
                height: spec.height,
                average_bandwidth_bps: spec.average_bandwidth_bps,
                peak_bandwidth_bps: spec.peak_bandwidth_bps,
                codec: spec.codec.as_str(),
                active: active_mask.get(index).copied().unwrap_or(false),
                encoded_frames: self
                    .per_rendition_frames
                    .get(index)
                    .map(|counter| counter.load(Ordering::Relaxed))
                    .unwrap_or(0),
            })
            .collect();
        TranscoderStatusSnapshot {
            enabled: true,
            backend: self.backend.as_str(),
            state,
            derived_only: self.derived_only,
            ingest_protocols: self.ingest_protocols.clone(),
            source_stream_id: self.source_stream_id.to_string(),
            source_width,
            source_height,
            source_codec,
            frame_rate_millihertz: self.frame_rate_millihertz,
            auto_probe_source: self.auto_probe_source,
            multicore_joint_mode: self.multicore_joint_mode,
            hardware_id: self.hardware_id,
            sessions_started: self.sessions_started.load(Ordering::Relaxed),
            sessions_finished: self.sessions_finished.load(Ordering::Relaxed),
            reconfigurations: self.reconfigurations.load(Ordering::Relaxed),
            decoded_frames: self.decoded_frames.load(Ordering::Relaxed),
            encoded_frames: self.encoded_frames.load(Ordering::Relaxed),
            dropped_audio_frames: self.dropped_audio_frames.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            last_error,
            renditions,
        }
    }
}

enum PipelineCommand {
    BeginSession {
        session_token: u64,
        timestamp_input: TimestampInput,
        source_epoch: Option<u64>,
    },
    AccessUnit {
        session_token: Option<u64>,
        access_unit: AccessUnit,
    },
    FinishSession {
        session_token: Option<u64>,
    },
}

enum RenditionEvent {
    BeginSession {
        timestamp_input: TimestampInput,
        source_epoch: Option<u64>,
    },
    Video {
        rendition_index: usize,
        access_unit: AccessUnit,
    },
    Audio(AccessUnit),
    FinishSession,
}

struct PipelineAccessUnitSink {
    input: mpsc::Sender<PipelineCommand>,
    next_session_token: AtomicU64,
    current_session_token: AtomicU64,
}

impl PipelineAccessUnitSink {
    fn new(input: mpsc::Sender<PipelineCommand>) -> Self {
        Self {
            input,
            next_session_token: AtomicU64::new(1),
            current_session_token: AtomicU64::new(0),
        }
    }
}

#[async_trait::async_trait]
impl AccessUnitSink for PipelineAccessUnitSink {
    async fn begin_session(
        &self,
        timestamp_input: TimestampInput,
        source_epoch: Option<u64>,
    ) -> Result<(), String> {
        self.begin_session_with_token(timestamp_input, source_epoch)
            .await
            .map(|_| ())
    }

    async fn begin_session_with_token(
        &self,
        timestamp_input: TimestampInput,
        source_epoch: Option<u64>,
    ) -> Result<u64, String> {
        let session_token = self.next_session_token.fetch_add(1, Ordering::AcqRel);
        self.current_session_token
            .store(session_token, Ordering::Release);
        self.input
            .send(PipelineCommand::BeginSession {
                session_token,
                timestamp_input,
                source_epoch,
            })
            .await
            .map_err(|_| "rendition pipeline worker stopped".to_owned())?;
        Ok(session_token)
    }

    async fn push_access_unit(&self, access_unit: AccessUnit) -> Result<(), String> {
        self.input
            .send(PipelineCommand::AccessUnit {
                session_token: None,
                access_unit,
            })
            .await
            .map_err(|_| "rendition pipeline worker stopped".to_owned())
    }

    async fn push_access_unit_for_session(
        &self,
        session_token: u64,
        access_unit: AccessUnit,
    ) -> Result<(), String> {
        if self.current_session_token.load(Ordering::Acquire) != session_token {
            return Ok(());
        }
        self.input
            .send(PipelineCommand::AccessUnit {
                session_token: Some(session_token),
                access_unit,
            })
            .await
            .map_err(|_| "rendition pipeline worker stopped".to_owned())
    }

    async fn finish(&self) -> Result<(), String> {
        self.input
            .send(PipelineCommand::FinishSession {
                session_token: None,
            })
            .await
            .map_err(|_| "rendition pipeline worker stopped".to_owned())
    }

    async fn finish_session(&self, session_token: u64) -> Result<(), String> {
        if self.current_session_token.load(Ordering::Acquire) != session_token {
            return Ok(());
        }
        self.input
            .send(PipelineCommand::FinishSession {
                session_token: Some(session_token),
            })
            .await
            .map_err(|_| "rendition pipeline worker stopped".to_owned())
    }
}

pub struct StartedRenditionPipeline {
    pub sink: Arc<dyn AccessUnitSink>,
    pub telemetry: Arc<TranscoderTelemetry>,
    /// Set to `true` by `RLD1` viewer join events to request an immediate IDR
    /// keyframe on the next video frame (rate-limited to `MIN_IDR_REQUEST_INTERVAL`).
    pub idr_requested: Arc<AtomicBool>,
}

impl StartedRenditionPipeline {
    /// Request an immediate IDR keyframe on the next transcoded video frame
    /// across active renditions (rate-limited inside the transcoder worker).
    pub fn request_idr(&self) {
        self.idr_requested.store(true, Ordering::Release);
    }

    /// Shareable atomic flag handle for triggering on-demand IDR keyframes from
    /// relay demand listeners without holding the full pipeline struct.
    pub fn idr_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.idr_requested)
    }
}

/// Start a transport-agnostic video rendition pipeline backed by `backend`.
///
/// Works identically for RIST, SRT, and RTMP sources:
/// - Handles session start (`BeginSession`) and reconnect/EOS (`FinishSession`)
///   with synchronized key epochs and clean hardware flush/reset.
/// - Dynamically probes H.264 source dimensions from incoming SPS NALUs when
///   `auto_probe_source` is enabled, skipping rungs larger than the live input.
/// - Preserves audio/video PTS alignment across all active derived renditions.
pub async fn start_rendition_pipeline(
    config: RenditionPipelineConfig,
    targets: Vec<RenditionTarget>,
    backend: Arc<dyn VideoTranscoderBackend>,
    playlists: Arc<Playlists>,
    publisher: Arc<dyn Fmp4PartPublisher>,
    min_part_ms: u32,
) -> Result<StartedRenditionPipeline, String> {
    config.validate()?;
    if targets.len() != config.renditions.len()
        || targets
            .iter()
            .zip(&config.renditions)
            .any(|(target, rendition)| target.spec != *rendition)
    {
        return Err("rendition targets do not match the validated ladder".to_owned());
    }

    let telemetry = Arc::new(TranscoderTelemetry::new(&config));
    let idr_requested = Arc::new(AtomicBool::new(false));
    let (input_tx, mut input_rx) = mpsc::channel::<PipelineCommand>(config.queue_capacity);
    let (event_tx, mut event_rx) =
        mpsc::channel::<RenditionEvent>(config.queue_capacity.saturating_mul(2).max(16));
    let (ready_tx, ready_rx) = oneshot::channel();

    let packaging_targets = targets.clone();
    let packaging_playlists = playlists.clone();
    let packaging_publisher = publisher.clone();
    let packaging_frame_rate_millihertz = config.frame_rate_millihertz;
    tokio::spawn(async move {
        let mut current_timestamp_input = TimestampInput::Ticks90Khz;
        let mut segmenters: Vec<Fmp4Segmenter> = Vec::new();
        let mut session_active = false;

        while let Some(event) = event_rx.recv().await {
            match event {
                RenditionEvent::BeginSession {
                    timestamp_input,
                    source_epoch,
                } => {
                    if session_active {
                        for (target, segmenter) in packaging_targets.iter().zip(&mut segmenters) {
                            segmenter.finish().await;
                            packaging_playlists.fin(target.spec.stream_id);
                        }
                    }
                    current_timestamp_input = timestamp_input;
                    segmenters = build_segmenters(
                        &packaging_targets,
                        &packaging_playlists,
                        &packaging_publisher,
                        current_timestamp_input,
                        min_part_ms,
                        source_epoch,
                        packaging_frame_rate_millihertz,
                    );
                    session_active = true;
                }
                RenditionEvent::Video {
                    rendition_index,
                    access_unit,
                } => {
                    if segmenters.is_empty() {
                        segmenters = build_segmenters(
                            &packaging_targets,
                            &packaging_playlists,
                            &packaging_publisher,
                            current_timestamp_input,
                            min_part_ms,
                            None,
                            packaging_frame_rate_millihertz,
                        );
                    }
                    session_active = true;
                    if let Some(segmenter) = segmenters.get_mut(rendition_index) {
                        segmenter.push_access_unit(access_unit).await;
                    }
                }
                RenditionEvent::Audio(access_unit) => {
                    if segmenters.is_empty() {
                        segmenters = build_segmenters(
                            &packaging_targets,
                            &packaging_playlists,
                            &packaging_publisher,
                            current_timestamp_input,
                            min_part_ms,
                            None,
                            packaging_frame_rate_millihertz,
                        );
                    }
                    session_active = true;
                    for segmenter in &mut segmenters {
                        segmenter.push_access_unit(access_unit.clone()).await;
                    }
                }
                RenditionEvent::FinishSession => {
                    if session_active {
                        for (target, segmenter) in packaging_targets.iter().zip(&mut segmenters) {
                            segmenter.finish().await;
                            packaging_playlists.fin(target.spec.stream_id);
                        }
                        segmenters.clear();
                        session_active = false;
                    }
                }
            }
        }

        if session_active {
            for (target, segmenter) in packaging_targets.iter().zip(&mut segmenters) {
                segmenter.finish().await;
                packaging_playlists.fin(target.spec.stream_id);
            }
        }
    });

    let worker_config = config.clone();
    let worker_telemetry = telemetry.clone();
    let worker_idr_requested = Arc::clone(&idr_requested);
    tokio::task::spawn_blocking(move || {
        let mut ready_tx = Some(ready_tx);
        let result = (|| -> Result<(), String> {
            backend.initialize()?;
            worker_telemetry.set_state("ready");
            let _ = ready_tx.take().expect("readiness sender").send(Ok(()));
            info!(
                backend = backend.kind().as_str(),
                source_stream_id = worker_config.source_stream_id,
                renditions = worker_config.renditions.len(),
                auto_probe_source = worker_config.auto_probe_source,
                derived_only = worker_config.derived_only,
                "adaptive video rendition pipeline ready"
            );

            let mut active_session: Option<(SourceVideoFormat, Box<dyn VideoTranscoderSession>)> =
                None;
            let mut active_session_token: Option<u64> = None;
            let mut session_timestamp_input = TimestampInput::Ticks90Khz;
            let mut last_forced_idr: Option<Instant> = None;
            let mut pending_audio: VecDeque<AccessUnit> = VecDeque::new();
            let mut last_emitted_video_pts: Vec<Option<u64>> =
                vec![None; worker_config.renditions.len()];

            while let Some(command) = input_rx.blocking_recv() {
                match command {
                    PipelineCommand::BeginSession {
                        session_token,
                        timestamp_input,
                        source_epoch,
                    } => {
                        let max_video_lag_ticks = max_video_lag_units(
                            session_timestamp_input,
                            worker_config.frame_rate_millihertz,
                        );
                        if let Some((_, mut session)) = active_session.take() {
                            if let Err(error) = flush_and_emit(
                                session.as_mut(),
                                &mut pending_audio,
                                &mut last_emitted_video_pts,
                                max_video_lag_ticks,
                                &event_tx,
                                &worker_telemetry,
                            ) {
                                warn!(error, "failed to flush previous rendition session on begin_session; continuing");
                                worker_telemetry.record_error(error);
                            }
                        }
                        active_session_token = Some(session_token);
                        session_timestamp_input = timestamp_input;
                        pending_audio.clear();
                        last_emitted_video_pts.fill(None);
                        worker_telemetry
                            .sessions_started
                            .fetch_add(1, Ordering::Relaxed);
                        worker_telemetry.set_state("ready");
                        event_tx
                            .blocking_send(RenditionEvent::BeginSession {
                                timestamp_input,
                                source_epoch,
                            })
                            .map_err(|_| "rendition packaging stopped".to_owned())?;
                    }
                    PipelineCommand::FinishSession { session_token } => {
                        if let (Some(expected), Some(active)) = (session_token, active_session_token) {
                            if expected != active {
                                continue;
                            }
                        }
                        active_session_token = None;
                        worker_telemetry.set_state("flushing");
                        let max_video_lag_ticks = max_video_lag_units(
                            session_timestamp_input,
                            worker_config.frame_rate_millihertz,
                        );
                        if let Some((_, mut session)) = active_session.take() {
                            if let Err(error) = flush_and_emit(
                                session.as_mut(),
                                &mut pending_audio,
                                &mut last_emitted_video_pts,
                                max_video_lag_ticks,
                                &event_tx,
                                &worker_telemetry,
                            ) {
                                warn!(error, "failed to flush rendition session on finish_session; continuing");
                                worker_telemetry.record_error(error);
                            }
                        } else {
                            drain_all_audio(&mut pending_audio, &event_tx)?;
                        }
                        last_emitted_video_pts.fill(None);
                        worker_telemetry
                            .sessions_finished
                            .fetch_add(1, Ordering::Relaxed);
                        worker_telemetry.set_state("idle");
                        event_tx
                            .blocking_send(RenditionEvent::FinishSession)
                            .map_err(|_| "rendition packaging stopped".to_owned())?;
                    }
                    PipelineCommand::AccessUnit {
                        session_token,
                        access_unit,
                    } => {
                        if let (Some(expected), Some(active)) = (session_token, active_session_token) {
                            if expected != active {
                                continue;
                            }
                        }
                        if let Some(source_codec) =
                            VideoCodec::from_psi_stream_type(access_unit.stream_type)
                        {
                            let probed_dims = if worker_config.auto_probe_source
                                && source_codec == VideoCodec::H264
                            {
                                probe_h264_dimensions(&access_unit.data)
                            } else {
                                None
                            };

                            let desired_source = match (&active_session, probed_dims) {
                                (None, Some((width, height))) => SourceVideoFormat {
                                    width,
                                    height,
                                    frame_rate_millihertz: worker_config.frame_rate_millihertz,
                                    codec: source_codec,
                                    bit_depth: worker_config.bit_depth,
                                },
                                (None, None) => SourceVideoFormat {
                                    width: worker_config.source_width,
                                    height: worker_config.source_height,
                                    frame_rate_millihertz: worker_config.frame_rate_millihertz,
                                    codec: source_codec,
                                    bit_depth: worker_config.bit_depth,
                                },
                                (Some((current, _)), Some((width, height)))
                                    if current.width != width
                                        || current.height != height
                                        || current.codec != source_codec =>
                                {
                                    SourceVideoFormat {
                                        width,
                                        height,
                                        frame_rate_millihertz: worker_config.frame_rate_millihertz,
                                        codec: source_codec,
                                        bit_depth: worker_config.bit_depth,
                                    }
                                }
                                (Some((current, _)), _) if current.codec != source_codec => {
                                    SourceVideoFormat {
                                        width: current.width,
                                        height: current.height,
                                        frame_rate_millihertz: worker_config.frame_rate_millihertz,
                                        codec: source_codec,
                                        bit_depth: worker_config.bit_depth,
                                    }
                                }
                                (Some((current, _)), _) => *current,
                            };

                            let needs_open = active_session
                                .as_ref()
                                .is_none_or(|(current, _)| *current != desired_source);
                            if needs_open {
                                if let Some((previous, mut session)) = active_session.take() {
                                    info!(
                                        from_width = previous.width,
                                        from_height = previous.height,
                                        from_codec = previous.codec.as_str(),
                                        to_width = desired_source.width,
                                        to_height = desired_source.height,
                                        to_codec = desired_source.codec.as_str(),
                                        "reconfiguring video rendition session for live source change"
                                    );
                                    let max_video_lag_ticks = max_video_lag_units(
                                        session_timestamp_input,
                                        worker_config.frame_rate_millihertz,
                                    );
                                    if let Err(error) = flush_and_emit(
                                        session.as_mut(),
                                        &mut pending_audio,
                                        &mut last_emitted_video_pts,
                                        max_video_lag_ticks,
                                        &event_tx,
                                        &worker_telemetry,
                                    ) {
                                        warn!(error, "failed to flush rendition session during reconfiguration; resetting");
                                        worker_telemetry.record_error(error);
                                    }
                                    last_emitted_video_pts.fill(None);
                                    worker_telemetry
                                        .reconfigurations
                                        .fetch_add(1, Ordering::Relaxed);
                                }

                                let active_targets =
                                    select_active_targets(&worker_config.renditions, desired_source);
                                if active_targets.iter().all(Option::is_none) {
                                    warn!(
                                        source_width = desired_source.width,
                                        source_height = desired_source.height,
                                        "no configured rendition fits within live source dimensions; skipping frame"
                                    );
                                    continue;
                                }
                                match backend.open_session(desired_source, &active_targets) {
                                    Ok(session) => {
                                        worker_telemetry.record_session_open(
                                            desired_source,
                                            session.active_rendition_mask(),
                                        );
                                        active_session = Some((desired_source, session));
                                    }
                                    Err(error) => {
                                        error!(error, "failed to open video rendition session; will retry on next frame");
                                        worker_telemetry.record_error(error);
                                        continue;
                                    }
                                }
                            }

                            let video_bytes = if source_codec == VideoCodec::H264
                                && backend.requires_annex_b()
                            {
                                match h264_to_annex_b(&access_unit.data) {
                                    Some(converted) => converted,
                                    None => {
                                        warn!(
                                            bytes = access_unit.data.len(),
                                            "dropping H.264 access unit with unrecognized framing before hardware decode"
                                        );
                                        continue;
                                    }
                                }
                            } else {
                                access_unit.data.to_vec()
                            };

                            let timing = VideoFrameTiming {
                                key: access_unit.key,
                                pts: access_unit.pts,
                                dts: access_unit.dts,
                                id: access_unit.id,
                            };
                            let (active_mask, push_result) = {
                                let (_, session) = active_session
                                    .as_mut()
                                    .expect("active session must be open");
                                if should_dispatch_idr_request(
                                    &worker_idr_requested,
                                    &mut last_forced_idr,
                                    Instant::now(),
                                ) {
                                    session.request_idr();
                                }
                                let active_mask = session.active_rendition_mask().to_vec();
                                let res = session.push_video_frame(video_bytes, timing);
                                (active_mask, res)
                            };
                            let (decoded_count, emitted) = match push_result {
                                Ok(output) => output,
                                Err(error) => {
                                    error!(error, "video rendition session error; resetting session to recover on next keyframe");
                                    worker_telemetry.record_error(error);
                                    active_session = None;
                                    pending_audio.clear();
                                    last_emitted_video_pts.fill(None);
                                    continue;
                                }
                            };
                            if decoded_count > 0 {
                                worker_telemetry
                                    .decoded_frames
                                    .fetch_add(decoded_count, Ordering::Relaxed);
                            }
                            let max_video_lag_ticks = max_video_lag_units(
                                session_timestamp_input,
                                worker_config.frame_rate_millihertz,
                            );
                            emit_encoded_frames(
                                emitted,
                                &active_mask,
                                &mut last_emitted_video_pts,
                                &mut pending_audio,
                                max_video_lag_ticks,
                                &event_tx,
                                &worker_telemetry,
                            )?;
                        } else if is_supported_audio(access_unit.stream_type) {
                            let newest_audio_pts = access_unit.pts;
                            if pending_audio.len() >= worker_config.queue_capacity {
                                pending_audio.pop_front();
                                worker_telemetry
                                    .dropped_audio_frames
                                    .fetch_add(1, Ordering::Relaxed);
                                warn!("rendition audio alignment queue reached its bound");
                            }
                            pending_audio.push_back(access_unit);
                            // Bound audio hold even when all transcoded video
                            // rungs are temporarily lagging behind ingest by
                            // more than one video frame (`[P0-05]`).
                            let max_video_lag_ticks = max_video_lag_units(
                                session_timestamp_input,
                                worker_config.frame_rate_millihertz,
                            );
                            let bounded_cutoff = newest_audio_pts.saturating_sub(max_video_lag_ticks);
                            while pending_audio
                                .front()
                                .is_some_and(|audio| audio.pts <= bounded_cutoff)
                            {
                                let audio = pending_audio.pop_front().expect("front was present");
                                event_tx
                                    .blocking_send(RenditionEvent::Audio(audio))
                                    .map_err(|_| "rendition packaging stopped".to_owned())?;
                            }
                        }
                    }
                }
            }

            if let Some((_, mut session)) = active_session.take() {
                let max_video_lag_ticks = max_video_lag_units(
                    session_timestamp_input,
                    worker_config.frame_rate_millihertz,
                );
                let _ = flush_and_emit(
                    session.as_mut(),
                    &mut pending_audio,
                    &mut last_emitted_video_pts,
                    max_video_lag_ticks,
                    &event_tx,
                    &worker_telemetry,
                );
            }
            Ok(())
        })();

        if let Err(error) = result {
            worker_telemetry.record_error(error.clone());
            if let Some(ready_tx) = ready_tx.take() {
                let _ = ready_tx.send(Err(error.clone()));
            }
            error!(error, "adaptive video rendition pipeline stopped");
        }
    });

    ready_rx
        .await
        .map_err(|_| "rendition pipeline worker exited during startup".to_owned())??;

    Ok(StartedRenditionPipeline {
        sink: Arc::new(PipelineAccessUnitSink::new(input_tx)),
        telemetry,
        idr_requested,
    })
}

fn build_segmenters(
    targets: &[RenditionTarget],
    playlists: &Arc<Playlists>,
    publisher: &Arc<dyn Fmp4PartPublisher>,
    timestamp_input: TimestampInput,
    min_part_ms: u32,
    source_epoch: Option<u64>,
    frame_rate_millihertz: u32,
) -> Vec<Fmp4Segmenter> {
    targets
        .iter()
        .map(|target| {
            let mut segmenter = Fmp4Segmenter::new_publish_only(
                target.spec.stream_id,
                target.stream_idx,
                playlists.clone(),
                timestamp_input,
                min_part_ms,
                publisher.clone(),
            );
            segmenter.set_nominal_video_frame_rate_millihertz(frame_rate_millihertz);
            let session_epoch = publisher
                .begin_ingest_session(target.spec.stream_id)
                .or(source_epoch);
            if let Some(epoch) = session_epoch {
                segmenter.set_source_epoch(epoch);
            }
            segmenter
        })
        .collect()
}

fn select_active_targets(
    renditions: &[RenditionSpec],
    source: SourceVideoFormat,
) -> Vec<Option<RenditionSpec>> {
    renditions
        .iter()
        .map(|spec| {
            if spec.width <= source.width && spec.height <= source.height {
                Some(*spec)
            } else {
                warn!(
                    stream_id = spec.stream_id,
                    rendition_width = spec.width,
                    rendition_height = spec.height,
                    source_width = source.width,
                    source_height = source.height,
                    "skipping rendition larger than live source to avoid upscaling"
                );
                None
            }
        })
        .collect()
}

fn max_video_lag_units(timestamp_input: TimestampInput, frame_rate_millihertz: u32) -> u64 {
    let fps_mhz = u64::from(frame_rate_millihertz.max(1));
    match timestamp_input {
        TimestampInput::Ticks90Khz => (90_000_000u64 / fps_mhz).max(1),
        TimestampInput::Millis | TimestampInput::MillisAbsolute => (1_000_000u64 / fps_mhz).max(1),
    }
}

fn should_dispatch_idr_request(
    idr_requested: &AtomicBool,
    last_forced_idr: &mut Option<Instant>,
    now: Instant,
) -> bool {
    if !idr_requested.swap(false, Ordering::AcqRel) {
        return false;
    }
    if last_forced_idr
        .is_some_and(|prev| now.saturating_duration_since(prev) < MIN_IDR_REQUEST_INTERVAL)
    {
        return false;
    }
    *last_forced_idr = Some(now);
    true
}

fn emit_encoded_frames(
    emitted: Vec<EncodedRenditionFrame>,
    active_mask: &[bool],
    last_emitted_video_pts: &mut [Option<u64>],
    pending_audio: &mut VecDeque<AccessUnit>,
    max_video_lag_ticks: u64,
    event_tx: &mpsc::Sender<RenditionEvent>,
    telemetry: &TranscoderTelemetry,
) -> Result<(), String> {
    if emitted.is_empty() {
        return Ok(());
    }
    for frame in emitted {
        telemetry.encoded_frames.fetch_add(1, Ordering::Relaxed);
        if let Some(counter) = telemetry.per_rendition_frames.get(frame.rendition_index) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(slot) = last_emitted_video_pts.get_mut(frame.rendition_index) {
            let pts = frame.access_unit.pts;
            *slot = Some(slot.map_or(pts, |prev| prev.max(pts)));
        }
        event_tx
            .blocking_send(RenditionEvent::Video {
                rendition_index: frame.rendition_index,
                access_unit: frame.access_unit,
            })
            .map_err(|_| "rendition packaging stopped".to_owned())?;
    }

    let mut active_rungs = 0usize;
    let mut min_emitted_pts: Option<u64> = None;
    let mut max_emitted_pts: Option<u64> = None;
    let mut all_active_emitted = true;
    for (index, &active) in active_mask.iter().enumerate() {
        if !active {
            continue;
        }
        active_rungs += 1;
        match last_emitted_video_pts.get(index).copied().flatten() {
            Some(pts) => {
                min_emitted_pts = Some(min_emitted_pts.map_or(pts, |prev| prev.min(pts)));
                max_emitted_pts = Some(max_emitted_pts.map_or(pts, |prev| prev.max(pts)));
            }
            None => {
                all_active_emitted = false;
            }
        }
    }
    if active_rungs > 0 {
        // Never delay audio behind a stalled or lagging transcoded video rung
        // by more than `max_video_lag_ticks` (1 video frame, `[P0-05]`).
        let bounded_cutoff = max_emitted_pts.map(|max_pts| max_pts.saturating_sub(max_video_lag_ticks));
        let audio_cutoff = match (all_active_emitted.then_some(min_emitted_pts).flatten(), bounded_cutoff) {
            (Some(min_pts), Some(bound)) => Some(min_pts.max(bound)),
            (Some(min_pts), None) => Some(min_pts),
            (None, Some(bound)) => Some(bound),
            (None, None) => None,
        };
        if let Some(audio_cutoff) = audio_cutoff {
            while pending_audio
                .front()
                .is_some_and(|audio| audio.pts <= audio_cutoff)
            {
                let audio = pending_audio.pop_front().expect("front was present");
                event_tx
                    .blocking_send(RenditionEvent::Audio(audio))
                    .map_err(|_| "rendition packaging stopped".to_owned())?;
            }
        }
    }
    Ok(())
}

fn flush_and_emit(
    session: &mut dyn VideoTranscoderSession,
    pending_audio: &mut VecDeque<AccessUnit>,
    last_emitted_video_pts: &mut [Option<u64>],
    max_video_lag_ticks: u64,
    event_tx: &mpsc::Sender<RenditionEvent>,
    telemetry: &TranscoderTelemetry,
) -> Result<(), String> {
    let active_mask = session.active_rendition_mask().to_vec();
    let flushed = session.flush()?;
    emit_encoded_frames(
        flushed,
        &active_mask,
        last_emitted_video_pts,
        pending_audio,
        max_video_lag_ticks,
        event_tx,
        telemetry,
    )?;
    drain_all_audio(pending_audio, event_tx)
}

fn drain_all_audio(
    pending_audio: &mut VecDeque<AccessUnit>,
    event_tx: &mpsc::Sender<RenditionEvent>,
) -> Result<(), String> {
    while let Some(audio) = pending_audio.pop_front() {
        event_tx
            .blocking_send(RenditionEvent::Audio(audio))
            .map_err(|_| "rendition packaging stopped".to_owned())?;
    }
    Ok(())
}

/// Match a decoded hardware frame's PTS against queued input frame timings,
/// supporting B-frame reordering safely while keeping the queue bounded.
pub fn take_matching_timing(
    pending: &mut VecDeque<VideoFrameTiming>,
    decoded_pts: u64,
) -> Option<VideoFrameTiming> {
    if let Some(pos) = pending.iter().position(|timing| timing.pts == decoded_pts) {
        pending.remove(pos)
    } else {
        pending.pop_front()
    }
}

fn parse_positive_u64(value: &str, label: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .map_err(|error| format!("invalid rendition {label} {value}: {error}"))
        .and_then(|parsed| {
            (parsed > 0)
                .then_some(parsed)
                .ok_or_else(|| format!("rendition {label} must be positive"))
        })
}

fn parse_positive_u32(value: &str, label: &str) -> Result<u32, String> {
    value
        .parse::<u32>()
        .map_err(|error| format!("invalid rendition {label} {value}: {error}"))
        .and_then(|parsed| {
            (parsed > 0)
                .then_some(parsed)
                .ok_or_else(|| format!("rendition {label} must be positive"))
        })
}

fn parse_positive_u16(value: &str, label: &str) -> Result<u16, String> {
    value
        .parse::<u16>()
        .map_err(|error| format!("invalid rendition {label} {value}: {error}"))
        .and_then(|parsed| {
            (parsed > 0)
                .then_some(parsed)
                .ok_or_else(|| format!("rendition {label} must be positive"))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fmp4_bridge::PublishedFmp4Part;
    use access_unit::PSI_STREAM_AAC;
    use std::sync::Mutex;

    struct RecordingPublisher {
        sessions: Mutex<Vec<(u64, u64)>>,
        next_epoch: AtomicU64,
        parts: Mutex<Vec<PublishedFmp4Part>>,
    }

    impl RecordingPublisher {
        fn new() -> Self {
            Self {
                sessions: Mutex::new(Vec::new()),
                next_epoch: AtomicU64::new(100),
                parts: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl Fmp4PartPublisher for RecordingPublisher {
        async fn publish_fmp4_part(&self, part: PublishedFmp4Part) -> Result<(), String> {
            self.parts.lock().unwrap().push(part);
            Ok(())
        }

        fn begin_ingest_session(&self, stream_id: u64) -> Option<u64> {
            let epoch = self.next_epoch.fetch_add(1, Ordering::Relaxed);
            self.sessions.lock().unwrap().push((stream_id, epoch));
            Some(epoch)
        }
    }

    #[test]
    fn parses_four_and_five_field_rendition_specs() {
        let h264: RenditionSpec = "101:1920x1080:7000000:8000000".parse().unwrap();
        assert_eq!(h264.codec, VideoCodec::H264);
        assert_eq!(
            h264.hls_rendition_argument(1, 59_940),
            "1:101:8000000:7000000:1920x1080:59940"
        );

        let h265: RenditionSpec = "102:1280x720:3000000:4000000:hevc".parse().unwrap();
        assert_eq!(h265.codec, VideoCodec::H265);
        assert_eq!(h265.stream_id, 102);
    }

    #[test]
    fn matches_b_frame_reordered_timings_by_pts() {
        let mut queue = VecDeque::from([
            VideoFrameTiming {
                key: true,
                pts: 9_000,
                dts: 3_000,
                id: 1,
            },
            VideoFrameTiming {
                key: false,
                pts: 18_000,
                dts: 6_000,
                id: 2,
            },
            VideoFrameTiming {
                key: false,
                pts: 12_000,
                dts: 9_000,
                id: 3,
            },
        ]);
        let first = take_matching_timing(&mut queue, 9_000).unwrap();
        assert_eq!(first.id, 1);
        let second = take_matching_timing(&mut queue, 12_000).unwrap();
        assert_eq!(second.id, 3);
        let third = take_matching_timing(&mut queue, 18_000).unwrap();
        assert_eq!(third.id, 2);
        assert!(queue.is_empty());
    }

    #[test]
    fn filters_upscaling_rungs_against_live_source() {
        let renditions = vec![
            "101:1920x1080:7000000:8000000".parse().unwrap(),
            "102:1280x720:3500000:4000000".parse().unwrap(),
            "103:854x480:1500000:2000000".parse().unwrap(),
        ];
        let source = SourceVideoFormat {
            width: 1_280,
            height: 720,
            frame_rate_millihertz: 30_000,
            codec: VideoCodec::H264,
            bit_depth: 8,
        };
        let active = select_active_targets(&renditions, source);
        assert!(active[0].is_none());
        assert!(active[1].is_some());
        assert!(active[2].is_some());
    }

    #[tokio::test]
    async fn passthrough_pipeline_handles_session_lifecycle_and_telemetry() {
        let (playlists, _chunks, _m3u8) = playlists::Playlists::new(playlists::Options::default());
        let publisher = Arc::new(RecordingPublisher::new());
        let config = RenditionPipelineConfig {
            source_stream_id: 1,
            backend: TranscodeBackendKind::Passthrough,
            source_width: 1_920,
            source_height: 1_080,
            auto_probe_source: true,
            frame_rate_millihertz: 30_000,
            bit_depth: 8,
            hardware_id: None,
            multicore_joint_mode: false,
            queue_capacity: 32,
            derived_only: false,
            ingest_protocols: vec!["srt", "rist"],
            renditions: vec![
                "101:1280x720:3500000:4000000".parse().unwrap(),
                "102:854x480:1500000:2000000".parse().unwrap(),
            ],
        };
        let targets = vec![
            RenditionTarget {
                spec: config.renditions[0],
                stream_idx: 1,
            },
            RenditionTarget {
                spec: config.renditions[1],
                stream_idx: 2,
            },
        ];

        let started = start_rendition_pipeline(
            config,
            targets,
            Arc::new(PassthroughBackend),
            playlists,
            publisher.clone(),
            50,
        )
        .await
        .unwrap();

        started
            .sink
            .begin_session(TimestampInput::Ticks90Khz, Some(42))
            .await
            .unwrap();
        started
            .sink
            .push_access_unit(AccessUnit {
                key: true,
                pts: 90_000,
                dts: 90_000,
                data: Bytes::from_static(&[0x00, 0x00, 0x00, 0x01, 0x65, 0x88]),
                stream_type: PSI_STREAM_H264,
                id: 1,
            })
            .await
            .unwrap();
        started
            .sink
            .push_access_unit(AccessUnit {
                key: true,
                pts: 90_000,
                dts: 90_000,
                data: Bytes::from_static(&[0xff, 0xf1, 0x50, 0x80, 0x01, 0x7f, 0xfc]),
                stream_type: PSI_STREAM_AAC,
                id: 2,
            })
            .await
            .unwrap();
        // Non-audio metadata PID should be ignored without affecting audio alignment.
        started
            .sink
            .push_access_unit(AccessUnit {
                key: false,
                pts: 90_000,
                dts: 90_000,
                data: Bytes::from_static(b"scte35"),
                stream_type: 0x86,
                id: 3,
            })
            .await
            .unwrap();
        started.sink.finish().await.unwrap();

        // Give the background worker a moment to process FinishSession.
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let snapshot = started.telemetry.snapshot();
        assert_eq!(snapshot.backend, "passthrough");
        assert_eq!(snapshot.state, "idle");
        assert_eq!(snapshot.sessions_started, 1);
        assert_eq!(snapshot.sessions_finished, 1);
        assert_eq!(snapshot.decoded_frames, 1);
        assert_eq!(snapshot.encoded_frames, 2);
        assert_eq!(snapshot.dropped_audio_frames, 0);
        assert_eq!(snapshot.ingest_protocols, vec!["srt", "rist"]);
        // Exactly one session epoch per derived rendition (no bogus pre-connect epochs).
        assert_eq!(publisher.sessions.lock().unwrap().len(), 2);
    }

    #[test]
    fn staggered_multi_rung_emissions_still_drain_aligned_audio() {
        let config = RenditionPipelineConfig {
            source_stream_id: 1,
            backend: TranscodeBackendKind::Passthrough,
            source_width: 1_920,
            source_height: 1_080,
            auto_probe_source: true,
            frame_rate_millihertz: 30_000,
            bit_depth: 8,
            hardware_id: None,
            multicore_joint_mode: false,
            queue_capacity: 16,
            derived_only: false,
            ingest_protocols: vec!["srt"],
            renditions: vec![
                "101:1280x720:3500000:4000000".parse().unwrap(),
                "102:854x480:1500000:2000000".parse().unwrap(),
            ],
        };
        let telemetry = TranscoderTelemetry::new(&config);
        let (tx, mut rx) = mpsc::channel(16);
        let active_mask = [true, true];
        let mut last_pts = [None, None];
        let mut pending_audio = VecDeque::from([
            AccessUnit {
                key: true,
                pts: 90_000,
                dts: 90_000,
                data: Bytes::from_static(&[0xff, 0xf1]),
                stream_type: PSI_STREAM_AAC,
                id: 1,
            },
            AccessUnit {
                key: true,
                pts: 93_000,
                dts: 93_000,
                data: Bytes::from_static(&[0xff, 0xf1]),
                stream_type: PSI_STREAM_AAC,
                id: 2,
            },
        ]);

        // Rung 0 emits PTS 90_000 first; rung 1 has not emitted yet, so audio stays buffered.
        let max_video_lag_ticks = max_video_lag_units(TimestampInput::Ticks90Khz, 30_000);
        emit_encoded_frames(
            vec![EncodedRenditionFrame {
                rendition_index: 0,
                access_unit: AccessUnit {
                    key: true,
                    pts: 90_000,
                    dts: 90_000,
                    data: Bytes::from_static(&[0, 0, 0, 1, 0x65]),
                    stream_type: PSI_STREAM_H264,
                    id: 10,
                },
            }],
            &active_mask,
            &mut last_pts,
            &mut pending_audio,
            max_video_lag_ticks,
            &tx,
            &telemetry,
        )
        .unwrap();
        assert_eq!(pending_audio.len(), 2);

        // Next call: rung 1 emits PTS 90_000 alone (staggered). Persistent tracking drains audio <= 90_000!
        emit_encoded_frames(
            vec![EncodedRenditionFrame {
                rendition_index: 1,
                access_unit: AccessUnit {
                    key: true,
                    pts: 90_000,
                    dts: 90_000,
                    data: Bytes::from_static(&[0, 0, 0, 1, 0x65]),
                    stream_type: PSI_STREAM_H264,
                    id: 11,
                },
            }],
            &active_mask,
            &mut last_pts,
            &mut pending_audio,
            max_video_lag_ticks,
            &tx,
            &telemetry,
        )
        .unwrap();
        assert_eq!(pending_audio.len(), 1);
        assert_eq!(pending_audio.front().unwrap().pts, 93_000);

        let mut drained = 0;
        while rx.try_recv().is_ok() {
            drained += 1;
        }
        assert_eq!(drained, 3); // 2 video + 1 aligned audio
    }

    #[test]
    fn audio_hold_is_bounded_when_one_transcoded_rung_lags() {
        let config = RenditionPipelineConfig {
            source_stream_id: 1,
            backend: TranscodeBackendKind::Passthrough,
            source_width: 1_920,
            source_height: 1_080,
            auto_probe_source: true,
            frame_rate_millihertz: 30_000,
            bit_depth: 8,
            hardware_id: None,
            multicore_joint_mode: false,
            queue_capacity: 16,
            derived_only: false,
            ingest_protocols: vec!["srt"],
            renditions: vec![
                "101:1280x720:3500000:4000000".parse().unwrap(),
                "102:854x480:1500000:2000000".parse().unwrap(),
            ],
        };
        let telemetry = TranscoderTelemetry::new(&config);
        let (tx, mut rx) = mpsc::channel(16);
        let active_mask = [true, true];
        let mut last_pts = [Some(90_000), None];
        let mut pending_audio = VecDeque::from([
            AccessUnit {
                key: true,
                pts: 90_000,
                dts: 90_000,
                data: Bytes::from_static(&[0xff, 0xf1]),
                stream_type: PSI_STREAM_AAC,
                id: 1,
            },
            AccessUnit {
                key: true,
                pts: 93_000,
                dts: 93_000,
                data: Bytes::from_static(&[0xff, 0xf1]),
                stream_type: PSI_STREAM_AAC,
                id: 2,
            },
            AccessUnit {
                key: true,
                pts: 96_000,
                dts: 96_000,
                data: Bytes::from_static(&[0xff, 0xf1]),
                stream_type: PSI_STREAM_AAC,
                id: 3,
            },
        ]);
        let max_video_lag_ticks = max_video_lag_units(TimestampInput::Ticks90Khz, 30_000);
        // Rung 0 advances to 96_000 while rung 1 is stalled (None): audio <= 93_000 must drain!
        emit_encoded_frames(
            vec![EncodedRenditionFrame {
                rendition_index: 0,
                access_unit: AccessUnit {
                    key: false,
                    pts: 96_000,
                    dts: 96_000,
                    data: Bytes::from_static(&[0, 0, 0, 1, 0x41]),
                    stream_type: PSI_STREAM_H264,
                    id: 12,
                },
            }],
            &active_mask,
            &mut last_pts,
            &mut pending_audio,
            max_video_lag_ticks,
            &tx,
            &telemetry,
        )
        .unwrap();
        assert_eq!(pending_audio.len(), 1);
        assert_eq!(pending_audio.front().unwrap().pts, 96_000);
        let mut drained_audio = 0;
        while let Ok(ev) = rx.try_recv() {
            if matches!(ev, RenditionEvent::Audio(_)) {
                drained_audio += 1;
            }
        }
        assert_eq!(drained_audio, 2);
    }

    #[test]
    fn idr_on_demand_requests_are_rate_limited() {
        let flag = AtomicBool::new(false);
        let mut last = None;
        let t0 = Instant::now();
        assert!(!should_dispatch_idr_request(&flag, &mut last, t0));

        flag.store(true, Ordering::Release);
        assert!(should_dispatch_idr_request(&flag, &mut last, t0));
        assert!(!flag.load(Ordering::Acquire));

        // Second request within 250 ms is suppressed.
        flag.store(true, Ordering::Release);
        assert!(!should_dispatch_idr_request(
            &flag,
            &mut last,
            t0 + Duration::from_millis(100)
        ));

        // Request at >= 250 ms is honored.
        flag.store(true, Ordering::Release);
        assert!(should_dispatch_idr_request(
            &flag,
            &mut last,
            t0 + MIN_IDR_REQUEST_INTERVAL
        ));
    }

    #[tokio::test]
    async fn ten_rendition_ladder_publishes_all_rungs_and_reconfigures_across_reconnects() {
        const H264_SPS_720P: &[u8] = &[
            0x67, 0x42, 0xc0, 0x1f, 0xda, 0x01, 0x40, 0x16, 0xec, 0x05, 0xa8, 0x08, 0x08, 0x0a,
            0x00, 0x00, 0x03, 0x00, 0x02, 0x00, 0x00, 0x03, 0x00, 0x65, 0x1e, 0x30, 0x65, 0x40,
        ];
        const H264_SPS_360P: &[u8] = &[
            0x67, 0x42, 0xc0, 0x1e, 0xda, 0x02, 0x80, 0xbf, 0xe5, 0xc0, 0x5a, 0x80, 0x80, 0x80,
            0xa0, 0x00, 0x00, 0x03, 0x00, 0x20, 0x00, 0x00, 0x06, 0x51, 0xe2, 0xc5, 0xd4,
        ];
        const H264_PPS: &[u8] = &[0x68, 0xce, 0x3c, 0x80];
        const H264_IDR: &[u8] = &[0x65, 0x88, 0x84, 0x00];
        const H264_NON_IDR: &[u8] = &[0x41, 0x9a, 0x22];

        fn annex_b(nalus: &[&[u8]]) -> Bytes {
            let mut buf = Vec::new();
            for nalu in nalus {
                buf.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
                buf.extend_from_slice(nalu);
            }
            Bytes::from(buf)
        }

        // 1) All 10 rungs active on a 4K-configured source (auto_probe_source = false):
        let ten_rungs: Vec<RenditionSpec> = [
            "101:3840x2160:12000000:14000000",
            "102:2560x1440:9000000:10500000",
            "103:1920x1080:6000000:7200000",
            "104:1600x900:4500000:5400000",
            "105:1280x720:3200000:3800000",
            "106:1024x576:2200000:2600000",
            "107:960x540:1800000:2200000",
            "108:854x480:1400000:1700000",
            "109:640x360:900000:1100000",
            "110:426x240:500000:650000",
        ]
        .into_iter()
        .map(|s| s.parse().unwrap())
        .collect();

        let (playlists, _, _) = playlists::Playlists::new(playlists::Options::default());
        let publisher = Arc::new(RecordingPublisher::new());
        let config = RenditionPipelineConfig {
            source_stream_id: 1,
            backend: TranscodeBackendKind::Passthrough,
            source_width: 3_840,
            source_height: 2_160,
            auto_probe_source: false,
            frame_rate_millihertz: 30_000,
            bit_depth: 8,
            hardware_id: None,
            multicore_joint_mode: false,
            queue_capacity: 64,
            derived_only: false,
            ingest_protocols: vec!["srt", "rist"],
            renditions: ten_rungs.clone(),
        };
        let targets: Vec<RenditionTarget> = ten_rungs
            .iter()
            .enumerate()
            .map(|(i, spec)| RenditionTarget {
                spec: *spec,
                stream_idx: i + 1,
            })
            .collect();

        let started = start_rendition_pipeline(
            config,
            targets,
            Arc::new(PassthroughBackend),
            playlists,
            publisher.clone(),
            50,
        )
        .await
        .unwrap();

        // Simulate two consecutive ingest sessions (e.g. SRT followed by RIST reconnect).
        for session_idx in 0u64..2 {
            started
                .sink
                .begin_session(TimestampInput::Ticks90Khz, Some(10 + session_idx))
                .await
                .unwrap();
            for frame in 0u64..6 {
                let pts = frame * 3_000;
                let data = if frame == 0 {
                    annex_b(&[H264_SPS_720P, H264_PPS, H264_IDR])
                } else {
                    annex_b(&[H264_NON_IDR])
                };
                started
                    .sink
                    .push_access_unit(AccessUnit {
                        key: frame == 0,
                        pts,
                        dts: pts,
                        data,
                        stream_type: PSI_STREAM_H264,
                        id: session_idx * 100 + frame + 1,
                    })
                    .await
                    .unwrap();
            }
            started.sink.finish().await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;

        let snap = started.telemetry.snapshot();
        assert_eq!(snap.sessions_started, 2);
        assert_eq!(snap.sessions_finished, 2);
        assert_eq!(snap.decoded_frames, 12);
        assert_eq!(snap.encoded_frames, 120); // 12 frames * 10 rungs
        assert_eq!(snap.errors, 0);
        assert_eq!(snap.renditions.len(), 10);
        assert!(snap.renditions.iter().all(|r| r.active && r.encoded_frames == 12));

        let published_streams: HashSet<u64> = publisher
            .parts
            .lock()
            .unwrap()
            .iter()
            .map(|part| part.stream_id)
            .collect();
        for sid in 101u64..=110 {
            assert!(
                published_streams.contains(&sid),
                "expected published fMP4 parts for rendition stream {sid}"
            );
        }

        // 2) Auto-probe live resolution switch (720p -> 360p) skips upscaling rungs cleanly:
        let (playlists2, _, _) = playlists::Playlists::new(playlists::Options::default());
        let publisher2 = Arc::new(RecordingPublisher::new());
        let probe_config = RenditionPipelineConfig {
            source_stream_id: 1,
            backend: TranscodeBackendKind::Passthrough,
            source_width: 3_840,
            source_height: 2_160,
            auto_probe_source: true,
            frame_rate_millihertz: 30_000,
            bit_depth: 8,
            hardware_id: None,
            multicore_joint_mode: false,
            queue_capacity: 64,
            derived_only: false,
            ingest_protocols: vec!["srt", "rist"],
            renditions: ten_rungs.clone(),
        };
        let targets2: Vec<RenditionTarget> = ten_rungs
            .iter()
            .enumerate()
            .map(|(i, spec)| RenditionTarget {
                spec: *spec,
                stream_idx: i + 1,
            })
            .collect();
        let probed = start_rendition_pipeline(
            probe_config,
            targets2,
            Arc::new(PassthroughBackend),
            playlists2,
            publisher2,
            50,
        )
        .await
        .unwrap();
        probed
            .sink
            .begin_session(TimestampInput::Ticks90Khz, Some(1))
            .await
            .unwrap();
        probed
            .sink
            .push_access_unit(AccessUnit {
                key: true,
                pts: 0,
                dts: 0,
                data: annex_b(&[H264_SPS_720P, H264_PPS, H264_IDR]),
                stream_type: PSI_STREAM_H264,
                id: 1,
            })
            .await
            .unwrap();
        probed
            .sink
            .push_access_unit(AccessUnit {
                key: true,
                pts: 3_000,
                dts: 3_000,
                data: annex_b(&[H264_SPS_360P, H264_PPS, H264_IDR]),
                stream_type: PSI_STREAM_H264,
                id: 2,
            })
            .await
            .unwrap();
        probed.sink.finish().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;

        let snap2 = probed.telemetry.snapshot();
        assert_eq!(snap2.source_width, 640);
        assert_eq!(snap2.source_height, 360);
        assert_eq!(snap2.reconfigurations, 1);
        assert_eq!(snap2.errors, 0);
        // 720p frame emitted 6 rungs (105..=110); 360p frame emitted 2 rungs (109, 110) => 8 encoded frames.
        assert_eq!(snap2.encoded_frames, 8);
    }

    #[tokio::test]
    async fn stale_session_finish_and_media_never_interrupt_newer_session() {
        const H264_SPS_720P: &[u8] = &[
            0x67, 0x42, 0xc0, 0x1f, 0xda, 0x01, 0x40, 0x16, 0xec, 0x05, 0xa8, 0x08, 0x08, 0x0a,
            0x00, 0x00, 0x03, 0x00, 0x02, 0x00, 0x00, 0x03, 0x00, 0x65, 0x1e, 0x30, 0x63, 0x2c,
        ];
        const H264_PPS: &[u8] = &[0x68, 0xce, 0x3c, 0x80];
        const H264_IDR: &[u8] = &[0x65, 0x88, 0x84, 0x00];
        let mut frame = Vec::new();
        for nalu in [H264_SPS_720P, H264_PPS, H264_IDR] {
            frame.extend_from_slice(&[0, 0, 0, 1]);
            frame.extend_from_slice(nalu);
        }
        let frame_bytes = Bytes::from(frame);

        let (playlists, _, _) = playlists::Playlists::new(playlists::Options::default());
        let publisher = Arc::new(RecordingPublisher::new());
        let spec: RenditionSpec = "101:1280x720:3000000:3600000".parse().unwrap();
        let config = RenditionPipelineConfig {
            source_stream_id: 1,
            backend: TranscodeBackendKind::Passthrough,
            source_width: 1280,
            source_height: 720,
            auto_probe_source: false,
            frame_rate_millihertz: 30_000,
            bit_depth: 8,
            hardware_id: None,
            multicore_joint_mode: false,
            queue_capacity: 32,
            derived_only: false,
            ingest_protocols: vec!["rist", "srt"],
            renditions: vec![spec],
        };
        let targets = vec![RenditionTarget { spec, stream_idx: 1 }];
        let started = start_rendition_pipeline(
            config,
            targets,
            Arc::new(PassthroughBackend),
            playlists,
            publisher,
            50,
        )
        .await
        .unwrap();

        let old_token = started
            .sink
            .begin_session_with_token(TimestampInput::Ticks90Khz, Some(100))
            .await
            .unwrap();
        let new_token = started
            .sink
            .begin_session_with_token(TimestampInput::Ticks90Khz, Some(200))
            .await
            .unwrap();
        assert_ne!(old_token, new_token);

        // Stale RIST/SRT session times out and tries to push trailing AU + finish AFTER new session started.
        started
            .sink
            .push_access_unit_for_session(
                old_token,
                AccessUnit {
                    key: true,
                    pts: 0,
                    dts: 0,
                    data: frame_bytes.clone(),
                    stream_type: PSI_STREAM_H264,
                    id: 1,
                },
            )
            .await
            .unwrap();
        started.sink.finish_session(old_token).await.unwrap();

        // Active session continues undisturbed.
        started
            .sink
            .push_access_unit_for_session(
                new_token,
                AccessUnit {
                    key: true,
                    pts: 3_000,
                    dts: 3_000,
                    data: frame_bytes,
                    stream_type: PSI_STREAM_H264,
                    id: 2,
                },
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;

        let snap = started.telemetry.snapshot();
        assert_eq!(snap.state, "active");
        assert_eq!(snap.sessions_started, 2);
        assert_eq!(snap.sessions_finished, 0);
        assert_eq!(snap.decoded_frames, 1);
        assert_eq!(snap.encoded_frames, 1);
        assert_eq!(snap.errors, 0);

        started.sink.finish_session(new_token).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        assert_eq!(started.telemetry.snapshot().sessions_finished, 1);
    }
}
