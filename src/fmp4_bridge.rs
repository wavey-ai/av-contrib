//! MPEG-TS to fragmented MP4 bridge for browser HLS playback.
//!
//! SRT and RIST ingest deliver MPEG-TS byte chunks. hls.js can parse MPEG-TS
//! when segments are cut by a muxer, but arbitrary network/cache chunks are
//! not valid HLS media fragments. This bridge demuxes H.264 access units,
//! boxes them as fMP4/CMAF parts, and updates the shared playlist cache.

use access_unit::aac::{parse_adts_frame, split_adts_frames};
use access_unit::flac::decode_frame_header;
use access_unit::h264::{detect_framing as detect_h264_framing, Framing as H264Framing};
use access_unit::{
    detect_audio, AccessUnit, AudioType, PSI_STREAM_AAC, PSI_STREAM_H264, PSI_STREAM_MPEG4_AAC,
    PSI_STREAM_PRIVATE_DATA,
};
use boxer::fmp4::{
    box_fmp4_with_init_and_audio_config, opus_packet_info, AdtsHeader, AudioTrackConfig,
    AvcDecoderConfigurationRecord, Config, PcmAudioConfig, PcmSampleKind,
};
use bytes::{Bytes, BytesMut};
use h264::{
    Bitstream, Decode, NALUnit, SequenceParameterSet, NAL_UNIT_TYPE_CODED_SLICE_OF_IDR_PICTURE,
    NAL_UNIT_TYPE_MASK, NAL_UNIT_TYPE_PICTURE_PARAMETER_SET, NAL_UNIT_TYPE_SEQUENCE_PARAMETER_SET,
    NAL_UNIT_TYPE_SUPPLEMENTAL_ENHANCEMENT_INFORMATION,
};
use mpeg2ts_reader::demultiplex::{self, FilterChangeset};
use mpeg2ts_reader::packet_filter_switch;
use mpeg2ts_reader::pes;
use mpeg2ts_reader::psi;
use mpeg2ts_reader::StreamType;
use playlists::Playlists;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tracing::{debug, error, info, warn};

const TICKS_PER_SECOND: u64 = 90_000;
pub const DEFAULT_MIN_PART_MS: u32 = 50;
const MAX_PART_MS_WITHOUT_KEY: u32 = 2_000;

/// Whether new segmenters close a video part as soon as its last access unit
/// brings it to the part target, rather than when the next access unit
/// arrives. The contributor sets it once at start from
/// `--fmp4-flush-on-complete`; a segmenter reads it when it is made.
static DEFAULT_FLUSH_ON_COMPLETE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

/// Two frame intervals that differ by at most this many ticks are the same
/// frame rate. Millisecond timestamps (RTMP, FLV) of a constant rate differ by
/// 1 ms (90 ticks) from frame to frame: 33, 33, 34 ms at 30 fps.
const STEADY_FRAME_TOLERANCE_TICKS: u64 = 180;

/// Set whether segmenters made from now on cut a video part on completion.
pub fn set_default_flush_on_complete(enabled: bool) {
    DEFAULT_FLUSH_ON_COMPLETE.store(enabled, std::sync::atomic::Ordering::Relaxed);
}

/// Whether segmenters made now cut a video part on completion.
pub fn default_flush_on_complete() -> bool {
    DEFAULT_FLUSH_ON_COMPLETE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Default nominal video frame duration in 90 kHz ticks (`0` = unset) so
/// segmenters can flush frames 1 and 2 immediately without waiting for a
/// 3-frame warmup when the source frame rate is known (`[P1-10]`).
static DEFAULT_NOMINAL_VIDEO_FRAME_TICKS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Set the default nominal video frame duration in 90 kHz ticks for new
/// segmenters (`None` disables the startup nominal seed).
pub fn set_default_nominal_video_frame_ticks(ticks: Option<u64>) {
    DEFAULT_NOMINAL_VIDEO_FRAME_TICKS.store(
        ticks.unwrap_or(0),
        std::sync::atomic::Ordering::Relaxed,
    );
}

/// Default nominal video frame duration in 90 kHz ticks, if configured.
pub fn default_nominal_video_frame_ticks() -> Option<u64> {
    match DEFAULT_NOMINAL_VIDEO_FRAME_TICKS.load(std::sync::atomic::Ordering::Relaxed) {
        0 => None,
        ticks => Some(ticks),
    }
}

/// Shortest audio-only part of new segmenters, in microseconds, when it is
/// not their `min_part_ms`; `u64::MAX` for unset. The contributor sets it
/// once at start from `--audio-part` (or `--fmp4-part-ms`), so that the
/// audio-only parts of a stream that comes in through a video ingest (RTMP,
/// SRT, RIST, MPEG-TS) are cut to the audio part size that the stamper
/// declares, not to the video part size.
static DEFAULT_AUDIO_ONLY_PART_US: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);

/// Set the shortest audio-only part of segmenters made from now on: `0`
/// closes a part on every audio access unit. `None` leaves it at the
/// segmenter's `min_part_ms`.
pub fn set_default_audio_only_part_us(part_us: Option<u64>) {
    DEFAULT_AUDIO_ONLY_PART_US.store(
        part_us.unwrap_or(u64::MAX),
        std::sync::atomic::Ordering::Relaxed,
    );
}

/// The shortest audio-only part of a segmenter made now, if set.
pub fn default_audio_only_part_us() -> Option<u64> {
    let part_us = DEFAULT_AUDIO_ONLY_PART_US.load(std::sync::atomic::Ordering::Relaxed);
    (part_us != u64::MAX).then_some(part_us)
}
const MAX_PENDING_AUS_WITHOUT_CONFIG: usize = 180;
const MAX_PES_PAYLOAD_BYTES: usize = 8 * 1024 * 1024;
const MIN_H264_WIDTH: u16 = 160;
const MIN_H264_HEIGHT: u16 = 90;
const MAX_H264_DIMENSION: u16 = 8_192;

#[derive(Debug, Clone)]
pub struct PublishedFmp4Part {
    pub stream_id: u64,
    pub stream_idx: usize,
    /// Canonical source epoch for this media session.
    ///
    /// A value of `None` uses the publisher process epoch.
    pub source_epoch: Option<u64>,
    pub sequence: u64,
    /// Duration in whole milliseconds, rounded and never 0, for caches that
    /// do not read `duration_us`.
    pub duration_ms: u32,
    /// Exact duration in microseconds: from the sample count of an audio
    /// part, from the 90 kHz decode times of a video part.
    pub duration_us: u64,
    /// Sample count and rate of an audio-only part, when known.
    pub duration_samples: Option<u64>,
    pub sample_rate: Option<u32>,
    /// Wall-clock time immediately after the immutable fMP4 bytes were boxed.
    pub packaged_at_unix_ns: i64,
    /// Wall-clock time when the immutable part was handed to its publisher.
    pub published_at_unix_ns: i64,
    pub init: Option<Bytes>,
    pub bytes: Bytes,
    pub keyframe: bool,
    pub video_codec: Option<&'static str>,
    pub video_width: Option<u16>,
    pub video_height: Option<u16>,
    pub video_units: usize,
    pub audio_codec: Option<&'static str>,
    pub audio_units: usize,
    /// Place of the part in the Media Playlist. The publisher that gives the
    /// part its canonical sequence stamps it.
    pub hls: Option<crate::hls_stamp::HlsStamp>,
    /// AEP1 arrival and recovery times of the part's source, for the hop
    /// journal. Empty for video and for sources without AEP1.
    pub source_times: crate::hop_journal::PartSourceTimes,
}

/// One immutable opaque media part. The bytes are recovered from contributor
/// transport and are not parsed or transformed by the LL-HLS publication
/// path. Producers and consumers own any framing inside the payload.
///
/// The part is every epoch of part `anchor.part_number()` of its AEP1
/// session, in order. Its canonical object is named and timed from `anchor`
/// alone: the key epoch is `anchor.key_epoch()`, and no time of this host
/// enters it.
#[derive(Debug, Clone)]
pub struct PublishedOpaquePart {
    pub stream_id: u64,
    pub stream_idx: usize,
    /// The part number, `anchor.part_number()`.
    pub sequence: u64,
    /// Duration in whole milliseconds, rounded and never 0, for caches that
    /// do not read `duration_us`.
    pub duration_ms: u32,
    /// Exact duration: `round(duration_samples * 1e6 / sample_rate)`.
    pub duration_us: u64,
    pub duration_samples: Option<u64>,
    pub sample_rate: Option<u32>,
    /// This host's clock when the part was gathered and when it was handed
    /// to its publisher: for the hop journal, never for the object.
    pub packaged_at_unix_ns: i64,
    pub published_at_unix_ns: i64,
    pub bytes: Bytes,
    pub audio_units: usize,
    /// Place of the part in the Media Playlist
    /// ([`crate::hls_stamp::anchored_stamp`] of `anchor`).
    pub hls: Option<crate::hls_stamp::HlsStamp>,
    /// AEP1 arrival and recovery times of the part's source, for the hop
    /// journal.
    pub source_times: crate::hop_journal::PartSourceTimes,
    /// Where the part sits on its source's timeline: what names it.
    pub anchor: crate::part_timing::SourceAnchor,
}

#[derive(Debug, Clone, Copy)]
pub struct MpegTsContinuityIssue {
    pub stream_type: &'static str,
    pub dropped_payload_bytes: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct MpegTsPayloadDrop {
    pub stream_type: &'static str,
    pub bytes: usize,
}

#[async_trait::async_trait]
pub trait Fmp4PartPublisher: Send + Sync {
    async fn publish_fmp4_part(&self, part: PublishedFmp4Part) -> Result<(), String>;

    async fn publish_opaque_part(&self, _part: PublishedOpaquePart) -> Result<(), String> {
        Err("opaque part publication is not supported by this publisher".to_string())
    }

    /// A new ingest session of `stream_id` begins (a feed connected, or
    /// connected again): the publisher starts the stream's publication anew
    /// under a new key epoch, above every epoch and Media Sequence Number it
    /// used for the stream, and returns the epoch for the session's parts.
    /// `None`: this publisher keeps no publication state, and the parts
    /// keep the epoch that it gives them.
    fn begin_ingest_session(&self, _stream_id: u64) -> Option<u64> {
        None
    }

    fn record_mpeg_ts_continuity_issue(&self, _issue: MpegTsContinuityIssue) {}

    fn record_mpeg_ts_payload_drop(&self, _drop: MpegTsPayloadDrop) {}
}

#[async_trait::async_trait]
pub trait AccessUnitSink: Send + Sync {
    /// Notify the sink that a new ingest session has started on the source
    /// stream (for example, an SRT/RIST/RTMP reconnect), carrying the
    /// timestamp input domain and optional coordinated source epoch.
    async fn begin_session(
        &self,
        _timestamp_input: TimestampInput,
        _source_epoch: Option<u64>,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Start a tracked ingest session and return a monotonic session token that
    /// prevents an older, expiring ingest session from flushing or polluting a
    /// newer session on the same shared sink.
    async fn begin_session_with_token(
        &self,
        timestamp_input: TimestampInput,
        source_epoch: Option<u64>,
    ) -> Result<u64, String> {
        self.begin_session(timestamp_input, source_epoch).await?;
        Ok(0)
    }

    async fn push_access_unit(&self, access_unit: AccessUnit) -> Result<(), String>;

    async fn push_access_unit_for_session(
        &self,
        _session_token: u64,
        access_unit: AccessUnit,
    ) -> Result<(), String> {
        self.push_access_unit(access_unit).await
    }

    async fn finish(&self) -> Result<(), String> {
        Ok(())
    }

    async fn finish_session(&self, _session_token: u64) -> Result<(), String> {
        self.finish().await
    }
}

#[derive(Debug, Clone, Copy)]
pub enum TimestampInput {
    Ticks90Khz,
    Millis,
    /// Millisecond PTS already expressed in the publication clock domain.
    /// Used by AEP1 audio so LL-HLS retains the same sample-derived timeline
    /// as the datagram lanes instead of rebasing each rendition independently.
    MillisAbsolute,
}

impl TimestampInput {
    fn scale_video(self, value: u64) -> u64 {
        match self {
            Self::Ticks90Khz => value,
            Self::Millis | Self::MillisAbsolute => ms_to_ticks_u64(value),
        }
    }

    fn scale_audio(self, value: u64) -> u64 {
        match self {
            Self::Ticks90Khz => ticks_to_ms(value),
            Self::Millis | Self::MillisAbsolute => value,
        }
    }
}

pub struct TsFmp4Bridge {
    context: TsDemuxContext,
    demux: demultiplex::Demultiplex<TsDemuxContext>,
    segmenter: Fmp4Segmenter,
    drained_access_units: Vec<AccessUnit>,
    access_unit_sink: Option<Arc<dyn AccessUnitSink>>,
    sink_session_token: Option<u64>,
    publish_source: bool,
}

impl TsFmp4Bridge {
    pub fn new(output_stream_id: u64, output_stream_idx: usize, playlists: Arc<Playlists>) -> Self {
        Self::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            DEFAULT_MIN_PART_MS,
            None,
            true,
            None,
            true,
        )
    }

    pub fn new_with_publisher(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        min_part_ms: u32,
        publisher: Option<Arc<dyn Fmp4PartPublisher>>,
    ) -> Self {
        Self::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            min_part_ms,
            publisher,
            true,
            None,
            true,
        )
    }

    /// Package and publish immutable fMP4 parts without retaining a second
    /// contributor-local playback cache.
    pub fn new_publish_only(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        min_part_ms: u32,
        publisher: Arc<dyn Fmp4PartPublisher>,
    ) -> Self {
        Self::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            min_part_ms,
            Some(publisher),
            false,
            None,
            true,
        )
    }

    /// Publish the source rendition and mirror each demuxed access unit into a
    /// bounded external processing pipeline, such as the Quadra rendition
    /// worker.
    #[allow(clippy::too_many_arguments)]
    pub fn new_publish_only_with_access_unit_sink(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        min_part_ms: u32,
        publisher: Arc<dyn Fmp4PartPublisher>,
        access_unit_sink: Arc<dyn AccessUnitSink>,
    ) -> Self {
        Self::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            min_part_ms,
            Some(publisher),
            false,
            Some(access_unit_sink),
            true,
        )
    }

    /// Demux the source solely for an external rendition pipeline. This is
    /// used by a separate hardware contributor so it cannot duplicate the
    /// canonical source publication owned by the primary contributor.
    pub fn new_access_unit_sink_only(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        min_part_ms: u32,
        access_unit_sink: Arc<dyn AccessUnitSink>,
    ) -> Self {
        Self::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            min_part_ms,
            None,
            false,
            Some(access_unit_sink),
            false,
        )
    }

    fn new_with_options(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        min_part_ms: u32,
        publisher: Option<Arc<dyn Fmp4PartPublisher>>,
        retain_local_cache: bool,
        access_unit_sink: Option<Arc<dyn AccessUnitSink>>,
        publish_source: bool,
    ) -> Self {
        let mut context = TsDemuxContext::new(publisher.clone());
        let demux = demultiplex::Demultiplex::new(&mut context);
        let segmenter = Fmp4Segmenter::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            TimestampInput::Ticks90Khz,
            min_part_ms,
            publisher,
            retain_local_cache,
        );

        Self {
            context,
            demux,
            segmenter,
            drained_access_units: Vec::new(),
            access_unit_sink,
            sink_session_token: None,
            publish_source,
        }
    }

    pub async fn push_ts(&mut self, bytes: Bytes) {
        let input_bytes = bytes.len();
        self.demux.push(&mut self.context, &bytes);
        self.context
            .drain_access_units_into(&mut self.drained_access_units);
        if !self.drained_access_units.is_empty() {
            debug!(
                output_stream_id = self.segmenter.output_stream_id,
                output_stream_idx = self.segmenter.output_stream_idx,
                input_bytes,
                access_units = self.drained_access_units.len(),
                "MPEG-TS chunk demuxed into access units"
            );
        } else {
            debug!(
                output_stream_id = self.segmenter.output_stream_id,
                output_stream_idx = self.segmenter.output_stream_idx,
                input_bytes,
                "MPEG-TS chunk buffered without complete access unit"
            );
        }
        for access_unit in self.drained_access_units.drain(..) {
            Self::dispatch_access_unit_parts(
                self.access_unit_sink.as_deref(),
                self.sink_session_token,
                self.publish_source,
                &mut self.segmenter,
                access_unit,
                false,
            )
            .await;
        }
    }

    /// Whether the bridge publishes the stream it demultiplexes (and not
    /// only hands its access units to a sink).
    pub fn publishes_source(&self) -> bool {
        self.publish_source
    }

    /// Set the canonical source epoch for all parts that the bridge
    /// publishes: its ingest session's.
    pub fn set_source_epoch(&mut self, source_epoch: u64) {
        self.segmenter.set_source_epoch(source_epoch);
    }

    /// Notify any attached access-unit sink that a new ingest session began.
    pub async fn begin_sink_session(&mut self, source_epoch: Option<u64>) {
        if let Some(sink) = &self.access_unit_sink {
            match sink
                .begin_session_with_token(TimestampInput::Ticks90Khz, source_epoch)
                .await
            {
                Ok(token) => {
                    self.sink_session_token = (token != 0).then_some(token);
                }
                Err(error) => {
                    error!(error, "access-unit processing sink failed to start session");
                }
            }
        }
    }

    pub async fn finish(&mut self) {
        self.demux.flush(&mut self.context);
        self.context
            .drain_access_units_into(&mut self.drained_access_units);
        for access_unit in self.drained_access_units.drain(..) {
            Self::dispatch_access_unit_parts(
                self.access_unit_sink.as_deref(),
                self.sink_session_token,
                self.publish_source,
                &mut self.segmenter,
                access_unit,
                true,
            )
            .await;
        }
        if self.publish_source {
            self.segmenter.finish().await;
        }
        if let Some(sink) = &self.access_unit_sink {
            let result = match self.sink_session_token.take() {
                Some(token) => sink.finish_session(token).await,
                None => sink.finish().await,
            };
            if let Err(error) = result {
                error!(error, "access-unit processing sink failed to finish");
            }
        }
    }

    #[cfg(test)]
    async fn dispatch_access_unit(&mut self, access_unit: AccessUnit, final_unit: bool) {
        Self::dispatch_access_unit_parts(
            self.access_unit_sink.as_deref(),
            self.sink_session_token,
            self.publish_source,
            &mut self.segmenter,
            access_unit,
            final_unit,
        )
        .await;
    }

    async fn dispatch_access_unit_parts(
        access_unit_sink: Option<&dyn AccessUnitSink>,
        sink_session_token: Option<u64>,
        publish_source: bool,
        segmenter: &mut Fmp4Segmenter,
        access_unit: AccessUnit,
        final_unit: bool,
    ) {
        if let Some(sink) = access_unit_sink {
            let result = match sink_session_token {
                Some(token) => {
                    sink.push_access_unit_for_session(token, access_unit.clone())
                        .await
                }
                None => sink.push_access_unit(access_unit.clone()).await,
            };
            if let Err(error) = result {
                if final_unit {
                    error!(
                        error,
                        "access-unit processing sink rejected final live media"
                    );
                } else {
                    error!(error, "access-unit processing sink rejected live media");
                }
            }
        }
        if publish_source {
            segmenter.push_access_unit(access_unit).await;
        }
    }

    pub fn reset(&mut self) {
        self.context = TsDemuxContext::new(self.segmenter.publisher.clone());
        self.demux = demultiplex::Demultiplex::new(&mut self.context);
        self.drained_access_units.clear();
        self.segmenter.reset();
    }
}

#[derive(Clone, PartialEq, Eq)]
struct H264ConfigSignature {
    sps: Bytes,
    pps: Bytes,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AudioConfigSignature {
    Aac {
        stream_type: u8,
        profile: u8,
        sampling_frequency: u32,
        channel_configuration: u8,
    },
    Flac {
        sample_rate: u32,
        channels: u8,
        bits_per_sample: u8,
    },
    Explicit(AudioTrackConfig),
}

#[derive(Clone, Copy)]
struct AacTimeline {
    sample_rate: u32,
    next_decode_time: u64,
}

#[derive(Clone, PartialEq, Eq)]
struct InitSignature {
    video: Option<H264ConfigSignature>,
    audio: Option<AudioConfigSignature>,
}

pub struct Fmp4Segmenter {
    output_stream_id: u64,
    output_stream_idx: usize,
    source_epoch: Option<u64>,
    playlists: Arc<Playlists>,
    input_timestamps: TimestampInput,
    publisher: Option<Arc<dyn Fmp4PartPublisher>>,
    retain_local_cache: bool,
    audio_config: Option<AudioTrackConfig>,
    min_part_ticks: u64,
    /// Shortest part of a stream without video, in microseconds: the audio
    /// part size, which may differ from the video part size
    /// (`min_part_ticks`) of a video ingest. `0` closes a part on every
    /// audio access unit.
    audio_only_min_part_us: u64,
    max_part_ticks_without_key: u64,
    video_buf: Vec<AccessUnit>,
    video_timestamps: Vec<u64>,
    audio_buf: Vec<AccessUnit>,
    audio_timestamps: Vec<u64>,
    /// Known encoded duration of the buffered audio, as a sample count and
    /// its rate (`(0, 0)` when nothing is buffered). `None` preserves the
    /// timestamp-lookahead fallback for an unrecognised audio payload.
    audio_buffered: Option<(u64, u32)>,
    aac_timeline: Option<AacTimeline>,
    config: Config,
    seg_seq: u32,
    sps: Option<Bytes>,
    pps: Option<Bytes>,
    config_signature: Option<H264ConfigSignature>,
    known_audio_signature: Option<AudioConfigSignature>,
    last_init_signature: Option<InitSignature>,
    force_next_init: bool,
    seen_video: bool,
    started_video: bool,
    published_parts: u64,
    last_packaged_at_unix_ns: Option<i64>,
    warned_no_config: bool,
    timestamp_base_input: Option<u64>,
    /// Close a video part when the access unit just pushed completes it.
    flush_on_complete: bool,
    /// Optional configured nominal video frame duration in 90 kHz ticks
    /// (e.g. `3_000` for 30 fps) used to flush frames 1 and 2 immediately
    /// instead of waiting for two consecutive observed intervals (`[P1-10]`).
    nominal_video_frame_ticks: Option<u64>,
    /// Decode time of the last video access unit pushed, as it arrived.
    last_video_dts: Option<u64>,
    /// Distance between the last two video access units.
    video_frame_ticks: Option<u64>,
    /// The interval before `video_frame_ticks`.
    previous_video_frame_ticks: Option<u64>,
    /// End decode time that the last part closed on completion declared for
    /// its last frame, before the next frame arrived. The next part starts
    /// its decode timeline there, so that the parts join without a gap or an
    /// overlap whatever the next frame's own decode time is.
    declared_video_end: Option<u64>,
    /// Source times of the access unit about to be pushed.
    next_source_times: crate::hop_journal::PartSourceTimes,
    /// Source times of the buffered part.
    part_source_times: crate::hop_journal::PartSourceTimes,
}

impl Fmp4Segmenter {
    pub fn new(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        input_timestamps: TimestampInput,
        min_part_ms: u32,
    ) -> Self {
        Self::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            input_timestamps,
            min_part_ms,
            None,
            true,
        )
    }

    pub fn new_with_publisher(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        input_timestamps: TimestampInput,
        min_part_ms: u32,
        publisher: Option<Arc<dyn Fmp4PartPublisher>>,
    ) -> Self {
        Self::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            input_timestamps,
            min_part_ms,
            publisher,
            true,
        )
    }

    /// Package and publish immutable fMP4 parts without retaining them in the
    /// contributor process. Viewer caches begin at the mesh ingress/edge tier.
    pub fn new_publish_only(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        input_timestamps: TimestampInput,
        min_part_ms: u32,
        publisher: Arc<dyn Fmp4PartPublisher>,
    ) -> Self {
        Self::new_with_options(
            output_stream_id,
            output_stream_idx,
            playlists,
            input_timestamps,
            min_part_ms,
            Some(publisher),
            false,
        )
    }

    fn new_with_options(
        output_stream_id: u64,
        output_stream_idx: usize,
        playlists: Arc<Playlists>,
        input_timestamps: TimestampInput,
        min_part_ms: u32,
        publisher: Option<Arc<dyn Fmp4PartPublisher>>,
        retain_local_cache: bool,
    ) -> Self {
        Self {
            output_stream_id,
            output_stream_idx,
            source_epoch: None,
            playlists,
            input_timestamps,
            publisher,
            retain_local_cache,
            audio_config: None,
            min_part_ticks: ms_to_ticks(min_part_ms),
            audio_only_min_part_us: default_audio_only_part_us()
                .unwrap_or(u64::from(min_part_ms) * 1_000),
            max_part_ticks_without_key: ms_to_ticks(MAX_PART_MS_WITHOUT_KEY),
            video_buf: Vec::new(),
            video_timestamps: Vec::new(),
            audio_buf: Vec::new(),
            audio_timestamps: Vec::new(),
            audio_buffered: Some((0, 0)),
            aac_timeline: None,
            config: Config {
                width: 0,
                height: 0,
                avcc: None,
            },
            seg_seq: 1,
            sps: None,
            pps: None,
            config_signature: None,
            known_audio_signature: None,
            last_init_signature: None,
            force_next_init: true,
            seen_video: false,
            started_video: false,
            published_parts: 0,
            last_packaged_at_unix_ns: None,
            warned_no_config: false,
            timestamp_base_input: None,
            flush_on_complete: default_flush_on_complete(),
            nominal_video_frame_ticks: default_nominal_video_frame_ticks(),
            last_video_dts: None,
            video_frame_ticks: None,
            previous_video_frame_ticks: None,
            declared_video_end: None,
            next_source_times: Default::default(),
            part_source_times: Default::default(),
        }
    }

    /// Set the shortest part in microseconds, finer than the millisecond
    /// constructors: 2,500 for 120-sample Opus parts. `0` closes a part on
    /// every access unit. Set it before the first access unit.
    pub fn set_min_part_us(&mut self, min_part_us: u64) {
        self.min_part_ticks = us_to_ticks(min_part_us);
        self.audio_only_min_part_us = min_part_us;
    }

    /// Set the shortest part of a stream without video only, in
    /// microseconds: `0` closes a part on every audio access unit.
    pub fn set_audio_only_min_part_us(&mut self, min_part_us: u64) {
        self.audio_only_min_part_us = min_part_us;
    }

    /// Source times of the next access unit pushed, for the hop journal.
    pub fn set_next_source_times(&mut self, times: crate::hop_journal::PartSourceTimes) {
        self.next_source_times = times;
    }

    /// Count the source times of the next access unit into the part that
    /// takes it.
    fn take_next_source_times(&mut self) {
        let times = std::mem::take(&mut self.next_source_times);
        self.part_source_times.merge(&times);
    }

    /// Close a video part as soon as the access unit just pushed brings it to
    /// the part target (`true`), or when the next access unit arrives
    /// (`false`, one frame interval later).
    pub fn set_flush_on_complete(&mut self, enabled: bool) {
        self.flush_on_complete = enabled;
    }

    /// Seed the expected video frame interval in 90 kHz ticks so frames 1 and
    /// 2 can flush immediately when `flush_on_complete` is enabled.
    pub fn set_nominal_video_frame_ticks(&mut self, ticks: Option<u64>) {
        self.nominal_video_frame_ticks = ticks.filter(|&value| value > 0);
    }

    /// Seed the expected video frame interval from a frame rate in millihertz
    /// (e.g. `30_000` for 30 fps -> `3_000` ticks).
    pub fn set_nominal_video_frame_rate_millihertz(&mut self, frame_rate_millihertz: u32) {
        self.nominal_video_frame_ticks = (frame_rate_millihertz > 0)
            .then(|| (90_000_000u64 / u64::from(frame_rate_millihertz)).max(1));
    }

    /// Set the canonical source epoch for all parts from this segmenter.
    pub fn set_source_epoch(&mut self, source_epoch: u64) {
        self.source_epoch = Some(source_epoch.max(1));
    }

    pub async fn push_access_unit(&mut self, mut access_unit: AccessUnit) {
        debug!(
            output_stream_id = self.output_stream_id,
            output_stream_idx = self.output_stream_idx,
            stream_type = ?access_unit.stream_type,
            key = access_unit.key,
            pts = access_unit.pts,
            dts = access_unit.dts,
            bytes = access_unit.data.len(),
            "fMP4 segmenter received access unit"
        );

        if is_h264(access_unit.stream_type) {
            self.seen_video = true;
            if !ensure_h264_length_prefixed(&mut access_unit) {
                return;
            }
        } else if !is_supported_audio(access_unit.stream_type) {
            return;
        }

        if self.timestamp_went_backwards(&access_unit) {
            warn!(
                output_stream_id = self.output_stream_id,
                dts = access_unit.dts,
                base = self.timestamp_base_input.unwrap_or_default(),
                "input timestamp reset detected; resetting fMP4 segmenter"
            );
            self.finish().await;
            self.reset();
        }

        self.normalize_timestamps(&mut access_unit);

        if is_h264(access_unit.stream_type) {
            self.push_video(access_unit).await;
        } else {
            self.push_audio(access_unit).await;
        }
    }

    pub async fn finish(&mut self) {
        self.flush_current().await;
    }

    /// Configure an audio-only stream as uncompressed PCM. The caller must
    /// finish the current continuity segment before changing this value.
    pub fn set_pcm_audio_config(&mut self, pcm_config: Option<PcmAudioConfig>) {
        self.set_audio_track_config(pcm_config.map(AudioTrackConfig::Pcm));
    }

    /// Configure an audio-only stream whose elementary packets do not carry a
    /// complete sample-entry configuration. The caller must finish the current
    /// continuity segment before changing this value.
    pub fn set_audio_track_config(&mut self, audio_config: Option<AudioTrackConfig>) {
        if self.audio_config == audio_config {
            return;
        }
        debug_assert!(self.audio_buf.is_empty());
        self.audio_config = audio_config;
        self.last_init_signature = None;
        self.force_next_init = true;
    }

    pub fn reset(&mut self) {
        debug!(
            output_stream_id = self.output_stream_id,
            output_stream_idx = self.output_stream_idx,
            buffered_video = self.video_buf.len(),
            buffered_audio = self.audio_buf.len(),
            published_parts = self.published_parts,
            "resetting fMP4 segmenter state"
        );
        self.video_buf.clear();
        self.video_timestamps.clear();
        self.audio_buf.clear();
        self.audio_timestamps.clear();
        self.audio_buffered = Some((0, 0));
        self.aac_timeline = None;
        self.config = Config {
            width: 0,
            height: 0,
            avcc: None,
        };
        self.sps = None;
        self.pps = None;
        self.config_signature = None;
        self.known_audio_signature = None;
        self.last_init_signature = None;
        self.force_next_init = true;
        self.seen_video = false;
        self.started_video = false;
        self.last_packaged_at_unix_ns = None;
        self.warned_no_config = false;
        self.timestamp_base_input = None;
        self.last_video_dts = None;
        self.video_frame_ticks = None;
        self.previous_video_frame_ticks = None;
        self.declared_video_end = None;
        self.next_source_times = Default::default();
        self.part_source_times = Default::default();
    }

    async fn push_video(&mut self, mut access_unit: AccessUnit) {
        let had_config = self.config.avcc.is_some();
        let mut accepted_config_changed = false;
        if let Some((config, signature)) = self.parse_h264_config(&access_unit) {
            let config_changed = self.config_signature.as_ref() != Some(&signature);
            if config_changed {
                if had_config {
                    let current_width = self.config.width;
                    let current_height = self.config.height;
                    let same_dimensions =
                        current_width == config.width && current_height == config.height;

                    if !access_unit.key {
                        if same_dimensions {
                            debug!(
                                output_stream_id = self.output_stream_id,
                                current_width,
                                current_height,
                                "ignoring same-resolution non-key H.264 config update"
                            );
                        } else {
                            warn!(
                                output_stream_id = self.output_stream_id,
                                current_width,
                                current_height,
                                new_width = config.width,
                                new_height = config.height,
                                "dropping non-key access unit carrying mid-stream H.264 resolution change"
                            );
                            return;
                        }
                    } else if same_dimensions {
                        self.flush_current().await;
                        self.clear_pending_media();
                        self.install_h264_config(config, signature);
                        accepted_config_changed = true;

                        debug!(
                            output_stream_id = self.output_stream_id,
                            current_width,
                            current_height,
                            "accepted keyframe same-resolution H.264 config update"
                        );
                    } else {
                        info!(
                            output_stream_id = self.output_stream_id,
                            current_width,
                            current_height,
                            new_width = config.width,
                            new_height = config.height,
                            "accepted keyframe H.264 resolution change"
                        );
                        self.flush_current().await;
                        self.clear_pending_media();
                        self.install_h264_config(config, signature);
                        accepted_config_changed = true;
                    }
                } else {
                    self.clear_pending_media();
                    self.install_h264_config(config, signature);
                    accepted_config_changed = true;

                    info!(
                        output_stream_id = self.output_stream_id,
                        width = self.config.width,
                        height = self.config.height,
                        "configured H.264 fMP4 track"
                    );
                }
            }
        }

        match strip_h264_parameter_sets(&mut access_unit) {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                warn!(
                    output_stream_id = self.output_stream_id,
                    output_stream_idx = self.output_stream_idx,
                    bytes = access_unit.data.len(),
                    error = ?error,
                    "dropping malformed length-prefixed H.264 sample"
                );
                return;
            }
        }

        if self.config.avcc.is_none() {
            self.video_timestamps.push(access_unit.dts);
            self.video_buf.push(access_unit);
            debug!(
                output_stream_id = self.output_stream_id,
                output_stream_idx = self.output_stream_idx,
                buffered_video = self.video_buf.len(),
                buffered_audio = self.audio_buf.len(),
                "buffering video while waiting for H.264 SPS/PPS"
            );
            self.drop_pending_without_config_if_needed();
            return;
        }

        if (!had_config || accepted_config_changed) && !access_unit.key {
            debug!(
                output_stream_id = self.output_stream_id,
                output_stream_idx = self.output_stream_idx,
                key = access_unit.key,
                config_changed = accepted_config_changed,
                "dropping non-key video access unit until first keyframe after H.264 config"
            );
            return;
        }

        if let Some(reason) = self.flush_reason_before(&access_unit) {
            let first_dts = self
                .video_timestamps
                .first()
                .copied()
                .unwrap_or(access_unit.dts);
            let elapsed = access_unit.dts.saturating_sub(first_dts);
            debug!(
                output_stream_id = self.output_stream_id,
                output_stream_idx = self.output_stream_idx,
                reason,
                key = access_unit.key,
                buffered_video = self.video_buf.len(),
                buffered_audio = self.audio_buf.len(),
                elapsed_ms = ticks_to_ms(elapsed),
                target_ms = ticks_to_ms(self.min_part_ticks),
                max_without_key_ms = ticks_to_ms(self.max_part_ticks_without_key),
                next_dts = access_unit.dts,
                "flushing fMP4 part before next video access unit"
            );
            self.flush_with_next_dts(access_unit.dts).await;
        }

        let dts = access_unit.dts;
        if let Some(previous) = self.last_video_dts.filter(|previous| dts > *previous) {
            self.previous_video_frame_ticks = self.video_frame_ticks;
            self.video_frame_ticks = Some(dts - previous);
        }
        self.last_video_dts = Some(dts);
        if self.video_timestamps.is_empty() {
            if let Some(start) = self.part_decode_start(dts) {
                // Only the decode time moves; the frame is still presented
                // at its own pts (trun version 1 carries the signed offset).
                access_unit.dts = start;
            }
        }
        self.video_timestamps.push(access_unit.dts);
        self.video_buf.push(access_unit);
        self.started_video = true;

        if let Some(next_dts) = self.completed_part_next_dts() {
            debug!(
                output_stream_id = self.output_stream_id,
                output_stream_idx = self.output_stream_idx,
                buffered_video = self.video_buf.len(),
                buffered_audio = self.audio_buf.len(),
                target_ms = ticks_to_ms(self.min_part_ticks),
                next_dts,
                "flushing completed fMP4 part"
            );
            self.flush_with_next_dts(next_dts).await;
            self.declared_video_end = Some(next_dts);
        }
    }

    /// The decode time at which the part that starts with a frame of decode
    /// time `dts` begins, when it is not `dts`: the end that the previous
    /// part declared when it closed on completion. The next frame can come
    /// later than declared (a dropped frame, a stall, a millisecond clock
    /// that gives 33 and 34 ms frames) or, a little, earlier. The part then
    /// starts at the declared end, its first frame decoded early or late by
    /// the difference, so that tfdt(n + 1) = tfdt(n) + duration(n) as it was
    /// when a part waited for the next frame. A jump of more than the
    /// longest part, or back by more than the tolerance, is a discontinuity
    /// of the source and keeps its own time.
    fn part_decode_start(&mut self, dts: u64) -> Option<u64> {
        let end = self.declared_video_end.take()?;
        let joins = if dts >= end {
            dts - end <= self.max_part_ticks_without_key
        } else {
            end - dts <= STEADY_FRAME_TOLERANCE_TICKS
        };
        (joins && dts != end).then_some(end)
    }

    /// The decode time that ends the buffered video part, when the part
    /// already reaches its target with its last access unit counted at the
    /// steady frame interval. The part is then complete: at that interval
    /// the next access unit would cut it by `target-duration`, so the part
    /// leaves now instead of one frame later. When the next access unit
    /// comes at another time, the next part starts at the declared end
    /// (`part_decode_start`); when the estimate is short, the old rule still
    /// cuts the part.
    fn completed_part_next_dts(&self) -> Option<u64> {
        if !self.flush_on_complete {
            return None;
        }
        let first_dts = *self.video_timestamps.first()?;
        // The last frame's own decode time, not the start its part may have
        // been moved to: the declared ends then follow the source's clock and
        // do not drift from it part after part.
        let last_dts = self.last_video_dts?;
        let next_dts = last_dts.checked_add(self.steady_frame_ticks()?)?;
        (next_dts.saturating_sub(first_dts) >= self.min_part_ticks).then_some(next_dts)
    }

    /// The expected duration of the last frame, whose successor has not
    /// arrived, when the frame rate can be trusted: either the last two
    /// observed intervals agree within tolerance, or a nominal frame duration
    /// is configured (flushing frames 1 and 2 immediately on startup, using
    /// the observed first delta once frame 2 arrives). After a dropped frame
    /// or a stall the intervals differ, and the part waits for the next frame
    /// as before.
    fn steady_frame_ticks(&self) -> Option<u64> {
        if let (Some(last), Some(previous)) =
            (self.video_frame_ticks, self.previous_video_frame_ticks)
        {
            return (last.abs_diff(previous) <= STEADY_FRAME_TOLERANCE_TICKS)
                .then_some(last.min(previous));
        }
        if let Some(nominal) = self.nominal_video_frame_ticks {
            return match self.video_frame_ticks {
                None => Some(nominal),
                Some(last) => {
                    if last.abs_diff(nominal) <= STEADY_FRAME_TOLERANCE_TICKS {
                        Some(last.min(nominal))
                    } else if (900..=9_000).contains(&last) {
                        Some(last)
                    } else {
                        None
                    }
                }
            };
        }
        None
    }

    fn install_h264_config(&mut self, config: Config, signature: H264ConfigSignature) {
        self.sps = Some(signature.sps.clone());
        self.pps = Some(signature.pps.clone());
        self.config = config;
        self.config_signature = Some(signature);
        self.force_next_init = true;
        self.started_video = false;
        self.warned_no_config = false;
    }

    async fn push_audio(&mut self, mut access_unit: AccessUnit) {
        self.apply_aac_timeline(&mut access_unit);
        if let Some(signature) = self
            .audio_config
            .map(AudioConfigSignature::Explicit)
            .or_else(|| audio_config_signature(std::slice::from_ref(&access_unit)))
        {
            if self.known_audio_signature != Some(signature) {
                self.known_audio_signature = Some(signature);
                self.force_next_init = true;
            }
        }
        let access_unit_samples = audio_access_unit_samples(&access_unit, self.audio_config);
        if self.seen_video && (self.config.avcc.is_none() || !self.started_video) {
            self.audio_timestamps.push(access_unit.pts);
            self.audio_buf.push(access_unit);
            self.take_next_source_times();
            self.extend_audio_buffered_duration(access_unit_samples);
            debug!(
                output_stream_id = self.output_stream_id,
                output_stream_idx = self.output_stream_idx,
                buffered_video = self.video_buf.len(),
                buffered_audio = self.audio_buf.len(),
                "buffering audio until video track is configured and started"
            );
            self.drop_pending_without_config_if_needed();
            return;
        }

        if self.video_buf.is_empty()
            && self.audio_buffered.is_none()
            && self.should_flush_audio_only_before(&access_unit)
        {
            let first_pts = self
                .audio_timestamps
                .first()
                .copied()
                .unwrap_or(access_unit.pts);
            debug!(
                output_stream_id = self.output_stream_id,
                output_stream_idx = self.output_stream_idx,
                buffered_audio = self.audio_buf.len(),
                elapsed_ms = access_unit.pts.saturating_sub(first_pts),
                target_us = self.audio_only_min_part_us,
                "flushing audio-only fMP4 part before next access unit"
            );
            self.flush_with_next_dts(0).await;
        }

        self.audio_timestamps.push(access_unit.pts);
        self.audio_buf.push(access_unit);
        self.take_next_source_times();
        self.extend_audio_buffered_duration(access_unit_samples);

        // FLAC, ADTS, Opus, and configured PCM describe their sample duration,
        // so an audio-only part can close as soon as it reaches its target.
        // Waiting for the next timestamp adds one whole audio frame of latency.
        // The duration is counted in samples: 12 PCM samples are 250 µs, not
        // 0 ms, so a part of them closes.
        if !self.seen_video
            && self
                .audio_buffered_us()
                .is_some_and(|duration_us| duration_us >= self.audio_only_min_part_us)
        {
            self.flush_with_next_dts(0).await;
        }
    }

    fn extend_audio_buffered_duration(&mut self, access_unit_samples: Option<(u64, u32)>) {
        self.audio_buffered = match (self.audio_buffered, access_unit_samples) {
            (Some((0, _)), Some(unit)) => Some(unit),
            (Some((buffered, rate)), Some((samples, unit_rate))) if rate == unit_rate => {
                Some((buffered.saturating_add(samples), rate))
            }
            _ => None,
        };
    }

    /// Duration of the buffered audio in microseconds, when known.
    fn audio_buffered_us(&self) -> Option<u64> {
        self.audio_buffered
            .map(|(samples, rate)| crate::part_timing::samples_to_us(samples, rate))
    }

    fn apply_aac_timeline(&mut self, access_unit: &mut AccessUnit) {
        if self.audio_config.is_some() {
            return;
        }
        let Some(header) = AdtsHeader::read_from(&access_unit.data) else {
            return;
        };
        let sample_rate = header.sampling_frequency.as_u32();
        let input_decode_time = access_unit
            .pts
            .saturating_mul(u64::from(sample_rate))
            .saturating_add(500)
            / 1_000;
        let decode_time = self
            .aac_timeline
            .filter(|timeline| timeline.sample_rate == sample_rate)
            .map(|timeline| {
                if timeline.next_decode_time.abs_diff(input_decode_time) > 1_024 {
                    input_decode_time
                } else {
                    timeline.next_decode_time
                }
            })
            .unwrap_or(input_decode_time);

        access_unit.pts = decode_time;
        access_unit.dts = decode_time;
        self.aac_timeline = Some(AacTimeline {
            sample_rate,
            next_decode_time: decode_time.saturating_add(1_024),
        });
    }

    fn timestamp_went_backwards(&self, access_unit: &AccessUnit) -> bool {
        if !is_h264(access_unit.stream_type) {
            return false;
        }
        self.timestamp_base_input
            .is_some_and(|base| access_unit.dts < base)
    }

    fn normalize_timestamps(&mut self, access_unit: &mut AccessUnit) {
        if !matches!(self.input_timestamps, TimestampInput::MillisAbsolute) {
            let base_dts = *self.timestamp_base_input.get_or_insert(access_unit.dts);
            access_unit.pts = access_unit.pts.saturating_sub(base_dts);
            access_unit.dts = access_unit.dts.saturating_sub(base_dts);
        }

        if is_h264(access_unit.stream_type) {
            access_unit.pts = self.input_timestamps.scale_video(access_unit.pts);
            access_unit.dts = self.input_timestamps.scale_video(access_unit.dts);
        } else {
            access_unit.pts = self.input_timestamps.scale_audio(access_unit.pts);
            access_unit.dts = self.input_timestamps.scale_audio(access_unit.dts);
        }
    }

    async fn flush_current(&mut self) {
        if let Some(last_dts) = self.video_timestamps.last().copied() {
            let next_dts = if self.video_timestamps.len() >= 2 {
                let prev = self.video_timestamps[self.video_timestamps.len() - 2];
                last_dts + last_dts.saturating_sub(prev).max(1)
            } else {
                // A part of one frame: the frame lasts as long as the frames
                // before it.
                last_dts
                    + self
                        .video_frame_ticks
                        .unwrap_or_else(|| ms_to_ticks(DEFAULT_MIN_PART_MS))
            };
            self.flush_with_next_dts(next_dts).await;
        } else if !self.audio_buf.is_empty() {
            self.flush_with_next_dts(0).await;
        };
    }

    fn flush_reason_before(&self, access_unit: &AccessUnit) -> Option<&'static str> {
        let first_dts = self.video_timestamps.first().copied()?;
        let elapsed = access_unit.dts.saturating_sub(first_dts);
        if elapsed >= self.min_part_ticks {
            Some(if access_unit.key {
                "target-keyframe"
            } else {
                "target-duration"
            })
        } else if access_unit.key && self.video_buf.iter().any(|unit| !unit.key) {
            // A key frame starts a part, however short the part before it
            // is. A reader can start from a part only at its first frame, and
            // a segment starts with a key frame. A part of several frames
            // would otherwise carry the key frame somewhere inside it. A
            // stream of key frames only keeps parts of the target duration.
            Some("keyframe")
        } else if elapsed >= self.max_part_ticks_without_key {
            Some("max-duration-without-key")
        } else {
            None
        }
    }

    fn should_flush_audio_only_before(&self, access_unit: &AccessUnit) -> bool {
        let Some(first_pts) = self.audio_timestamps.first().copied() else {
            return false;
        };
        access_unit
            .pts
            .saturating_sub(first_pts)
            .saturating_mul(1_000)
            >= self.audio_only_min_part_us
    }

    async fn flush_with_next_dts(&mut self, next_dts: u64) {
        if self.video_buf.is_empty() && self.audio_buf.is_empty() {
            return;
        }

        if self.config.avcc.is_none() && self.seen_video {
            if !self.warned_no_config {
                warn!(
                    output_stream_id = self.output_stream_id,
                    "waiting for H.264 SPS/PPS before publishing fMP4"
                );
                self.warned_no_config = true;
            }
            self.clear_pending_media();
            return;
        }

        let init_signature = self.current_init_signature();
        let include_init =
            self.force_next_init || self.last_init_signature.as_ref() != Some(&init_signature);
        let video_units = self.video_buf.len();
        let audio_units = self.audio_buf.len();
        let audio_codec = audio_codec_name(&self.audio_buf, self.audio_config);

        // The exact duration: the decode times of video, the sample count of
        // audio-only parts. The boxer reports whole milliseconds.
        let video_duration_ticks = self
            .video_timestamps
            .first()
            .filter(|_| video_units > 0)
            .and_then(|first| next_dts.checked_sub(*first))
            .filter(|ticks| *ticks > 0);
        let audio_buffered = self
            .audio_buffered
            .filter(|(samples, rate)| video_units == 0 && *samples > 0 && *rate > 0);
        let boxing_audio_config = match self.known_audio_signature {
            Some(AudioConfigSignature::Aac { .. }) if self.audio_config.is_none() => {
                Some(AudioTrackConfig::Aac)
            }
            _ => self.audio_config,
        };
        let boxing_started = Instant::now();
        let fmp4 = box_fmp4_with_init_and_audio_config(
            self.seg_seq,
            self.config.clone(),
            std::mem::take(&mut self.video_buf),
            std::mem::take(&mut self.audio_buf),
            next_dts,
            include_init,
            boxing_audio_config,
        );
        let boxing_elapsed = boxing_started.elapsed();
        let source_times = std::mem::take(&mut self.part_source_times);
        self.video_timestamps.clear();
        self.audio_timestamps.clear();
        self.audio_buffered = Some((0, 0));

        if fmp4.data.is_empty() {
            warn!(
                output_stream_id = self.output_stream_id,
                seq = self.seg_seq,
                "boxed empty fMP4 part"
            );
            self.seg_seq = self.seg_seq.wrapping_add(1);
            return;
        }

        let packaged_at_unix_ns = now_unix_ns();
        let init_for_mesh = fmp4.init.clone();
        let init_published = init_for_mesh.is_some();
        let duration = fmp4.duration;
        let (duration_us, duration_samples, sample_rate) = if let Some(ticks) = video_duration_ticks
        {
            (ticks_to_us(ticks), None, None)
        } else if let Some((samples, rate)) = audio_buffered {
            (
                crate::part_timing::samples_to_us(samples, rate),
                Some(samples),
                Some(rate),
            )
        } else {
            (u64::from(duration).saturating_mul(1_000), None, None)
        };
        let key = fmp4.key;
        let part_bytes = fmp4.data.clone();
        let bytes = part_bytes.len();
        if boxing_elapsed >= std::time::Duration::from_millis(100) {
            warn!(
                output_stream_id = self.output_stream_id,
                output_stream_idx = self.output_stream_idx,
                seq = self.seg_seq,
                elapsed_ms = boxing_elapsed.as_secs_f64() * 1_000.0,
                bytes,
                video_units,
                audio_units,
                "slow fMP4 part boxing"
            );
        }
        if let Some(previous) = self.last_packaged_at_unix_ns {
            let cadence_ms = packaged_at_unix_ns.saturating_sub(previous) as f64 / 1_000_000.0;
            if cadence_ms >= 350.0 {
                warn!(
                    output_stream_id = self.output_stream_id,
                    output_stream_idx = self.output_stream_idx,
                    seq = self.seg_seq,
                    cadence_ms,
                    duration_ms = duration,
                    boxing_ms = boxing_elapsed.as_secs_f64() * 1_000.0,
                    bytes,
                    video_units,
                    audio_units,
                    "delayed fMP4 part packaging cadence"
                );
            }
        }
        self.last_packaged_at_unix_ns = Some(packaged_at_unix_ns);
        if self.retain_local_cache {
            let chunk_cache = &self.playlists.chunk_cache;
            let stream = chunk_cache
                .resolve_or_create_stream(self.output_stream_id)
                .await;
            if let Err(error) = chunk_cache
                .append_for_handle(stream, part_bytes.clone())
                .await
            {
                error!(
                    output_stream_id = self.output_stream_id,
                    output_stream_idx = self.output_stream_idx,
                    "fMP4 chunk_cache append error: {}",
                    error
                );
                return;
            }

            if !self.playlists.add(self.output_stream_id, fmp4) {
                error!(
                    output_stream_id = self.output_stream_id,
                    "fMP4 playlist add failed"
                );
                return;
            }
        }

        let mut mesh_publish_succeeded = self.publisher.is_none();
        if let Some(publisher) = &self.publisher {
            let published_at_unix_ns = now_unix_ns();
            let part = PublishedFmp4Part {
                stream_id: self.output_stream_id,
                stream_idx: self.output_stream_idx,
                source_epoch: self.source_epoch,
                sequence: self.published_parts,
                duration_ms: crate::part_timing::legacy_ms(duration_us),
                duration_us,
                duration_samples,
                sample_rate,
                packaged_at_unix_ns,
                published_at_unix_ns,
                init: init_for_mesh,
                bytes: part_bytes,
                // Audio access units are independently decodable, but they do not
                // define parent-segment boundaries. Edges group audio-only parts
                // with their configured parts-per-segment value.
                keyframe: key && video_units > 0,
                video_codec: (video_units > 0).then_some("h264"),
                video_width: (video_units > 0).then_some(self.config.width),
                video_height: (video_units > 0).then_some(self.config.height),
                video_units,
                audio_codec,
                audio_units,
                hls: None,
                source_times,
            };
            let publish_started = Instant::now();
            let publish_result = publisher.publish_fmp4_part(part).await;
            let publish_elapsed = publish_started.elapsed();
            if publish_elapsed >= std::time::Duration::from_millis(100) {
                warn!(
                    output_stream_id = self.output_stream_id,
                    output_stream_idx = self.output_stream_idx,
                    sequence = self.published_parts,
                    elapsed_ms = publish_elapsed.as_secs_f64() * 1_000.0,
                    bytes,
                    "slow fMP4 part publication"
                );
            }
            if let Err(error) = publish_result {
                warn!(
                    output_stream_id = self.output_stream_id,
                    output_stream_idx = self.output_stream_idx,
                    error = %error,
                    "failed to publish fMP4 part into mesh"
                );
            } else {
                mesh_publish_succeeded = true;
                debug!(
                    output_stream_id = self.output_stream_id,
                    output_stream_idx = self.output_stream_idx,
                    sequence = self.published_parts,
                    bytes,
                    "published fMP4 part into mesh"
                );
            }
        }

        if init_published && mesh_publish_succeeded {
            self.last_init_signature = Some(init_signature);
            self.force_next_init = false;
        } else if init_published {
            self.force_next_init = true;
        }

        self.published_parts += 1;
        debug!(
            output_stream_id = self.output_stream_id,
            output_stream_idx = self.output_stream_idx,
            seq = self.seg_seq,
            duration_ms = duration,
            key,
            bytes,
            video_units,
            audio_units,
            include_init = init_published,
            published_parts = self.published_parts,
            "published fMP4 HLS part details"
        );
        self.seg_seq = self.seg_seq.wrapping_add(1);
    }

    fn clear_pending_media(&mut self) {
        self.video_buf.clear();
        self.video_timestamps.clear();
        self.audio_buf.clear();
        self.audio_timestamps.clear();
        self.audio_buffered = Some((0, 0));
        self.part_source_times = Default::default();
    }

    fn drop_pending_without_config_if_needed(&mut self) {
        let pending = self.video_buf.len().saturating_add(self.audio_buf.len());
        if pending <= MAX_PENDING_AUS_WITHOUT_CONFIG {
            return;
        }

        warn!(
            output_stream_id = self.output_stream_id,
            pending, "dropping buffered media while waiting for H.264 SPS/PPS and first keyframe"
        );
        self.clear_pending_media();
    }

    fn current_init_signature(&self) -> InitSignature {
        InitSignature {
            video: self.config_signature.clone(),
            audio: self.known_audio_signature,
        }
    }

    fn parse_h264_config(
        &mut self,
        access_unit: &AccessUnit,
    ) -> Option<(Config, H264ConfigSignature)> {
        let mut found_config_nalu = false;
        let mut candidate_sps: Option<&[u8]> = None;
        let mut candidate_pps: Option<&[u8]> = None;
        let mut data = access_unit.data.as_ref();
        loop {
            let nalu = match next_h264_length_prefixed_nalu(&mut data) {
                Ok(Some(nalu)) => nalu,
                Ok(None) => break,
                Err(error) => {
                    warn!(
                        output_stream_id = self.output_stream_id,
                        output_stream_idx = self.output_stream_idx,
                        bytes = access_unit.data.len(),
                        error = ?error,
                        "rejecting malformed length-prefixed H.264 config sample"
                    );
                    return None;
                }
            };
            if nalu.is_empty() {
                continue;
            }

            match nalu[0] & NAL_UNIT_TYPE_MASK {
                NAL_UNIT_TYPE_SEQUENCE_PARAMETER_SET => {
                    candidate_sps = Some(nalu);
                    found_config_nalu = true;
                }
                NAL_UNIT_TYPE_PICTURE_PARAMETER_SET => {
                    candidate_pps = Some(nalu);
                    found_config_nalu = true;
                }
                _ => {}
            }
        }

        if !found_config_nalu {
            return None;
        }

        let sps_bytes = candidate_sps.or(self.sps.as_deref())?;
        let pps_bytes = candidate_pps.or(self.pps.as_deref())?;

        // Fast path: if raw SPS and PPS bytes match the already-installed
        // config, skip copying and full H.264 SPS bitstream re-decoding.
        if self.config.avcc.is_some()
            && self.sps.as_deref() == Some(sps_bytes)
            && self.pps.as_deref() == Some(pps_bytes)
        {
            return None;
        }

        let (decoded_sps, width, height) = match decode_h264_sps(sps_bytes) {
            Ok(decoded) => decoded,
            Err(error) => {
                warn!(
                    output_stream_id = self.output_stream_id,
                    output_stream_idx = self.output_stream_idx,
                    sps_bytes = sps_bytes.len(),
                    error = ?error,
                    "rejecting invalid H.264 SPS"
                );
                return None;
            }
        };
        // AVCDecoderConfigurationRecord stores the complete
        // profile_compatibility byte from the SPS, not the decoded value of
        // constraint_set0_flag alone. Reducing 0xc0 to 0x01 advertises a
        // different codec string (for example avc1.42011F instead of
        // avc1.42C01F), which conforming Media Source implementations reject.
        let profile_compatibility = *sps_bytes.get(2)?;
        let sps = if self.sps.as_deref() == Some(sps_bytes) {
            self.sps.clone()?
        } else {
            Bytes::copy_from_slice(sps_bytes)
        };
        let pps = if self.pps.as_deref() == Some(pps_bytes) {
            self.pps.clone()?
        } else {
            Bytes::copy_from_slice(pps_bytes)
        };
        Some((
            Config {
                width,
                height,
                avcc: Some(AvcDecoderConfigurationRecord {
                    profile_idc: decoded_sps.profile_idc.0,
                    constraint_set_flag: profile_compatibility,
                    level_idc: decoded_sps.level_idc.0,
                    sequence_parameter_set: sps.clone(),
                    picture_parameter_set: pps.clone(),
                }),
            },
            H264ConfigSignature { sps, pps },
        ))
    }
}

fn ms_to_ticks(ms: u32) -> u64 {
    u64::from(ms) * TICKS_PER_SECOND / 1_000
}

fn now_unix_ns() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX),
        Err(error) => -i64::try_from(error.duration().as_nanos()).unwrap_or(i64::MAX),
    }
}

fn us_to_ticks(us: u64) -> u64 {
    us.saturating_mul(TICKS_PER_SECOND) / 1_000_000
}

fn ticks_to_us(ticks: u64) -> u64 {
    ticks
        .saturating_mul(1_000_000)
        .saturating_add(TICKS_PER_SECOND / 2)
        / TICKS_PER_SECOND
}

fn ms_to_ticks_u64(ms: u64) -> u64 {
    ms.saturating_mul(TICKS_PER_SECOND) / 1_000
}

fn ticks_to_ms(ticks: u64) -> u64 {
    ticks
        .saturating_mul(1_000)
        .saturating_add(TICKS_PER_SECOND / 2)
        / TICKS_PER_SECOND
}

fn is_h264(stream_type: u8) -> bool {
    stream_type == PSI_STREAM_H264
}

pub fn is_supported_audio(stream_type: u8) -> bool {
    matches!(
        stream_type,
        PSI_STREAM_AAC
            | PSI_STREAM_MPEG4_AAC
            | PSI_STREAM_PRIVATE_DATA
            | access_unit::PSI_STREAM_AUDIO_OPUS
    )
}

/// Extract display `(width, height)` from the first valid H.264 SPS NALU in
/// either Annex-B or 4-byte length-prefixed AVCC framing.
pub fn probe_h264_dimensions(data: &[u8]) -> Option<(u16, u16)> {
    match detect_h264_framing(data, 4) {
        Some(H264Framing::AnnexB) => {
            for nalu in h264::iterate_annex_b(data) {
                if nalu.is_empty() || (nalu[0] & 0x80) != 0 {
                    continue;
                }
                if (nalu[0] & NAL_UNIT_TYPE_MASK) == NAL_UNIT_TYPE_SEQUENCE_PARAMETER_SET {
                    if let Ok((_, width, height)) = decode_h264_sps(nalu) {
                        return Some((width, height));
                    }
                }
            }
            None
        }
        Some(H264Framing::Avcc) => {
            let mut rest = data;
            while let Ok(Some(nalu)) = next_h264_length_prefixed_nalu(&mut rest) {
                if nalu.is_empty() || (nalu[0] & 0x80) != 0 {
                    continue;
                }
                if (nalu[0] & NAL_UNIT_TYPE_MASK) == NAL_UNIT_TYPE_SEQUENCE_PARAMETER_SET {
                    if let Ok((_, width, height)) = decode_h264_sps(nalu) {
                        return Some((width, height));
                    }
                }
            }
            None
        }
        None => None,
    }
}

/// Convert an H.264 access unit to Annex-B byte-stream framing (as expected by
/// hardware decoders such as NETINT Quadra). Already-Annex-B buffers are copied
/// unchanged; 4-byte length-prefixed AVCC buffers are converted with `00 00 00 01`
/// start codes.
pub fn h264_to_annex_b(data: &[u8]) -> Option<Vec<u8>> {
    match detect_h264_framing(data, 4) {
        Some(H264Framing::AnnexB) => Some(data.to_vec()),
        Some(H264Framing::Avcc) => {
            let mut out = Vec::with_capacity(data.len().saturating_add(16));
            let mut rest = data;
            while let Ok(Some(nalu)) = next_h264_length_prefixed_nalu(&mut rest) {
                if nalu.is_empty() {
                    continue;
                }
                out.extend_from_slice(&[0, 0, 0, 1]);
                out.extend_from_slice(nalu);
            }
            (!out.is_empty()).then_some(out)
        }
        None => None,
    }
}

fn h264_display_dimensions(sps: &SequenceParameterSet) -> Option<(u16, u16)> {
    let width_crop = sps
        .frame_crop_left_offset
        .0
        .checked_add(sps.frame_crop_right_offset.0)?
        .checked_mul(sps.crop_unit_x())?;
    let height_crop = sps
        .frame_crop_top_offset
        .0
        .checked_add(sps.frame_crop_bottom_offset.0)?
        .checked_mul(sps.crop_unit_y())?;
    let width = sps
        .pic_width_in_samples()
        .checked_sub(width_crop)
        .and_then(|value| u16::try_from(value).ok())?;
    let height = sps
        .frame_height_in_mbs()
        .checked_mul(16)?
        .checked_sub(height_crop)
        .and_then(|value| u16::try_from(value).ok())?;
    Some((width, height))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum H264SpsValidationError {
    UndecodableNalu,
    UndecodableRbsp,
    InvalidDimensions,
    ImplausibleDimensions { width: u16, height: u16 },
}

fn decode_h264_sps(sps: &[u8]) -> Result<(SequenceParameterSet, u16, u16), H264SpsValidationError> {
    let bitstream = Bitstream::new(sps.iter().copied());
    let mut nalu =
        NALUnit::decode(bitstream).map_err(|_| H264SpsValidationError::UndecodableNalu)?;
    let mut rbsp = Bitstream::new(&mut nalu.rbsp_byte);
    let decoded_sps = SequenceParameterSet::decode(&mut rbsp)
        .map_err(|_| H264SpsValidationError::UndecodableRbsp)?;

    let (width, height) =
        h264_display_dimensions(&decoded_sps).ok_or(H264SpsValidationError::InvalidDimensions)?;
    if width < MIN_H264_WIDTH
        || height < MIN_H264_HEIGHT
        || width > MAX_H264_DIMENSION
        || height > MAX_H264_DIMENSION
    {
        return Err(H264SpsValidationError::ImplausibleDimensions { width, height });
    }

    Ok((decoded_sps, width, height))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum H264SampleError {
    TruncatedLengthPrefix { remaining: usize },
    TruncatedNalu { declared: usize, remaining: usize },
}

fn next_h264_length_prefixed_nalu<'a>(
    data: &mut &'a [u8],
) -> Result<Option<&'a [u8]>, H264SampleError> {
    if data.is_empty() {
        return Ok(None);
    }
    if data.len() < 4 {
        return Err(H264SampleError::TruncatedLengthPrefix {
            remaining: data.len(),
        });
    }

    let nalu_len = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    *data = &data[4..];
    if data.len() < nalu_len {
        return Err(H264SampleError::TruncatedNalu {
            declared: nalu_len,
            remaining: data.len(),
        });
    }

    let nalu = &data[..nalu_len];
    *data = &data[nalu_len..];
    Ok(Some(nalu))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum H264NaluAppend {
    Appended { keyframe: bool },
    RejectedSps(H264SpsValidationError),
    Ignored,
}

fn append_h264_nalu_to_avcc_sample(sample: &mut BytesMut, nalu: &[u8]) -> H264NaluAppend {
    if nalu.is_empty() || (nalu[0] & 0x80) != 0 {
        return H264NaluAppend::Ignored;
    }

    let nalu_type = nalu[0] & NAL_UNIT_TYPE_MASK;
    match nalu_type {
        1
        | NAL_UNIT_TYPE_CODED_SLICE_OF_IDR_PICTURE
        | NAL_UNIT_TYPE_SUPPLEMENTAL_ENHANCEMENT_INFORMATION
        | NAL_UNIT_TYPE_PICTURE_PARAMETER_SET => {
            sample.extend_from_slice(&(nalu.len() as u32).to_be_bytes());
            sample.extend_from_slice(nalu);
            H264NaluAppend::Appended {
                keyframe: nalu_type == NAL_UNIT_TYPE_CODED_SLICE_OF_IDR_PICTURE,
            }
        }
        NAL_UNIT_TYPE_SEQUENCE_PARAMETER_SET => match decode_h264_sps(nalu) {
            Ok(_) => {
                sample.extend_from_slice(&(nalu.len() as u32).to_be_bytes());
                sample.extend_from_slice(nalu);
                H264NaluAppend::Appended { keyframe: false }
            }
            Err(error) => H264NaluAppend::RejectedSps(error),
        },
        _ => H264NaluAppend::Ignored,
    }
}

fn ensure_h264_length_prefixed(access_unit: &mut AccessUnit) -> bool {
    match detect_h264_framing(&access_unit.data, 4) {
        Some(H264Framing::Avcc) => return true,
        Some(H264Framing::AnnexB) => {}
        None => return false,
    }

    let mut sample = BytesMut::with_capacity(access_unit.data.len());
    let mut key = access_unit.key;

    for nalu in h264::iterate_annex_b(&access_unit.data) {
        if nalu.is_empty() {
            continue;
        }

        match append_h264_nalu_to_avcc_sample(&mut sample, nalu) {
            H264NaluAppend::Appended { keyframe } => key |= keyframe,
            H264NaluAppend::RejectedSps(error) => {
                debug!(
                    sps_bytes = nalu.len(),
                    error = ?error,
                    "dropping invalid H.264 SPS NALU before AVCC packetization"
                );
            }
            H264NaluAppend::Ignored => {}
        }
    }

    if sample.is_empty() {
        return false;
    }

    access_unit.data = sample.freeze();
    access_unit.key = key;
    true
}

fn strip_h264_parameter_sets(access_unit: &mut AccessUnit) -> Result<bool, H264SampleError> {
    let mut scan = access_unit.data.as_ref();
    let mut has_parameter_set = false;
    let mut has_empty_nalu = false;
    let mut has_media_nalu = false;
    while let Some(nalu) = next_h264_length_prefixed_nalu(&mut scan)? {
        if nalu.is_empty() {
            has_empty_nalu = true;
            continue;
        }
        match nalu[0] & NAL_UNIT_TYPE_MASK {
            NAL_UNIT_TYPE_SEQUENCE_PARAMETER_SET | NAL_UNIT_TYPE_PICTURE_PARAMETER_SET => {
                has_parameter_set = true;
            }
            _ => {
                has_media_nalu = true;
            }
        }
    }

    if !has_media_nalu {
        return Ok(false);
    }
    if !has_parameter_set && !has_empty_nalu {
        return Ok(true);
    }

    let mut data = access_unit.data.as_ref();
    let mut sample = BytesMut::with_capacity(access_unit.data.len());
    while let Some(nalu) = next_h264_length_prefixed_nalu(&mut data)? {
        if nalu.is_empty() {
            continue;
        }

        match nalu[0] & NAL_UNIT_TYPE_MASK {
            NAL_UNIT_TYPE_SEQUENCE_PARAMETER_SET | NAL_UNIT_TYPE_PICTURE_PARAMETER_SET => {}
            _ => {
                sample.extend_from_slice(&(nalu.len() as u32).to_be_bytes());
                sample.extend_from_slice(nalu);
            }
        }
    }

    access_unit.data = sample.freeze();
    Ok(true)
}

fn audio_config_signature(audio_units: &[AccessUnit]) -> Option<AudioConfigSignature> {
    for unit in audio_units {
        if let Some(header) = AdtsHeader::read_from(&unit.data) {
            return Some(AudioConfigSignature::Aac {
                stream_type: unit.stream_type,
                profile: header.profile as u8,
                sampling_frequency: header.sampling_frequency.as_u32(),
                channel_configuration: header.channel_configuration as u8,
            });
        }
        if let Ok(header) = decode_frame_header(&unit.data) {
            return Some(AudioConfigSignature::Flac {
                sample_rate: header.sample_rate,
                channels: header.channels,
                bits_per_sample: header.bps,
            });
        }
    }
    None
}

/// Duration of an audio access unit as a sample count and its rate: Opus at
/// its fixed 48 kHz clock, PCM from its byte count, FLAC from its block
/// size, AAC 1,024 samples.
fn audio_access_unit_samples(
    access_unit: &AccessUnit,
    audio_config: Option<AudioTrackConfig>,
) -> Option<(u64, u32)> {
    match audio_config {
        Some(AudioTrackConfig::Aac) => {
            let header = AdtsHeader::read_from(&access_unit.data)?;
            let sample_rate = header.sampling_frequency.as_u32();
            return (sample_rate > 0).then_some((1_024, sample_rate));
        }
        Some(AudioTrackConfig::Pcm(pcm)) => {
            let valid_size = match pcm.sample_kind {
                PcmSampleKind::Integer => matches!(pcm.sample_size, 16 | 24 | 32),
                PcmSampleKind::Float => matches!(pcm.sample_size, 32 | 64),
            };
            if !valid_size || pcm.sample_rate == 0 || pcm.channel_count == 0 {
                return None;
            }
            let bytes_per_frame =
                usize::from(pcm.sample_size / 8).checked_mul(usize::from(pcm.channel_count))?;
            if access_unit.data.is_empty()
                || !access_unit.data.len().is_multiple_of(bytes_per_frame)
            {
                return None;
            }
            let frames = u64::try_from(access_unit.data.len() / bytes_per_frame).ok()?;
            return Some((frames, pcm.sample_rate));
        }
        Some(AudioTrackConfig::Opus(_)) => {
            return Some((
                u64::from(opus_packet_info(&access_unit.data)?.duration_samples),
                48_000,
            ));
        }
        None => {}
    }
    for offset in [0, 12, 4] {
        let Some(data) = access_unit.data.get(offset..) else {
            continue;
        };
        match detect_audio(data) {
            AudioType::FLAC => {
                let header = decode_frame_header(data).ok()?;
                if header.sample_rate == 0 {
                    return None;
                }
                return Some((u64::from(header.block_size), header.sample_rate));
            }
            AudioType::AAC => {
                let header = AdtsHeader::read_from(data)?;
                let sample_rate = header.sampling_frequency.as_u32();
                return (sample_rate > 0).then_some((1_024, sample_rate));
            }
            _ => {}
        }
    }
    None
}

fn audio_codec_name(
    audio_units: &[AccessUnit],
    audio_config: Option<AudioTrackConfig>,
) -> Option<&'static str> {
    if let Some(config) = audio_config {
        return Some(match config {
            AudioTrackConfig::Aac => "aac",
            AudioTrackConfig::Pcm(pcm) => {
                match (pcm.sample_kind, pcm.sample_size, pcm.little_endian) {
                    (PcmSampleKind::Integer, 16, true) => "pcm_s16le",
                    (PcmSampleKind::Integer, 24, true) => "pcm_s24le",
                    (PcmSampleKind::Integer, 32, true) => "pcm_s32le",
                    (PcmSampleKind::Float, 32, true) => "pcm_f32le",
                    (PcmSampleKind::Float, 64, true) => "pcm_f64le",
                    (PcmSampleKind::Integer, _, false) => "pcm_integer_be",
                    (PcmSampleKind::Float, _, false) => "pcm_float_be",
                    (PcmSampleKind::Integer, _, true) => "pcm_integer_le",
                    (PcmSampleKind::Float, _, true) => "pcm_float_le",
                }
            }
            AudioTrackConfig::Opus(_) => "opus",
        });
    }
    audio_units
        .first()
        .map(|unit| match detect_audio(&unit.data) {
            AudioType::FLAC => "flac",
            AudioType::AAC => "aac",
            _ => "unknown",
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use playlists::Options;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex as StdMutex;

    #[derive(Default)]
    struct CapturingPublisher {
        parts: StdMutex<Vec<PublishedFmp4Part>>,
    }

    #[async_trait::async_trait]
    impl Fmp4PartPublisher for CapturingPublisher {
        async fn publish_fmp4_part(&self, part: PublishedFmp4Part) -> Result<(), String> {
            self.parts.lock().unwrap().push(part);
            Ok(())
        }
    }

    #[derive(Default)]
    struct CapturingAccessUnitSink {
        access_units: StdMutex<Vec<AccessUnit>>,
        finished: AtomicBool,
    }

    #[async_trait::async_trait]
    impl AccessUnitSink for CapturingAccessUnitSink {
        async fn push_access_unit(&self, access_unit: AccessUnit) -> Result<(), String> {
            self.access_units.lock().unwrap().push(access_unit);
            Ok(())
        }

        async fn finish(&self) -> Result<(), String> {
            self.finished.store(true, Ordering::Relaxed);
            Ok(())
        }
    }

    #[tokio::test]
    async fn sink_only_bridge_never_packages_the_duplicate_source() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let sink = Arc::new(CapturingAccessUnitSink::default());
        let mut bridge = TsFmp4Bridge::new_access_unit_sink_only(
            9_001,
            0,
            playlists,
            DEFAULT_MIN_PART_MS,
            sink.clone(),
        );
        bridge
            .dispatch_access_unit(h264_access_unit(90_000, 90_000), false)
            .await;
        bridge.finish().await;

        let access_units = sink.access_units.lock().unwrap();
        assert_eq!(access_units.len(), 1);
        assert_eq!(access_units[0].pts, 90_000);
        assert!(sink.finished.load(Ordering::Relaxed));
        assert!(!bridge.publish_source);
        assert!(bridge.segmenter.video_buf.is_empty());
    }

    #[test]
    fn continuity_reset_preserves_stream_sequence_numbers() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let mut segmenter = Fmp4Segmenter::new(
            77,
            0,
            playlists,
            TimestampInput::MillisAbsolute,
            DEFAULT_MIN_PART_MS,
        );
        segmenter.seg_seq = 43;
        segmenter.published_parts = 2_401;
        segmenter.reset();

        assert_eq!(segmenter.seg_seq, 43);
        assert_eq!(segmenter.published_parts, 2_401);
        assert!(segmenter.force_next_init);
    }

    #[test]
    fn a_key_frame_starts_a_part_of_several_frames() {
        let (playlists, _, _) = Playlists::new(Options::default());
        // Parts of 200 ms: five frames at 24 frames a second.
        let mut segmenter =
            Fmp4Segmenter::new(77, 0, playlists, TimestampInput::MillisAbsolute, 200);
        let frame = |index: u64, key: bool| AccessUnit {
            key,
            pts: index * 3_750,
            dts: index * 3_750,
            data: Bytes::new(),
            stream_type: PSI_STREAM_H264,
            id: index,
        };
        // A key frame and two more frames are buffered: 125 ms.
        for (index, key) in [(0, true), (1, false), (2, false)] {
            let unit = frame(index, key);
            segmenter.video_timestamps.push(unit.dts);
            segmenter.video_buf.push(unit);
        }
        // The next frame of the group does not end the part.
        assert_eq!(segmenter.flush_reason_before(&frame(3, false)), None);
        // A key frame ends it, although the part is shorter than its target.
        assert_eq!(
            segmenter.flush_reason_before(&frame(3, true)),
            Some("keyframe")
        );
        // After 200 ms any frame ends it.
        assert_eq!(
            segmenter.flush_reason_before(&frame(5, false)),
            Some("target-duration")
        );

        // A stream of key frames only is cut by duration, not at each frame.
        segmenter.video_buf.clear();
        segmenter.video_timestamps.clear();
        for index in 0..2 {
            let unit = frame(index, true);
            segmenter.video_timestamps.push(unit.dts);
            segmenter.video_buf.push(unit);
        }
        assert_eq!(segmenter.flush_reason_before(&frame(2, true)), None);
        assert_eq!(
            segmenter.flush_reason_before(&frame(5, true)),
            Some("target-keyframe")
        );
    }

    fn h264_access_unit(pts: u64, dts: u64) -> AccessUnit {
        AccessUnit {
            key: true,
            pts,
            dts,
            data: Bytes::new(),
            stream_type: PSI_STREAM_H264,
            id: 0,
        }
    }

    fn audio_access_unit(pts: u64, dts: u64) -> AccessUnit {
        AccessUnit {
            key: false,
            pts,
            dts,
            data: Bytes::new(),
            stream_type: PSI_STREAM_AAC,
            id: 0,
        }
    }

    fn aac_access_unit_ticks(index: u64) -> AccessUnit {
        let payload = [index as u8, 0x22, 0x33, 0x44];
        let mut data = access_unit::aac::create_adts_header(0x66, 2, 48_000, payload.len(), false);
        data.extend_from_slice(&payload);
        let timestamp = index * 1_920;
        AccessUnit {
            key: false,
            pts: timestamp,
            dts: timestamp,
            data: Bytes::from(data),
            stream_type: PSI_STREAM_AAC,
            id: index,
        }
    }

    fn read_u32(bytes: &[u8]) -> u32 {
        u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    fn read_u64(bytes: &[u8]) -> u64 {
        u64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ])
    }

    fn box_type_offsets(data: &[u8], box_type: &[u8; 4]) -> Vec<usize> {
        data.windows(4)
            .enumerate()
            .filter_map(|(offset, window)| (window == box_type).then_some(offset))
            .collect()
    }

    fn tfdt_decode_time(data: &[u8]) -> u64 {
        let tfdt = box_type_offsets(data, b"tfdt")[0];
        match data[tfdt + 4] {
            0 => u64::from(read_u32(&data[tfdt + 8..tfdt + 12])),
            1 => read_u64(&data[tfdt + 8..tfdt + 16]),
            version => panic!("unexpected tfdt version {version}"),
        }
    }

    fn trun_sample_durations(data: &[u8]) -> Vec<u32> {
        let trun = box_type_offsets(data, b"trun")[0];
        let sample_count = read_u32(&data[trun + 8..trun + 12]) as usize;
        let mut durations = Vec::with_capacity(sample_count);
        let mut offset = trun + 16;
        for _ in 0..sample_count {
            durations.push(read_u32(&data[offset..offset + 4]));
            offset += 8;
        }
        durations
    }

    fn push_len_prefixed_nalu(out: &mut BytesMut, nalu: &[u8]) {
        out.extend_from_slice(&(nalu.len() as u32).to_be_bytes());
        out.extend_from_slice(nalu);
    }

    fn h264_annex_b_sample(nalus: &[&[u8]]) -> Bytes {
        let mut data = BytesMut::new();
        for nalu in nalus {
            data.extend_from_slice(&[0x00, 0x00, 0x01]);
            data.extend_from_slice(nalu);
        }
        data.freeze()
    }

    const H264_SPS_720P: &[u8] = &[
        0x67, 0x42, 0xc0, 0x1f, 0xda, 0x01, 0x40, 0x16, 0xec, 0x05, 0xa8, 0x08, 0x08, 0x0a, 0x00,
        0x00, 0x03, 0x00, 0x02, 0x00, 0x00, 0x03, 0x00, 0x65, 0x1e, 0x30, 0x65, 0x40,
    ];
    const H264_SPS_360P: &[u8] = &[
        0x67, 0x42, 0xc0, 0x1e, 0xda, 0x02, 0x80, 0xbf, 0xe5, 0xc0, 0x5a, 0x80, 0x80, 0x80, 0xa0,
        0x00, 0x00, 0x03, 0x00, 0x20, 0x00, 0x00, 0x06, 0x51, 0xe2, 0xc5, 0xd4,
    ];
    const H264_PPS: &[u8] = &[0x68, 0xce, 0x3c, 0x80];
    const H264_CHANGED_PPS: &[u8] = &[0x68, 0xce, 0x3c, 0x81];
    const H264_IDR: &[u8] = &[0x65, 0x88, 0x84, 0x00];
    const H264_NON_IDR: &[u8] = &[0x41, 0x9a, 0x22];
    const H264_INVALID_SPS: &[u8] = &[0x67, 0x00];

    fn h264_sample(sps: &[u8], pps: &[u8], media: &[u8]) -> Bytes {
        let mut data = BytesMut::new();
        push_len_prefixed_nalu(&mut data, sps);
        push_len_prefixed_nalu(&mut data, pps);
        push_len_prefixed_nalu(&mut data, media);
        data.freeze()
    }

    #[tokio::test]
    async fn publish_only_skips_local_cache_and_preserves_canonical_part_timing() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let publisher = Arc::new(CapturingPublisher::default());
        let mut segmenter = Fmp4Segmenter::new_publish_only(
            77,
            0,
            Arc::clone(&playlists),
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
            publisher.clone(),
        );
        let mut first = h264_access_unit(0, 0);
        first.data = h264_sample(H264_SPS_720P, H264_PPS, H264_IDR);
        segmenter.push_access_unit(first).await;

        let mut second = h264_access_unit(6_000, 6_000);
        second.key = false;
        let mut second_data = BytesMut::new();
        push_len_prefixed_nalu(&mut second_data, H264_NON_IDR);
        second.data = second_data.freeze();
        segmenter.push_access_unit(second).await;

        {
            // Two frames give one interval, not yet a steady rate: the
            // second frame waits for the next one, as before.
            let parts = publisher.parts.lock().unwrap();
            assert_eq!(parts.len(), 1);
            assert!(parts[0].duration_ms > 0);
            assert!(parts[0].published_at_unix_ns >= parts[0].packaged_at_unix_ns);
        }
        assert_eq!(playlists.active(), 0);
        assert!(playlists.chunk_cache.stream_handles().is_empty());
    }

    fn h264_frame(dts: u64, key: bool) -> AccessUnit {
        let mut unit = h264_access_unit(dts, dts);
        unit.key = key;
        unit.data = if key {
            h264_sample(H264_SPS_720P, H264_PPS, H264_IDR)
        } else {
            let mut data = BytesMut::new();
            push_len_prefixed_nalu(&mut data, H264_NON_IDR);
            data.freeze()
        };
        unit
    }

    /// (duration, key frame, frames, first decode time) of each part.
    fn part_shapes(publisher: &CapturingPublisher) -> Vec<(u32, bool, usize, u64)> {
        publisher
            .parts
            .lock()
            .unwrap()
            .iter()
            .map(|part| {
                (
                    part.duration_ms,
                    part.keyframe,
                    part.video_units,
                    tfdt_decode_time(&part.bytes),
                )
            })
            .collect()
    }

    fn video_segmenter(
        part_ms: u32,
        flush_on_complete: bool,
    ) -> (Fmp4Segmenter, Arc<CapturingPublisher>) {
        let (playlists, _, _) = Playlists::new(Options::default());
        let publisher = Arc::new(CapturingPublisher::default());
        let mut segmenter = Fmp4Segmenter::new_publish_only(
            77,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            part_ms,
            publisher.clone(),
        );
        segmenter.set_flush_on_complete(flush_on_complete);
        (segmenter, publisher)
    }

    #[tokio::test]
    async fn video_part_leaves_when_its_last_frame_completes_it() {
        // 30 frames a second (3,000 ticks), parts of 100 ms: three frames.
        // Frames 0..=2 make the first part, a key frame at 5 cuts a short
        // part 3..=4, and frames 5..=7 make the next full part.
        let frames: Vec<(u64, bool)> = (0..9_u64)
            .map(|index| (index * 3_000, index == 0 || index == 5))
            .collect();
        let mut shapes = Vec::new();
        for flush_on_complete in [true, false] {
            let (mut segmenter, publisher) = video_segmenter(100, flush_on_complete);
            let mut parts_after = Vec::new();
            for (dts, key) in &frames {
                segmenter.push_access_unit(h264_frame(*dts, *key)).await;
                parts_after.push(publisher.parts.lock().unwrap().len());
            }
            segmenter.finish().await;
            if flush_on_complete {
                // The part leaves with its third frame, not with the fourth.
                assert_eq!(parts_after, vec![0, 0, 1, 1, 1, 2, 2, 3, 3]);
            } else {
                assert_eq!(parts_after, vec![0, 0, 0, 1, 1, 2, 2, 2, 3]);
            }
            shapes.push(part_shapes(&publisher));
        }
        // The parts are the same either way: durations, key frames, frame
        // counts and decode times do not change, only when a part leaves.
        assert_eq!(shapes[0], shapes[1]);
        assert_eq!(
            shapes[0],
            vec![
                (100, true, 3, 0),
                (67, false, 2, 9_000),
                (100, true, 3, 15_000),
                // The last frame is closed by `finish` at the frame interval.
                (33, false, 1, 24_000),
            ]
        );
    }

    #[tokio::test]
    async fn one_frame_parts_leave_with_their_frame() {
        let (mut segmenter, publisher) = video_segmenter(33, true);
        // The first two frames give one interval: not yet a steady rate, so
        // they wait for the next frame, as before. From the third frame on
        // the last two intervals agree and every frame leaves at once.
        segmenter.push_access_unit(h264_frame(0, true)).await;
        assert_eq!(publisher.parts.lock().unwrap().len(), 0);
        for index in 1..5_u64 {
            segmenter
                .push_access_unit(h264_frame(index * 3_000, false))
                .await;
            let expected = if index == 1 { 1 } else { index + 1 };
            assert_eq!(publisher.parts.lock().unwrap().len() as u64, expected);
        }
        let shapes = part_shapes(&publisher);
        assert!(shapes
            .iter()
            .all(|(duration, _, frames, _)| *duration == 33 && *frames == 1));
        assert_eq!(
            shapes.iter().map(|shape| shape.3).collect::<Vec<_>>(),
            vec![0, 3_000, 6_000, 9_000, 12_000]
        );
        assert!(shapes[0].1 && shapes[1..].iter().all(|shape| !shape.1));
    }

    #[tokio::test]
    async fn nominal_frame_rate_flushes_frames_one_and_two_immediately() {
        let (mut segmenter, publisher) = video_segmenter(33, true);
        segmenter.set_nominal_video_frame_rate_millihertz(30_000);
        let frames = [0, 3_000, 6_000, 9_000, 12_000];
        let parts_after = push_frames(&mut segmenter, &publisher, &frames).await;
        assert_eq!(parts_after, vec![1, 2, 3, 4, 5]);
        let timeline = video_timeline(&publisher);
        assert_parts_join(&timeline);
        assert_eq!(
            timeline,
            vec![
                (0, 3_000, 0),
                (3_000, 3_000, 3_000),
                (6_000, 3_000, 6_000),
                (9_000, 3_000, 9_000),
                (12_000, 3_000, 12_000),
            ]
        );
    }

    #[tokio::test]
    async fn one_unit_per_part_cuts_every_frame_with_its_exact_duration() {
        // `--video-part frame`: min_part_ms 0. 30000/1001 frames a second:
        // 3,003 ticks, 33,367 µs.
        let (mut segmenter, publisher) =
            video_segmenter(crate::part_timing::ONE_UNIT_PER_PART_MS, true);
        for index in 0..6_u64 {
            segmenter
                .push_access_unit(h264_frame(index * 3_003, index == 0))
                .await;
        }
        let parts = publisher.parts.lock().unwrap();
        // Every frame is a part. The first two wait for the next frame (no
        // steady rate yet); the rest leave with themselves.
        assert_eq!(parts.len(), 6);
        assert!(parts.iter().all(|part| part.video_units == 1));
        assert!(parts.iter().all(|part| part.duration_us == 33_367));
        assert!(parts.iter().all(|part| part.duration_ms == 33));
        assert!(parts.iter().all(|part| part.duration_samples.is_none()));
    }

    #[tokio::test]
    async fn pcm_parts_of_twelve_samples_close_instead_of_growing() {
        // 12 samples are 0 whole ms; counted in samples, each access unit
        // completes a part of one unit.
        let (playlists, _, _) = Playlists::new(Options::default());
        let publisher = Arc::new(CapturingPublisher::default());
        let mut segmenter = Fmp4Segmenter::new_publish_only(
            78,
            0,
            playlists,
            TimestampInput::MillisAbsolute,
            DEFAULT_MIN_PART_MS,
            publisher.clone(),
        );
        segmenter.set_min_part_us(0);
        segmenter.set_pcm_audio_config(Some(PcmAudioConfig {
            sample_rate: 48_000,
            channel_count: 2,
            sample_size: 24,
            little_endian: true,
            sample_kind: PcmSampleKind::Integer,
        }));
        for index in 0..8_u64 {
            segmenter
                .push_access_unit(AccessUnit {
                    key: true,
                    pts: index / 4,
                    dts: index / 4,
                    data: Bytes::from(vec![index as u8; 12 * 2 * 3]),
                    stream_type: PSI_STREAM_PRIVATE_DATA,
                    id: index,
                })
                .await;
            assert!(segmenter.audio_buf.is_empty(), "unit {index} is buffered");
        }
        // The boxer writes PCM at a timescale of 1,000 and drops each
        // access unit of under 1 ms, so it publishes nothing of these parts
        // (a boxer change: timescale = sample rate). The AEP1 fMP4 rendition
        // therefore joins sub-ms PCM epochs into whole-ms access units
        // before they reach the segmenter (audio_epoch_hls::Fmp4Rendition).
        // A 48-sample unit is whole, and its part is exact.
        assert!(publisher.parts.lock().unwrap().is_empty());
        segmenter
            .push_access_unit(AccessUnit {
                key: true,
                pts: 2,
                dts: 2,
                data: Bytes::from(vec![7_u8; 48 * 2 * 3]),
                stream_type: PSI_STREAM_PRIVATE_DATA,
                id: 100,
            })
            .await;
        assert!(segmenter.audio_buf.is_empty());
        let parts = publisher.parts.lock().unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].audio_units, 1);
        assert_eq!(parts[0].duration_samples, Some(48));
        assert_eq!(parts[0].sample_rate, Some(48_000));
        assert_eq!(parts[0].duration_us, 1_000);
        assert_eq!(parts[0].duration_ms, 1);
    }

    /// (tfdt, duration in ticks, presentation time of the first frame) of
    /// each video part.
    fn video_timeline(publisher: &CapturingPublisher) -> Vec<(u64, u64, i64)> {
        publisher
            .parts
            .lock()
            .unwrap()
            .iter()
            .map(|part| {
                let data = &part.bytes;
                let tfdt = tfdt_decode_time(data);
                let trun = box_type_offsets(data, b"trun")[0];
                let samples = read_u32(&data[trun + 8..trun + 12]) as usize;
                // Video samples: duration, size, flags, composition offset.
                let first_offset = read_u32(&data[trun + 28..trun + 32]) as i32;
                let duration = (0..samples)
                    .map(|index| u64::from(read_u32(&data[trun + 16 + 16 * index..])))
                    .sum::<u64>();
                (tfdt, duration, tfdt as i64 + i64::from(first_offset))
            })
            .collect()
    }

    /// Every part starts where the one before it ends.
    fn assert_parts_join(timeline: &[(u64, u64, i64)]) {
        for pair in timeline.windows(2) {
            assert_eq!(pair[1].0, pair[0].0 + pair[0].1, "{timeline:?}");
        }
    }

    /// Push frames of these decode (= presentation) times and return the
    /// number of parts published after each.
    async fn push_frames(
        segmenter: &mut Fmp4Segmenter,
        publisher: &CapturingPublisher,
        dts: &[u64],
    ) -> Vec<usize> {
        let mut parts_after = Vec::new();
        for (index, dts) in dts.iter().enumerate() {
            segmenter
                .push_access_unit(h264_frame(*dts, index == 0))
                .await;
            parts_after.push(publisher.parts.lock().unwrap().len());
        }
        parts_after
    }

    #[tokio::test]
    async fn completed_parts_join_across_a_dropped_frame() {
        // One-frame parts at 30 fps; the frame at 12,000 never arrives.
        let frames = [0, 3_000, 6_000, 9_000, 15_000, 18_000, 21_000, 24_000];
        for flush_on_complete in [true, false] {
            let (mut segmenter, publisher) = video_segmenter(33, flush_on_complete);
            let parts_after = push_frames(&mut segmenter, &publisher, &frames).await;
            let timeline = video_timeline(&publisher);
            assert_parts_join(&timeline);
            // Each frame is presented at its own time.
            assert_eq!(
                timeline.iter().map(|part| part.2).collect::<Vec<_>>(),
                frames[..timeline.len()]
                    .iter()
                    .map(|dts| *dts as i64)
                    .collect::<Vec<_>>()
            );
            if flush_on_complete {
                // The part at 9,000 was closed at once with the end 12,000.
                // The frame at 15,000 starts the next part at 12,000; the
                // intervals differ after it, so the parts at 15,000 and
                // 18,000 wait for their next frame, and from 21,000 the rate
                // is steady again.
                assert_eq!(parts_after, vec![0, 1, 3, 4, 4, 5, 7, 8]);
                assert_eq!(
                    timeline,
                    vec![
                        (0, 3_000, 0),
                        (3_000, 3_000, 3_000),
                        (6_000, 3_000, 6_000),
                        (9_000, 3_000, 9_000),
                        (12_000, 6_000, 15_000),
                        (18_000, 3_000, 18_000),
                        (21_000, 3_000, 21_000),
                        (24_000, 3_000, 24_000),
                    ]
                );
            } else {
                assert_eq!(parts_after, vec![0, 1, 2, 3, 4, 5, 6, 7]);
                // The frame before the hole carries it, as it always did.
                assert_eq!(timeline[3], (9_000, 6_000, 9_000));
            }
        }
    }

    #[tokio::test]
    async fn completed_parts_join_with_millisecond_timestamps() {
        // 30 fps from a millisecond clock (RTMP, FLV): 33, 33, 34 ms frames.
        let frames = (0..30_u64)
            .map(|index| (index * 1_000 + 15) / 30 * 90)
            .collect::<Vec<_>>();
        let (mut segmenter, publisher) = video_segmenter(33, true);
        let parts_after = push_frames(&mut segmenter, &publisher, &frames).await;
        // From the third frame on every frame leaves with itself.
        for (index, parts) in parts_after.iter().enumerate().skip(2) {
            assert_eq!(*parts, index + 1, "{parts_after:?}");
        }
        let timeline = video_timeline(&publisher);
        assert_parts_join(&timeline);
        for (part, dts) in timeline.iter().zip(&frames) {
            // Presented at its own time; decoded at most 2 ms from it.
            assert_eq!(part.2, *dts as i64);
            assert!(
                part.0.abs_diff(*dts) <= STEADY_FRAME_TOLERANCE_TICKS,
                "{timeline:?}"
            );
            assert!((2_970..=3_060 + 90).contains(&part.1), "{timeline:?}");
        }
    }

    #[tokio::test]
    async fn frame_after_a_stall_is_not_a_part_of_the_whole_stall() {
        // Steady 30 fps, then the source stalls for one second.
        let mut frames = (0..5_u64).map(|index| index * 3_000).collect::<Vec<_>>();
        let resumed = 12_000 + 90_000;
        frames.extend([resumed, resumed + 3_000, resumed + 6_000, resumed + 9_000]);
        let (mut segmenter, publisher) = video_segmenter(33, true);
        let parts_after = push_frames(&mut segmenter, &publisher, &frames).await;
        // The frame after the stall does not leave at once with the stall as
        // its duration: it waits for the next frame, as before.
        assert_eq!(parts_after[4], 5);
        assert_eq!(parts_after[5], 5);
        assert_eq!(parts_after[6], 6);
        let timeline = video_timeline(&publisher);
        assert_parts_join(&timeline);
        // The stall is in the decode time of the part that the first frame
        // after it starts, which is presented at its own time.
        assert_eq!(
            timeline[5],
            (15_000, resumed + 3_000 - 15_000, resumed as i64)
        );
    }

    #[tokio::test]
    async fn completed_part_with_a_dropped_frame_keeps_its_target_duration() {
        // 200 ms parts at 30 fps: the frame at 12,000 is dropped. The part is
        // not closed early on the doubled interval; it closes at 18,000.
        let mut frames = vec![0, 3_000, 6_000, 9_000];
        frames.extend((5..13_u64).map(|index| index * 3_000));
        let (mut segmenter, publisher) = video_segmenter(200, true);
        push_frames(&mut segmenter, &publisher, &frames).await;
        let timeline = video_timeline(&publisher);
        assert_eq!(timeline[0], (0, 18_000, 0));
        assert_parts_join(&timeline);
    }

    #[tokio::test]
    async fn muxed_stream_does_not_replace_combined_init_with_video_only_init() {
        for flush_on_complete in [false, true] {
            muxed_stream_keeps_combined_init(flush_on_complete).await;
        }
    }

    async fn muxed_stream_keeps_combined_init(flush_on_complete: bool) {
        let (playlists, _, _) = Playlists::new(Options::default());
        let publisher = Arc::new(CapturingPublisher::default());
        let mut segmenter = Fmp4Segmenter::new_publish_only(
            77,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
            publisher.clone(),
        );
        segmenter.set_flush_on_complete(flush_on_complete);

        let mut first = h264_access_unit(0, 0);
        first.data = h264_sample(H264_SPS_720P, H264_PPS, H264_IDR);
        segmenter.push_access_unit(first).await;

        let mut second = h264_access_unit(6_000, 6_000);
        second.key = false;
        let mut second_data = BytesMut::new();
        push_len_prefixed_nalu(&mut second_data, H264_NON_IDR);
        second.data = second_data.freeze();
        segmenter.push_access_unit(second).await;

        let payload = [0x11, 0x22, 0x33, 0x44];
        let mut aac = access_unit::aac::create_adts_header(0x66, 2, 48_000, payload.len(), false);
        aac.extend_from_slice(&payload);
        segmenter
            .push_access_unit(AccessUnit {
                key: false,
                pts: 6_000,
                dts: 6_000,
                data: Bytes::from(aac),
                stream_type: PSI_STREAM_AAC,
                id: 1,
            })
            .await;

        for timestamp in [12_000, 18_000] {
            let mut video = h264_access_unit(timestamp, timestamp);
            video.key = false;
            let mut data = BytesMut::new();
            push_len_prefixed_nalu(&mut data, H264_NON_IDR);
            video.data = data.freeze();
            segmenter.push_access_unit(video).await;
        }

        let mut parts = publisher.parts.lock().unwrap().clone();
        if flush_on_complete {
            // From the third frame the rate is steady and each 67 ms frame
            // completes its 50 ms part at once, so the last frame leaves
            // without waiting for another. The parts before it are the same.
            assert_eq!(parts.len(), 4);
            assert!(parts[3].init.is_none());
            assert_eq!(parts[3].video_units, 1);
            parts.pop();
        }
        assert_eq!(parts.len(), 3);
        let video_init = parts[0].init.as_ref().expect("video init");
        let combined_init = parts[1].init.as_ref().expect("combined init");
        assert!(video_init.windows(4).any(|window| window == b"avc1"));
        assert!(!video_init.windows(4).any(|window| window == b"mp4a"));
        assert!(combined_init.windows(4).any(|window| window == b"avc1"));
        assert!(combined_init.windows(4).any(|window| window == b"mp4a"));
        assert_eq!(
            combined_init
                .windows(4)
                .filter(|window| *window == b"trex")
                .count(),
            2
        );
        assert!(parts[2].init.is_none());
    }

    #[tokio::test]
    async fn aac_decode_timeline_is_contiguous_across_audio_parts() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let publisher = Arc::new(CapturingPublisher::default());
        let mut segmenter = Fmp4Segmenter::new_publish_only(
            77,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            200,
            publisher.clone(),
        );

        for index in 0..20 {
            segmenter
                .push_access_unit(aac_access_unit_ticks(index))
                .await;
        }
        segmenter.finish().await;

        let parts = publisher.parts.lock().unwrap();
        assert_eq!(parts.len(), 2);
        assert!(parts[0]
            .init
            .as_ref()
            .expect("AAC init segment")
            .windows(4)
            .any(|window| window == b"mp4a"));

        let mut expected_decode_time = 0;
        for part in parts.iter() {
            assert_eq!(part.audio_codec, Some("aac"));
            assert!(!part.keyframe);
            assert_eq!(tfdt_decode_time(&part.bytes), expected_decode_time);
            let durations = trun_sample_durations(&part.bytes);
            assert_eq!(durations.len(), 10);
            assert!(durations.iter().all(|duration| *duration == 1_024));
            expected_decode_time += durations
                .iter()
                .map(|duration| u64::from(*duration))
                .sum::<u64>();
        }
        assert_eq!(expected_decode_time, 20 * 1_024);
    }

    #[test]
    fn fmp4_segmenter_rebases_large_mpeg_ts_timestamps() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let mut segmenter = Fmp4Segmenter::new(
            0,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
        );
        let mut first = h264_access_unit(9_000_000_000, 8_999_997_000);
        let mut second = h264_access_unit(9_000_003_000, 9_000_000_000);

        segmenter.normalize_timestamps(&mut first);
        segmenter.normalize_timestamps(&mut second);

        assert_eq!(first.dts, 0);
        assert_eq!(first.pts, 3_000);
        assert_eq!(second.dts, 3_000);
        assert_eq!(second.pts, 6_000);
    }

    #[test]
    fn fmp4_segmenter_allows_audio_to_start_before_first_video_dts() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let mut segmenter = Fmp4Segmenter::new(
            0,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
        );
        segmenter.timestamp_base_input = Some(127_920);

        assert!(!segmenter.timestamp_went_backwards(&audio_access_unit(126_000, 126_000)));
        assert!(segmenter.timestamp_went_backwards(&h264_access_unit(126_000, 126_000)));
    }

    #[test]
    fn strips_h264_parameter_sets_from_media_sample() {
        let mut data = BytesMut::new();
        push_len_prefixed_nalu(&mut data, &[0x67, 0x01, 0x02]);
        push_len_prefixed_nalu(&mut data, &[0x68, 0x03, 0x04]);
        push_len_prefixed_nalu(&mut data, &[0x65, 0x05, 0x06]);
        let mut access_unit = h264_access_unit(0, 0);
        access_unit.data = data.freeze();

        assert!(strip_h264_parameter_sets(&mut access_unit).unwrap());

        let nalus: Vec<&[u8]> = h264::iterate_avcc(&access_unit.data, 4).collect();
        assert_eq!(nalus, vec![&[0x65, 0x05, 0x06][..]]);
    }

    #[test]
    fn rejects_truncated_h264_length_prefixed_sample() {
        let mut data = BytesMut::new();
        data.extend_from_slice(&5u32.to_be_bytes());
        data.extend_from_slice(&[0x65, 0x88]);
        let mut access_unit = h264_access_unit(0, 0);
        access_unit.data = data.freeze();

        assert_eq!(
            strip_h264_parameter_sets(&mut access_unit),
            Err(H264SampleError::TruncatedNalu {
                declared: 5,
                remaining: 2
            })
        );
    }

    #[test]
    fn annex_b_packetization_keeps_valid_h264_sps() {
        let mut access_unit = h264_access_unit(0, 0);
        access_unit.key = false;
        access_unit.data = h264_annex_b_sample(&[H264_SPS_720P, H264_PPS, H264_IDR]);

        assert!(ensure_h264_length_prefixed(&mut access_unit));
        assert!(access_unit.key);

        let nalus: Vec<&[u8]> = h264::iterate_avcc(&access_unit.data, 4).collect();
        assert_eq!(
            nalus,
            vec![H264_SPS_720P, H264_PPS, &[0x65, 0x88, 0x84][..]]
        );
    }

    #[test]
    fn annex_b_packetization_drops_invalid_h264_sps_candidates() {
        let mut access_unit = h264_access_unit(0, 0);
        access_unit.key = false;
        access_unit.data = h264_annex_b_sample(&[H264_INVALID_SPS, H264_NON_IDR]);

        assert!(ensure_h264_length_prefixed(&mut access_unit));
        assert!(!access_unit.key);

        let nalus: Vec<&[u8]> = h264::iterate_avcc(&access_unit.data, 4).collect();
        assert_eq!(nalus, vec![H264_NON_IDR]);
    }

    #[test]
    fn avcc_nalu_length_that_looks_like_annex_b_is_not_repacketized() {
        let mut nalu = vec![0x55; 0x110];
        nalu[0] = 0x41;
        let mut sample = BytesMut::new();
        push_len_prefixed_nalu(&mut sample, &nalu);
        let expected = sample.freeze();
        assert!(expected.starts_with(&[0, 0, 1]));
        assert_eq!(detect_h264_framing(&expected, 4), Some(H264Framing::Avcc));

        let mut access_unit = h264_access_unit(0, 0);
        access_unit.key = false;
        access_unit.data = expected.clone();
        assert!(ensure_h264_length_prefixed(&mut access_unit));
        assert_eq!(access_unit.data, expected);
    }

    #[test]
    fn malformed_h264_sample_is_not_assumed_to_be_avcc() {
        let mut access_unit = h264_access_unit(0, 0);
        access_unit.data = Bytes::from_static(&[0, 0, 0, 8, 0x41, 1, 2]);
        assert!(!ensure_h264_length_prefixed(&mut access_unit));
    }

    #[test]
    fn parses_h264_sps_display_dimensions_with_spec_crop_units() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let mut segmenter = Fmp4Segmenter::new(
            0,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
        );
        let mut access_unit = h264_access_unit(0, 0);
        access_unit.data = h264_sample(H264_SPS_720P, H264_PPS, H264_IDR);

        let (config, _) = segmenter.parse_h264_config(&access_unit).unwrap();
        assert_eq!((config.width, config.height), (1280, 720));
        let avcc = config.avcc.as_ref().unwrap();
        assert_eq!(
            (avcc.profile_idc, avcc.constraint_set_flag, avcc.level_idc),
            (0x42, 0xc0, 0x1f)
        );

        access_unit.data = h264_sample(H264_SPS_360P, H264_PPS, H264_IDR);
        let (config, _) = segmenter.parse_h264_config(&access_unit).unwrap();
        assert_eq!((config.width, config.height), (640, 360));
    }

    #[tokio::test]
    async fn accepts_keyframe_h264_config_update() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let mut segmenter = Fmp4Segmenter::new(
            0,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
        );
        let mut initial = h264_access_unit(0, 0);
        initial.data = h264_sample(H264_SPS_720P, H264_PPS, H264_IDR);
        let (config, signature) = segmenter.parse_h264_config(&initial).unwrap();
        segmenter.install_h264_config(config, signature);
        assert_eq!(
            (segmenter.config.width, segmenter.config.height),
            (1280, 720)
        );

        let mut changed = h264_access_unit(90_000, 90_000);
        changed.key = true;
        changed.data = h264_sample(H264_SPS_360P, H264_PPS, H264_IDR);
        segmenter.push_video(changed).await;

        assert_eq!(
            (segmenter.config.width, segmenter.config.height),
            (640, 360)
        );
        assert_eq!(segmenter.video_buf.len(), 1);
        assert!(segmenter.force_next_init);
    }

    #[tokio::test]
    async fn drops_non_key_h264_config_update() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let mut segmenter = Fmp4Segmenter::new(
            0,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
        );
        let mut initial = h264_access_unit(0, 0);
        initial.data = h264_sample(H264_SPS_720P, H264_PPS, H264_IDR);
        let (config, signature) = segmenter.parse_h264_config(&initial).unwrap();
        segmenter.install_h264_config(config, signature);

        let mut changed = h264_access_unit(90_000, 90_000);
        changed.key = false;
        changed.data = h264_sample(H264_SPS_360P, H264_PPS, H264_NON_IDR);
        segmenter.push_video(changed).await;

        assert_eq!(
            (segmenter.config.width, segmenter.config.height),
            (1280, 720)
        );
        assert!(segmenter.video_buf.is_empty());
    }

    #[tokio::test]
    async fn keeps_same_resolution_non_key_h264_config_update() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let mut segmenter = Fmp4Segmenter::new(
            0,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
        );
        let mut initial = h264_access_unit(0, 0);
        initial.data = h264_sample(H264_SPS_720P, H264_PPS, H264_IDR);
        let (config, signature) = segmenter.parse_h264_config(&initial).unwrap();
        segmenter.install_h264_config(config, signature);

        let media = &[0x41, 0x9a, 0x22];
        let mut changed = h264_access_unit(90_000, 90_000);
        changed.key = false;
        changed.data = h264_sample(H264_SPS_720P, H264_CHANGED_PPS, media);
        segmenter.push_video(changed).await;

        assert_eq!(
            (segmenter.config.width, segmenter.config.height),
            (1280, 720)
        );
        assert_eq!(segmenter.video_buf.len(), 1);
        let nalus: Vec<&[u8]> = h264::iterate_avcc(&segmenter.video_buf[0].data, 4).collect();
        assert_eq!(nalus, vec![&media[..]]);
    }

    #[test]
    fn strip_h264_parameter_sets_fast_path_avoids_copy_without_sps_or_pps() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&(H264_NON_IDR.len() as u32).to_be_bytes());
        raw.extend_from_slice(H264_NON_IDR);
        let mut access_unit = h264_access_unit(0, 0);
        access_unit.data = Bytes::from(raw);
        let original_ptr = access_unit.data.as_ptr();

        assert_eq!(strip_h264_parameter_sets(&mut access_unit), Ok(true));
        assert_eq!(access_unit.data.as_ptr(), original_ptr);
    }

    #[test]
    fn parse_h264_config_skips_redecoding_identical_sps_and_pps() {
        let (playlists, _, _) = Playlists::new(Options::default());
        let mut segmenter = Fmp4Segmenter::new(
            0,
            0,
            playlists,
            TimestampInput::Ticks90Khz,
            DEFAULT_MIN_PART_MS,
        );
        let mut access_unit = h264_access_unit(0, 0);
        access_unit.data = h264_sample(H264_SPS_720P, H264_PPS, H264_IDR);

        let (config, signature) = segmenter.parse_h264_config(&access_unit).unwrap();
        segmenter.install_h264_config(config, signature);

        assert!(segmenter.parse_h264_config(&access_unit).is_none());
    }

    #[test]
    #[ignore = "requires AV_CONTRIB_MPEG_TS_FIXTURE"]
    fn mpeg_ts_fixture_emits_only_its_declared_h264_dimensions() {
        let fixture = std::env::var("AV_CONTRIB_MPEG_TS_FIXTURE")
            .expect("set AV_CONTRIB_MPEG_TS_FIXTURE to an H.264 MPEG-TS file");
        let expected_width: u16 = std::env::var("AV_CONTRIB_EXPECTED_WIDTH")
            .expect("set AV_CONTRIB_EXPECTED_WIDTH")
            .parse()
            .expect("valid expected width");
        let expected_height: u16 = std::env::var("AV_CONTRIB_EXPECTED_HEIGHT")
            .expect("set AV_CONTRIB_EXPECTED_HEIGHT")
            .parse()
            .expect("valid expected height");
        let bytes = std::fs::read(&fixture).expect("read MPEG-TS fixture");
        let mut context = TsDemuxContext::new(None);
        let mut demux = demultiplex::Demultiplex::new(&mut context);

        for chunk in bytes.chunks(47 * 1024) {
            demux.push(&mut context, chunk);
        }
        demux.flush(&mut context);

        let mut access_units = Vec::new();
        context.drain_access_units_into(&mut access_units);
        let video_timestamps: Vec<(u64, u64)> = access_units
            .iter()
            .filter(|access_unit| is_h264(access_unit.stream_type))
            .map(|access_unit| (access_unit.pts, access_unit.dts))
            .collect();
        if let Some((index, timestamps)) = video_timestamps
            .windows(2)
            .enumerate()
            .find(|(_, timestamps)| timestamps[1].1 < timestamps[0].1)
        {
            panic!(
                "H.264 DTS moved backwards between access units {index} and {}: {:?}",
                index + 1,
                timestamps
            );
        }
        let mut video_units = 0usize;
        let mut video_units_with_vcl = 0usize;
        let mut sequence_parameter_sets = 0usize;
        for access_unit in access_units
            .iter()
            .filter(|access_unit| is_h264(access_unit.stream_type))
        {
            video_units += 1;
            assert_eq!(
                detect_h264_framing(&access_unit.data, 4),
                Some(H264Framing::Avcc),
                "MPEG-TS access unit {video_units} was not valid AVCC"
            );
            let mut has_vcl = false;
            for nalu in h264::iterate_avcc(&access_unit.data, 4) {
                has_vcl |= nalu
                    .first()
                    .is_some_and(|byte| matches!(byte & NAL_UNIT_TYPE_MASK, 1..=5));
                if nalu.first().map(|byte| byte & NAL_UNIT_TYPE_MASK)
                    == Some(NAL_UNIT_TYPE_SEQUENCE_PARAMETER_SET)
                {
                    sequence_parameter_sets += 1;
                    let (_, width, height) = decode_h264_sps(nalu).unwrap_or_else(|error| {
                        panic!("invalid SPS in access unit {video_units}: {error:?}")
                    });
                    assert_eq!(
                        (width, height),
                        (expected_width, expected_height),
                        "unexpected SPS dimensions in access unit {video_units}"
                    );
                }
            }
            video_units_with_vcl += usize::from(has_vcl);
        }

        assert!(video_units > 0, "fixture emitted no H.264 access units");
        assert_eq!(
            video_units_with_vcl, video_units,
            "fixture emitted an H.264 access unit without a coded picture"
        );
        if let Ok(expected_video_frames) = std::env::var("AV_CONTRIB_EXPECTED_VIDEO_FRAMES") {
            assert_eq!(
                video_units,
                expected_video_frames
                    .parse::<usize>()
                    .expect("valid expected video-frame count"),
                "MPEG-TS demux did not emit one access unit per H.264 frame"
            );
        }
        assert!(
            sequence_parameter_sets > 0,
            "fixture emitted no H.264 sequence parameter sets"
        );
    }

    #[tokio::test]
    #[ignore = "requires AV_CONTRIB_MPEG_TS_FIXTURE"]
    async fn mpeg_ts_fixture_packages_every_h264_frame_into_fmp4() {
        let fixture = std::env::var("AV_CONTRIB_MPEG_TS_FIXTURE")
            .expect("set AV_CONTRIB_MPEG_TS_FIXTURE to an H.264 MPEG-TS file");
        let expected_width: u16 = std::env::var("AV_CONTRIB_EXPECTED_WIDTH")
            .expect("set AV_CONTRIB_EXPECTED_WIDTH")
            .parse()
            .expect("valid expected width");
        let expected_height: u16 = std::env::var("AV_CONTRIB_EXPECTED_HEIGHT")
            .expect("set AV_CONTRIB_EXPECTED_HEIGHT")
            .parse()
            .expect("valid expected height");
        let expected_video_frames: usize = std::env::var("AV_CONTRIB_EXPECTED_VIDEO_FRAMES")
            .expect("set AV_CONTRIB_EXPECTED_VIDEO_FRAMES")
            .parse()
            .expect("valid expected video-frame count");
        let expected_audio_frames: usize = std::env::var("AV_CONTRIB_EXPECTED_AUDIO_FRAMES")
            .expect("set AV_CONTRIB_EXPECTED_AUDIO_FRAMES")
            .parse()
            .expect("valid expected audio-frame count");
        let bytes = std::fs::read(&fixture).expect("read MPEG-TS fixture");
        let (playlists, _, _) = Playlists::new(Options::default());
        let publisher = Arc::new(CapturingPublisher::default());
        let mut bridge =
            TsFmp4Bridge::new_publish_only(1, 0, playlists, DEFAULT_MIN_PART_MS, publisher.clone());

        for chunk in bytes.chunks(47 * 1024) {
            bridge.push_ts(Bytes::copy_from_slice(chunk)).await;
        }
        bridge.finish().await;

        let parts = publisher.parts.lock().unwrap();
        assert!(!parts.is_empty(), "fixture emitted no fMP4 parts");
        assert!(
            parts.iter().all(|part| {
                part.video_units == 0
                    || (part.video_width, part.video_height)
                        == (Some(expected_width), Some(expected_height))
            }),
            "fixture emitted an fMP4 part with unexpected video dimensions"
        );
        assert_eq!(
            parts.iter().map(|part| part.video_units).sum::<usize>(),
            expected_video_frames,
            "not every demuxed H.264 frame reached an fMP4 part"
        );
        assert_eq!(
            parts.iter().map(|part| part.audio_units).sum::<usize>(),
            expected_audio_frames,
            "not every demuxed AAC frame reached an fMP4 part"
        );

        if let Ok(output) = std::env::var("AV_CONTRIB_FMP4_OUTPUT") {
            // The first initialization can be video-only. Use the newest
            // initialization after the AAC configuration becomes available.
            let init = parts
                .iter()
                .filter_map(|part| part.init.as_ref())
                .last()
                .expect("fixture emitted no fMP4 initialization");
            let media_bytes = parts.iter().map(|part| part.bytes.len()).sum::<usize>();
            let mut fragmented_mp4 = Vec::with_capacity(init.len() + media_bytes);
            fragmented_mp4.extend_from_slice(init);
            for part in parts.iter() {
                fragmented_mp4.extend_from_slice(&part.bytes);
            }
            std::fs::write(output, fragmented_mp4).expect("write diagnostic fragmented MP4");
        }
    }
}

pub struct TsDemuxContext {
    changeset: FilterChangeset<TsFilterSwitch>,
    access_units: Vec<AccessUnit>,
    observer: Option<Arc<dyn Fmp4PartPublisher>>,
}

impl TsDemuxContext {
    fn new(observer: Option<Arc<dyn Fmp4PartPublisher>>) -> Self {
        Self {
            changeset: FilterChangeset::default(),
            access_units: Vec::new(),
            observer,
        }
    }

    fn drain_access_units_into(&mut self, out: &mut Vec<AccessUnit>) {
        out.append(&mut self.access_units);
    }

    fn construct_filter(&mut self, request: demultiplex::FilterRequest<'_, '_>) -> TsFilterSwitch {
        match request {
            demultiplex::FilterRequest::ByPid(psi::pat::PAT_PID) => {
                TsFilterSwitch::Pat(demultiplex::PatPacketFilter::default())
            }
            demultiplex::FilterRequest::ByPid(mpeg2ts_reader::STUFFING_PID) => {
                TsFilterSwitch::Null(demultiplex::NullPacketFilter::default())
            }
            demultiplex::FilterRequest::ByPid(_) => {
                TsFilterSwitch::Null(demultiplex::NullPacketFilter::default())
            }
            demultiplex::FilterRequest::ByStream {
                stream_type: StreamType::H264,
                stream_info,
                ..
            } => ElementaryStreamConsumer::construct(
                StreamType::H264,
                stream_info,
                self.observer.clone(),
            ),
            demultiplex::FilterRequest::ByStream {
                stream_type,
                stream_info,
                ..
            } if matches!(
                stream_type,
                StreamType::ADTS
                    | StreamType::H222_0_PES_PRIVATE_DATA
                    | StreamType::AUDIO_WITHOUT_TRANSPORT_SYNTAX
            ) =>
            {
                ElementaryStreamConsumer::construct(stream_type, stream_info, self.observer.clone())
            }
            demultiplex::FilterRequest::ByStream { stream_type, .. } => {
                debug!(stream_type = ?stream_type, "ignoring MPEG-TS stream");
                TsFilterSwitch::Null(demultiplex::NullPacketFilter::default())
            }
            demultiplex::FilterRequest::Pmt {
                pid,
                program_number,
            } => TsFilterSwitch::Pmt(demultiplex::PmtPacketFilter::new(pid, program_number)),
            demultiplex::FilterRequest::Nit { .. } => {
                TsFilterSwitch::Null(demultiplex::NullPacketFilter::default())
            }
        }
    }
}

impl demultiplex::DemuxContext for TsDemuxContext {
    type F = TsFilterSwitch;

    fn filter_changeset(&mut self) -> &mut FilterChangeset<Self::F> {
        &mut self.changeset
    }

    fn construct(&mut self, request: demultiplex::FilterRequest<'_, '_>) -> Self::F {
        self.construct_filter(request)
    }
}

packet_filter_switch! {
    TsFilterSwitch<TsDemuxContext> {
        Pes: pes::PesPacketFilter<TsDemuxContext, ElementaryStreamConsumer>,
        Pat: demultiplex::PatPacketFilter<TsDemuxContext>,
        Pmt: demultiplex::PmtPacketFilter<TsDemuxContext>,
        Null: demultiplex::NullPacketFilter<TsDemuxContext>,
    }
}

pub struct ElementaryStreamConsumer {
    stream_type: StreamType,
    stream_type_label: &'static str,
    observer: Option<Arc<dyn Fmp4PartPublisher>>,
    accumulated_payload: Vec<u8>,
    pts: u64,
    dts: u64,
}

impl ElementaryStreamConsumer {
    fn construct(
        stream_type: StreamType,
        stream_info: &psi::pmt::StreamInfo,
        observer: Option<Arc<dyn Fmp4PartPublisher>>,
    ) -> TsFilterSwitch {
        debug!(
            pid = ?stream_info.elementary_pid(),
            stream_type = ?stream_type,
            "registered MPEG-TS elementary stream"
        );
        TsFilterSwitch::Pes(pes::PesPacketFilter::new(Self {
            stream_type_label: stream_type_label(stream_type),
            stream_type,
            observer,
            accumulated_payload: Vec::new(),
            pts: 0,
            dts: 0,
        }))
    }

    fn append_payload(&mut self, data: &[u8]) {
        let new_len = self.accumulated_payload.len().saturating_add(data.len());
        if new_len > MAX_PES_PAYLOAD_BYTES {
            warn!(
                stream_type = ?self.stream_type,
                bytes = new_len,
                "dropping oversized MPEG-TS PES payload"
            );
            if let Some(observer) = &self.observer {
                observer.record_mpeg_ts_payload_drop(MpegTsPayloadDrop {
                    stream_type: self.stream_type_label,
                    bytes: new_len,
                });
            }
            self.accumulated_payload.clear();
            return;
        }
        self.accumulated_payload.extend_from_slice(data);
    }
}

impl pes::ElementaryStreamConsumer<TsDemuxContext> for ElementaryStreamConsumer {
    fn start_stream(&mut self, _ctx: &mut TsDemuxContext) {}

    fn begin_packet(&mut self, _ctx: &mut TsDemuxContext, header: pes::PesHeader) {
        match header.contents() {
            pes::PesContents::Parsed(Some(parsed)) => {
                match parsed.pts_dts() {
                    Ok(pes::PtsDts::PtsOnly(Ok(pts))) => {
                        self.pts = pts.value();
                        self.dts = pts.value();
                    }
                    Ok(pes::PtsDts::Both {
                        pts: Ok(pts),
                        dts: Ok(dts),
                    }) => {
                        self.pts = pts.value();
                        self.dts = dts.value();
                    }
                    _ => {}
                }
                self.append_payload(parsed.payload());
            }
            pes::PesContents::Parsed(None) => {}
            pes::PesContents::Payload(payload) => {
                self.append_payload(payload);
            }
        }
    }

    fn continue_packet(&mut self, _ctx: &mut TsDemuxContext, data: &[u8]) {
        self.append_payload(data);
    }

    fn end_packet(&mut self, ctx: &mut TsDemuxContext) {
        match self.stream_type {
            StreamType::H264 => {
                let mut sample = BytesMut::with_capacity(self.accumulated_payload.len());
                let mut key = false;

                for nalu in h264::iterate_annex_b(&self.accumulated_payload) {
                    if nalu.is_empty() {
                        continue;
                    }

                    match append_h264_nalu_to_avcc_sample(&mut sample, nalu) {
                        H264NaluAppend::Appended { keyframe } => key |= keyframe,
                        H264NaluAppend::RejectedSps(error) => {
                            debug!(
                                stream_type = ?self.stream_type,
                                sps_bytes = nalu.len(),
                                error = ?error,
                                "dropping invalid H.264 SPS NALU before MPEG-TS access unit emission"
                            );
                        }
                        H264NaluAppend::Ignored => {}
                    }
                }

                if !sample.is_empty() {
                    ctx.access_units.push(AccessUnit {
                        key,
                        pts: self.pts,
                        dts: self.dts,
                        data: sample.freeze(),
                        stream_type: self.stream_type.into(),
                        id: 0,
                    });
                }
            }
            StreamType::ADTS if !self.accumulated_payload.is_empty() => {
                let encoded = Bytes::from(std::mem::take(&mut self.accumulated_payload));
                let encoded_bytes = encoded.len();
                let Some(frames) = split_adts_frames(encoded) else {
                    warn!(
                        stream_type = ?self.stream_type,
                        bytes = encoded_bytes,
                        "dropping malformed or partial ADTS PES payload"
                    );
                    if let Some(observer) = &self.observer {
                        observer.record_mpeg_ts_payload_drop(MpegTsPayloadDrop {
                            stream_type: self.stream_type_label,
                            bytes: encoded_bytes,
                        });
                    }
                    return;
                };
                let mut pts = self.pts;
                let mut dts = self.dts;
                for frame in frames {
                    let info = parse_adts_frame(&frame).expect("split ADTS frame must parse");
                    ctx.access_units.push(AccessUnit {
                        key: false,
                        pts,
                        dts,
                        data: frame,
                        stream_type: self.stream_type.into(),
                        id: 0,
                    });
                    let duration_ticks = u64::from(info.samples)
                        .saturating_mul(TICKS_PER_SECOND)
                        .div_ceil(u64::from(info.sample_rate));
                    pts = pts.saturating_add(duration_ticks);
                    dts = dts.saturating_add(duration_ticks);
                }
            }
            StreamType::H222_0_PES_PRIVATE_DATA | StreamType::AUDIO_WITHOUT_TRANSPORT_SYNTAX
                if !self.accumulated_payload.is_empty() =>
            {
                ctx.access_units.push(AccessUnit {
                    key: false,
                    pts: self.pts,
                    dts: self.dts,
                    data: Bytes::from(std::mem::take(&mut self.accumulated_payload)),
                    stream_type: self.stream_type.into(),
                    id: 0,
                });
            }
            _ => {}
        }

        self.accumulated_payload.clear();
    }

    fn continuity_error(&mut self, _ctx: &mut TsDemuxContext) {
        let dropped_payload_bytes = self.accumulated_payload.len();
        self.accumulated_payload.clear();
        if let Some(observer) = &self.observer {
            observer.record_mpeg_ts_continuity_issue(MpegTsContinuityIssue {
                stream_type: self.stream_type_label,
                dropped_payload_bytes,
            });
        }
        warn!(
            stream_type = ?self.stream_type,
            dropped_payload_bytes,
            "MPEG-TS continuity error; dropping partial elementary stream payload"
        );
    }
}

fn stream_type_label(stream_type: StreamType) -> &'static str {
    match stream_type {
        StreamType::H264 => "h264",
        StreamType::ADTS => "adts",
        StreamType::H222_0_PES_PRIVATE_DATA => "private_data",
        StreamType::AUDIO_WITHOUT_TRANSPORT_SYNTAX => "audio",
        _ => "other",
    }
}
