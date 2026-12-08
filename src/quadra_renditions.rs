use crate::rendition_pipeline::{RenditionPipelineConfig, TranscodeBackendKind};

pub use crate::rendition_pipeline::{
    RenditionSpec as QuadraRenditionSpec, RenditionTarget as QuadraRenditionTarget, VideoCodec,
};

#[derive(Debug, Clone)]
pub struct QuadraRenditionConfig {
    pub source_stream_id: u64,
    pub source_width: u16,
    pub source_height: u16,
    pub frame_rate_millihertz: u32,
    pub hardware_id: Option<i32>,
    pub queue_capacity: usize,
    pub renditions: Vec<QuadraRenditionSpec>,
}

impl QuadraRenditionConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.to_pipeline_config(false, false, false, Vec::new())
            .validate()
    }

    pub fn frame_rate(&self) -> f64 {
        f64::from(self.frame_rate_millihertz) / 1_000.0
    }

    pub fn to_pipeline_config(
        &self,
        auto_probe_source: bool,
        multicore_joint_mode: bool,
        derived_only: bool,
        ingest_protocols: Vec<&'static str>,
    ) -> RenditionPipelineConfig {
        RenditionPipelineConfig {
            source_stream_id: self.source_stream_id,
            backend: TranscodeBackendKind::NetintQuadra,
            source_width: self.source_width,
            source_height: self.source_height,
            auto_probe_source,
            frame_rate_millihertz: self.frame_rate_millihertz,
            bit_depth: 8,
            hardware_id: self.hardware_id,
            multicore_joint_mode,
            queue_capacity: self.queue_capacity,
            derived_only,
            ingest_protocols,
            renditions: self.renditions.clone(),
        }
    }
}

#[cfg(all(feature = "quadra-renditions", target_os = "linux"))]
mod linux {
    use super::{QuadraRenditionConfig, QuadraRenditionTarget};
    use crate::fmp4_bridge::{AccessUnitSink, Fmp4PartPublisher};
    use crate::rendition_pipeline::{
        start_rendition_pipeline, take_matching_timing, EncodedRenditionFrame, RenditionSpec,
        SourceVideoFormat, TranscodeBackendKind, VideoCodec, VideoFrameTiming,
        VideoTranscoderBackend, VideoTranscoderSession,
    };
    use access_unit::AccessUnit;
    use av_traits::EncodedFrameType;
    use bytes::Bytes;
    use playlists::Playlists;
    use std::collections::VecDeque;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::{Duration, Instant};
    use xcoder_quadra::{
        init, XcoderDecoder, XcoderDecoderCodec, XcoderDecoderConfig, XcoderDecoderInputFrame,
        XcoderEncoder, XcoderEncoderCodec, XcoderEncoderConfig, XcoderHardwareFrame,
        XcoderPixelFormat, XcoderScaler, XcoderScalerConfig,
    };
    use tracing::warn;

    /// Minimum spacing between on-demand IDR keyframes (e.g. triggered by `RLD1`
    /// viewer join demand) so join bursts cannot starve rate control.
    const MIN_IDR_REQUEST_INTERVAL: Duration = Duration::from_millis(250);

    static QUADRA_INIT: OnceLock<Result<(), String>> = OnceLock::new();

    /// Bounded, non-blocking input queue for [`XcoderDecoder`].
    ///
    /// `XcoderDecoder::try_read_decoded_frame` pulls one item from its input
    /// iterator whenever its internal packet slot is empty, and triggers a
    /// permanent `ni_device_session_flush` as soon as the iterator yields
    /// `None`. Using an explicit shared `VecDeque` lets the session inspect
    /// whether input frames remain queued without ever blocking on an empty
    /// channel or triggering a premature EOS flush.
    #[derive(Default)]
    struct DecoderInputQueue {
        frames: VecDeque<XcoderDecoderInputFrame>,
        closed: bool,
    }

    #[derive(Clone, Default)]
    struct SharedDecoderInput {
        inner: Arc<Mutex<DecoderInputQueue>>,
    }

    impl SharedDecoderInput {
        fn push(&self, frame: XcoderDecoderInputFrame) -> Result<(), String> {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| "Quadra decoder input mutex poisoned".to_owned())?;
            if guard.closed {
                return Err("Quadra decoder input already closed".to_owned());
            }
            guard.frames.push_back(frame);
            Ok(())
        }

        fn pending_len(&self) -> usize {
            self.inner
                .lock()
                .map(|guard| guard.frames.len())
                .unwrap_or(0)
        }

        fn close(&self) {
            if let Ok(mut guard) = self.inner.lock() {
                guard.closed = true;
            }
        }
    }

    impl Iterator for SharedDecoderInput {
        type Item = Result<XcoderDecoderInputFrame, Infallible>;

        fn next(&mut self) -> Option<Self::Item> {
            let mut guard = self.inner.lock().ok()?;
            if let Some(frame) = guard.frames.pop_front() {
                return Some(Ok(frame));
            }
            // Only return None when explicitly closed for EOS flush.
            None
        }
    }

    /// NETINT Quadra VPU backend implementing the generic [`VideoTranscoderBackend`].
    pub struct NetintQuadraBackend {
        hardware_id: Option<i32>,
        multicore_joint_mode: bool,
    }

    impl NetintQuadraBackend {
        pub fn new(hardware_id: Option<i32>, multicore_joint_mode: bool) -> Self {
            Self {
                hardware_id,
                multicore_joint_mode,
            }
        }
    }

    impl VideoTranscoderBackend for NetintQuadraBackend {
        fn kind(&self) -> TranscodeBackendKind {
            TranscodeBackendKind::NetintQuadra
        }

        fn initialize(&self) -> Result<(), String> {
            QUADRA_INIT
                .get_or_init(|| {
                    init(true, 30).map_err(|error| format!("failed to initialize Quadra: {error}"))
                })
                .clone()
        }

        fn requires_annex_b(&self) -> bool {
            true
        }

        fn open_session(
            &self,
            source: SourceVideoFormat,
            active_targets: &[Option<RenditionSpec>],
        ) -> Result<Box<dyn VideoTranscoderSession>, String> {
            let decoder_input = SharedDecoderInput::default();
            let decoder_codec = match source.codec {
                VideoCodec::H264 => XcoderDecoderCodec::H264,
                VideoCodec::H265 => XcoderDecoderCodec::H265,
            };
            let decoder = XcoderDecoder::new(
                XcoderDecoderConfig {
                    width: i32::from(source.width),
                    height: i32::from(source.height),
                    bit_depth: source.bit_depth,
                    fps: source.frame_rate(),
                    codec: decoder_codec,
                    hardware_id: self.hardware_id,
                    multicore_joint_mode: self.multicore_joint_mode,
                },
                decoder_input.clone(),
            )
            .map_err(|error| format!("failed to open Quadra decoder: {error}"))?;

            let pixel_format = if source.bit_depth == 10 {
                XcoderPixelFormat::Yuv420Planar10BitLittleEndian
            } else {
                XcoderPixelFormat::Yuv420Planar
            };

            let mut encodings = Vec::with_capacity(active_targets.len());
            let mut active_mask = Vec::with_capacity(active_targets.len());
            for maybe_spec in active_targets {
                let Some(spec) = maybe_spec else {
                    encodings.push(None);
                    active_mask.push(false);
                    continue;
                };
                let scaler = XcoderScaler::new(XcoderScalerConfig {
                    hardware: decoder.hardware(),
                    width: i32::from(spec.width),
                    height: i32::from(spec.height),
                    bit_depth: source.bit_depth,
                })
                .map_err(|error| {
                    format!(
                        "failed to open Quadra scaler for stream {}: {error}",
                        spec.stream_id
                    )
                })?;
                let encoder_codec = match spec.codec {
                    VideoCodec::H264 => XcoderEncoderCodec::H264 {
                        profile: None,
                        level_idc: None,
                    },
                    VideoCodec::H265 => XcoderEncoderCodec::H265 {
                        profile: None,
                        level_idc: None,
                    },
                };
                let encoder = XcoderEncoder::new(XcoderEncoderConfig {
                    width: spec.width,
                    height: spec.height,
                    fps: source.frame_rate(),
                    bitrate: Some(spec.average_bandwidth_bps),
                    codec: encoder_codec,
                    pixel_format,
                    bit_depth: source.bit_depth,
                    hardware: Some(decoder.hardware()),
                    multicore_joint_mode: self.multicore_joint_mode,
                })
                .map_err(|error| {
                    format!(
                        "failed to open Quadra encoder for stream {}: {error}",
                        spec.stream_id
                    )
                })?;
                encodings.push(Some(QuadraEncoding {
                    spec: *spec,
                    scaler,
                    encoder,
                }));
                active_mask.push(true);
            }

            let frame_duration_90k = if source.frame_rate_millihertz > 0 {
                (90_000_000u64 / u64::from(source.frame_rate_millihertz)).max(1)
            } else {
                3000
            };

            Ok(Box::new(NetintQuadraSession {
                decoder_input,
                decoder,
                encodings,
                active_mask,
                pending_video: VecDeque::new(),
                last_timing: None,
                frame_duration_90k,
                idr_requested: AtomicBool::new(false),
                last_forced_idr: None,
            }))
        }
    }

    struct QuadraEncoding {
        spec: RenditionSpec,
        scaler: XcoderScaler,
        encoder: XcoderEncoder<VideoFrameTiming>,
    }

    struct NetintQuadraSession {
        decoder_input: SharedDecoderInput,
        decoder: XcoderDecoder<SharedDecoderInput, Infallible>,
        encodings: Vec<Option<QuadraEncoding>>,
        active_mask: Vec<bool>,
        pending_video: VecDeque<VideoFrameTiming>,
        last_timing: Option<VideoFrameTiming>,
        frame_duration_90k: u64,
        idr_requested: AtomicBool,
        last_forced_idr: Option<Instant>,
    }

    impl NetintQuadraSession {
        fn take_forced_idr(&mut self) -> bool {
            if !self.idr_requested.swap(false, Ordering::AcqRel) {
                return false;
            }
            let now = Instant::now();
            if self
                .last_forced_idr
                .is_some_and(|prev| now.saturating_duration_since(prev) < MIN_IDR_REQUEST_INTERVAL)
            {
                return false;
            }
            self.last_forced_idr = Some(now);
            true
        }
        fn resolve_decoded_timing(&mut self, decoded_pts_raw: i64) -> VideoFrameTiming {
            let matched = match u64::try_from(decoded_pts_raw) {
                Ok(decoded_pts) => take_matching_timing(&mut self.pending_video, decoded_pts),
                Err(_) => self.pending_video.pop_front(),
            };
            let timing = match matched {
                Some(timing) => timing,
                None => {
                    let fallback_pts = u64::try_from(decoded_pts_raw).ok().unwrap_or_else(|| {
                        self.last_timing
                            .map(|prev| prev.pts.saturating_add(self.frame_duration_90k))
                            .unwrap_or(0)
                    });
                    warn!(
                        decoded_pts = decoded_pts_raw,
                        fallback_pts,
                        "Quadra decoder emitted an untracked frame; synthesizing timing from decoder PTS"
                    );
                    VideoFrameTiming {
                        key: false,
                        pts: fallback_pts,
                        dts: fallback_pts,
                        id: self
                            .last_timing
                            .map(|prev| prev.id.saturating_add(1))
                            .unwrap_or(0),
                    }
                }
            };
            self.last_timing = Some(timing);
            timing
        }

        fn encode_decoded_frame(
            &mut self,
            hardware_frame: XcoderHardwareFrame,
            out: &mut Vec<EncodedRenditionFrame>,
        ) -> Result<(), String> {
            let timing = self.resolve_decoded_timing(hardware_frame.pts);
            let force_idr = self.take_forced_idr();
            for (rendition_index, maybe_encoding) in self.encodings.iter_mut().enumerate() {
                let Some(encoding) = maybe_encoding else {
                    continue;
                };
                let scaled = encoding
                    .scaler
                    .scale(&hardware_frame)
                    .map_err(|error| format!("Quadra scale failed: {error}"))?;
                let frame_type = if timing.key || force_idr {
                    EncodedFrameType::Key
                } else {
                    EncodedFrameType::Auto
                };
                if let Some(output) = encoding
                    .encoder
                    .encode_hardware_frame_with_type(timing, scaled, frame_type)
                    .map_err(|error| format!("Quadra encode failed: {error}"))?
                {
                    if let Some(encoded) = output.encoded_frame {
                        let output_timing = output.raw_frame;
                        out.push(EncodedRenditionFrame {
                            rendition_index,
                            access_unit: AccessUnit {
                                key: encoded.is_keyframe,
                                pts: output_timing.pts,
                                dts: output_timing.dts,
                                data: Bytes::from(encoded.data),
                                stream_type: encoding.spec.codec.psi_stream_type(),
                                id: output_timing.id,
                            },
                        });
                    }
                }
            }
            Ok(())
        }
    }

    impl VideoTranscoderSession for NetintQuadraSession {
        fn active_rendition_mask(&self) -> &[bool] {
            &self.active_mask
        }

        fn request_idr(&mut self) {
            self.idr_requested.store(true, Ordering::Release);
        }

        fn push_video_frame(
            &mut self,
            data: Vec<u8>,
            timing: VideoFrameTiming,
        ) -> Result<(u64, Vec<EncodedRenditionFrame>), String> {
            self.decoder_input.push(XcoderDecoderInputFrame {
                data,
                dts: timing.dts,
                pts: timing.pts,
            })?;
            const MAX_PENDING_VIDEO: usize = 64;
            while self.pending_video.len() >= MAX_PENDING_VIDEO {
                self.pending_video.pop_front();
            }
            self.pending_video.push_back(timing);

            let mut decoded_count = 0u64;
            let mut out = Vec::new();
            // Step the decoder while our newly queued frame has not yet been
            // popped (for example if the VPU write ring was momentarily full).
            // Never call `try_read_decoded_frame` once `pending_len() == 0` so
            // `SharedDecoderInput::next()` never returns `None` prematurely.
            //
            // Note (companion `wavey-ai/av-rs` change for `[P0-05]`):
            // To eliminate the remaining +2-frame VPU polling lag on Linux
            // Quadra hosts, apply the companion 2-line low-delay changes in
            // `wavey-ai/av-rs`:
            //   1. `xcoder-quadra/src/decoder.rs:L251`: set `decoder_low_delay = 1`
            //      and poll `ni_device_session_read_hwdesc` post-write (150 us
            //      backoff up to 6 ms) before returning from `try_read_decoded_frame`.
            //   2. `xcoder-quadra/src/encoder.rs:L327,L537-L547`: set `low_delay_mode = 1`
            //      and call `try_reading_encoded_frames()` after `try_write_frame_data_io`.
            const MAX_BACKPRESSURE_STEPS: usize = 32;
            for _ in 0..MAX_BACKPRESSURE_STEPS {
                if self.decoder_input.pending_len() == 0 {
                    break;
                }
                if let Some(decoded) = self
                    .decoder
                    .try_read_decoded_frame()
                    .map_err(|error| format!("Quadra decode failed: {error}"))?
                {
                    decoded_count = decoded_count.saturating_add(1);
                    let hardware_frame: XcoderHardwareFrame = decoded.into();
                    self.encode_decoded_frame(hardware_frame, &mut out)?;
                }
            }
            Ok((decoded_count, out))
        }

        fn flush(&mut self) -> Result<Vec<EncodedRenditionFrame>, String> {
            // Closing the queue lets SharedDecoderInput yield None once drained,
            // triggering XcoderDecoder's ni_device_session_flush cleanly.
            self.decoder_input.close();
            let mut out = Vec::new();
            while let Some(decoded) = self
                .decoder
                .read_decoded_frame()
                .map_err(|error| format!("Quadra decoder flush failed: {error}"))?
            {
                let hardware_frame: XcoderHardwareFrame = decoded.into();
                self.encode_decoded_frame(hardware_frame, &mut out)?;
            }
            for (rendition_index, maybe_encoding) in self.encodings.iter_mut().enumerate() {
                let Some(encoding) = maybe_encoding else {
                    continue;
                };
                while let Some(output) = encoding
                    .encoder
                    .flush()
                    .map_err(|error| format!("Quadra encoder flush failed: {error}"))?
                {
                    if let Some(encoded) = output.encoded_frame {
                        let output_timing = output.raw_frame;
                        out.push(EncodedRenditionFrame {
                            rendition_index,
                            access_unit: AccessUnit {
                                key: encoded.is_keyframe,
                                pts: output_timing.pts,
                                dts: output_timing.dts,
                                data: Bytes::from(encoded.data),
                                stream_type: encoding.spec.codec.psi_stream_type(),
                                id: output_timing.id,
                            },
                        });
                    }
                }
            }
            self.pending_video.clear();
            Ok(out)
        }
    }

    pub async fn start_quadra_rendition_pipeline(
        config: QuadraRenditionConfig,
        targets: Vec<QuadraRenditionTarget>,
        playlists: Arc<Playlists>,
        publisher: Arc<dyn Fmp4PartPublisher>,
        min_part_ms: u32,
    ) -> Result<Arc<dyn AccessUnitSink>, String> {
        let backend = Arc::new(NetintQuadraBackend::new(config.hardware_id, false));
        let pipeline_config = config.to_pipeline_config(true, false, false, vec!["rist"]);
        let started = start_rendition_pipeline(
            pipeline_config,
            targets,
            backend,
            playlists,
            publisher,
            min_part_ms,
        )
        .await?;
        Ok(started.sink)
    }
}

#[cfg(all(feature = "quadra-renditions", target_os = "linux"))]
pub use linux::{start_quadra_rendition_pipeline, NetintQuadraBackend};

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> QuadraRenditionConfig {
        QuadraRenditionConfig {
            source_stream_id: 1,
            source_width: 3_840,
            source_height: 2_160,
            frame_rate_millihertz: 59_940,
            hardware_id: None,
            queue_capacity: 128,
            renditions: vec![
                "101:1920x1080:7000000:8000000".parse().unwrap(),
                "102:1280x720:3500000:4000000".parse().unwrap(),
            ],
        }
    }

    #[test]
    fn parses_and_validates_a_ladder() {
        let config = config();
        config.validate().unwrap();
        assert_eq!(config.frame_rate(), 59.94);
        assert_eq!(
            config.renditions[0].hls_rendition_argument(1, 59_940),
            "1:101:8000000:7000000:1920x1080:59940"
        );
    }

    #[test]
    fn rejects_invalid_or_ambiguous_ladders() {
        assert!("101:1920x1080:8000000:7000000"
            .parse::<QuadraRenditionSpec>()
            .is_err());
        assert!("101:1920:7000000:8000000"
            .parse::<QuadraRenditionSpec>()
            .is_err());

        let mut invalid = config();
        invalid.renditions[1].stream_id = 101;
        assert!(invalid.validate().unwrap_err().contains("duplicate"));

        let mut upscale = config();
        upscale.renditions[0].width = 4_096;
        assert!(upscale.validate().unwrap_err().contains("upscale"));
    }
}
