//! Codec-neutral SoundKit v2 framing at the contributor boundary.
//!
//! Mesh and FEC stages carry these packets as opaque bytes. Codec-specific
//! interpretation belongs only in a terminal decoder or packager.

use crate::edge_auth_ingest::Aep1UdpPublishGrant;
use bytes::Bytes;
use frame_header::{EncodingFlag, Endianness, FrameHeaderV2};
use music_audio_session::{
    DecodedMultichannelAudioEpoch, DecodedMultichannelAudioGroup, MultichannelAudioReceiver,
    MultichannelAudioSender, MultichannelAudioSessionConfig,
};
use raptorq_datagram_fec::{
    AudioPayloadKind, AudioSampleFormat, MultichannelAudioEpoch, MultichannelAudioFecConfig,
    MultichannelAudioGroup,
};
use raptorq_fec_transport::MultichannelAudioTransportAdapter;
use std::collections::HashMap;
use std::io::Cursor;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

const MAX_NORMALIZER_RECEIVERS: usize = 256;
const NORMALIZER_RECEIVER_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const NORMALIZER_IDLE_SWEEP_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SoundKitV2PacketMetadata {
    pub encoding: EncodingFlag,
    pub frame_count: u32,
    pub sample_rate: u32,
    pub channels: u8,
    pub bits_per_sample: u8,
    pub endianness: Endianness,
    pub id: Option<u64>,
    pub pts: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct SoundKitV2PacketRef<'a> {
    pub header: FrameHeaderV2,
    pub encoded_header: &'a [u8],
    pub payload: &'a [u8],
}

#[derive(Debug, Clone)]
pub struct SoundKitV2StreamRef<'a> {
    pub packets: Vec<SoundKitV2PacketRef<'a>>,
    pub total_frame_count: u64,
}

impl<'a> SoundKitV2StreamRef<'a> {
    pub fn parse(bytes: &'a [u8], require_crc32: bool) -> Result<Self, String> {
        Self::parse_inner(bytes, true, require_crc32)
    }

    /// Parse packet framing without re-computing packet CRC32 values.
    ///
    /// Use only when the caller has already verified CRC32 at an earlier
    /// boundary or is inspecting an unverified fallback stream.
    pub fn parse_without_crc(bytes: &'a [u8]) -> Result<Self, String> {
        Self::parse_inner(bytes, false, false)
    }

    fn parse_inner(bytes: &'a [u8], verify_crc32: bool, require_crc32: bool) -> Result<Self, String> {
        if bytes.is_empty() {
            return Err("SoundKit v2 stream is empty".to_string());
        }

        let mut packets = Vec::new();
        let mut total_frame_count = 0_u64;
        let mut offset = 0_usize;
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            let header_size = FrameHeaderV2::header_size(remaining)
                .map_err(|error| format!("invalid SoundKit v2 header at byte {offset}: {error}"))?;
            let encoded_header = remaining.get(..header_size).ok_or_else(|| {
                format!(
                    "truncated SoundKit v2 header at byte {offset}: need {header_size}, have {}",
                    remaining.len()
                )
            })?;
            let mut reader = Cursor::new(encoded_header);
            let header = FrameHeaderV2::decode(&mut reader)
                .map_err(|error| format!("invalid SoundKit v2 header at byte {offset}: {error}"))?;
            if header.frame_count() == 0 {
                return Err(format!(
                    "SoundKit v2 packet at byte {offset} declares zero frames"
                ));
            }
            let payload_size = usize::try_from(header.payload_size())
                .map_err(|_| "SoundKit v2 payload size exceeds this platform".to_string())?;
            let packet_size = header_size
                .checked_add(payload_size)
                .ok_or_else(|| "SoundKit v2 packet size overflow".to_string())?;
            let packet = remaining.get(..packet_size).ok_or_else(|| {
                format!(
                    "truncated SoundKit v2 payload at byte {offset}: need {payload_size}, have {}",
                    remaining.len().saturating_sub(header_size)
                )
            })?;
            let payload = &packet[header_size..];
            if verify_crc32 {
                match header.packet_crc32_value() {
                    Some(_) => {
                        if !header.verify_packet_crc32(encoded_header, payload)? {
                            return Err(format!(
                                "SoundKit v2 packet CRC mismatch at byte {offset}"
                            ));
                        }
                    }
                    None if require_crc32 => {
                        return Err(format!(
                            "SoundKit v2 packet at byte {offset} does not carry a CRC"
                        ));
                    }
                    None => {}
                }
            }

            total_frame_count = total_frame_count
                .checked_add(u64::from(header.frame_count()))
                .ok_or_else(|| "SoundKit v2 stream frame count overflow".to_string())?;
            packets.push(SoundKitV2PacketRef {
                header,
                encoded_header,
                payload,
            });
            offset += packet_size;
        }

        Ok(Self {
            packets,
            total_frame_count,
        })
    }
}

pub fn frame_soundkit_v2_packet(
    metadata: SoundKitV2PacketMetadata,
    payload: &[u8],
) -> Result<Bytes, String> {
    let payload_size = u32::try_from(payload.len())
        .map_err(|_| "SoundKit v2 payload exceeds the 32-bit wire limit".to_string())?;
    let header = FrameHeaderV2::new(
        metadata.encoding,
        payload_size,
        metadata.frame_count,
        metadata.sample_rate,
        metadata.channels,
        metadata.bits_per_sample,
        metadata.endianness,
        metadata.id,
        metadata.pts,
        None,
    )?
    .with_packet_crc32(payload)?;
    let mut packet = Vec::with_capacity(header.size().saturating_add(payload.len()));
    header
        .encode(&mut packet)
        .map_err(|error| format!("failed to encode SoundKit v2 header: {error}"))?;
    packet.extend_from_slice(payload);
    Ok(Bytes::from(packet))
}

struct NormalizerReceiverState {
    receiver: MultichannelAudioReceiver,
    last_seen: Instant,
    publish_session: Option<needletail_edge_auth::AuthorizedSession>,
}

pub struct SoundKitV2EpochNormalizer {
    transport: MultichannelAudioTransportAdapter,
    receivers: HashMap<SocketAddr, NormalizerReceiverState>,
    last_sweep: Instant,
    sender: MultichannelAudioSender,
}

impl SoundKitV2EpochNormalizer {
    pub fn udp(max_datagram_size: usize) -> Self {
        let transport = MultichannelAudioTransportAdapter::udp(max_datagram_size);
        let fec = transport.prepare_fec_config(MultichannelAudioFecConfig::default());
        Self {
            transport,
            receivers: HashMap::new(),
            last_sweep: Instant::now(),
            sender: MultichannelAudioSender::new(MultichannelAudioSessionConfig {
                fec,
                ..MultichannelAudioSessionConfig::default()
            }),
        }
    }

    pub fn retire_idle_receivers(&mut self, now: Instant) -> usize {
        let before = self.receivers.len();
        self.receivers.retain(|_, state| {
            now.saturating_duration_since(state.last_seen) < NORMALIZER_RECEIVER_IDLE_TIMEOUT
        });
        self.last_sweep = now;
        before.saturating_sub(self.receivers.len())
    }

    pub fn push_datagram(
        &mut self,
        peer: SocketAddr,
        datagram: &[u8],
    ) -> Result<Option<Vec<Bytes>>, String> {
        self.push_datagram_with_grant(peer, datagram, None)
    }

    pub fn push_datagram_with_grant(
        &mut self,
        peer: SocketAddr,
        datagram: &[u8],
        grant: Option<&Aep1UdpPublishGrant>,
    ) -> Result<Option<Vec<Bytes>>, String> {
        let payload = self
            .transport
            .payload(datagram)
            .map_err(|error| format!("invalid AEP1 transport datagram: {error}"))?;
        let now = Instant::now();
        if now.saturating_duration_since(self.last_sweep) >= NORMALIZER_IDLE_SWEEP_INTERVAL {
            self.retire_idle_receivers(now);
        }
        if !self.receivers.contains_key(&peer) && self.receivers.len() >= MAX_NORMALIZER_RECEIVERS {
            self.retire_idle_receivers(now);
            if self.receivers.len() >= MAX_NORMALIZER_RECEIVERS {
                if let Some(oldest_peer) = self
                    .receivers
                    .iter()
                    .min_by_key(|(_, state)| state.last_seen)
                    .map(|(addr, _)| *addr)
                {
                    self.receivers.remove(&oldest_peer);
                }
            }
        }
        let publish_session = grant.map(Aep1UdpPublishGrant::session);
        let state = self
            .receivers
            .entry(peer)
            .or_insert_with(|| NormalizerReceiverState {
                receiver: MultichannelAudioReceiver::new(MultichannelAudioSessionConfig::default()),
                last_seen: now,
                publish_session,
            });
        if state.publish_session != publish_session {
            state.receiver =
                MultichannelAudioReceiver::new(MultichannelAudioSessionConfig::default());
            state.publish_session = publish_session;
        }
        state.last_seen = now;
        let outcome = state
            .receiver
            .push_datagram(payload)
            .map_err(|error| format!("cannot recover contributor AEP1 epoch: {error}"))?;
        let Some(epoch) = outcome.completed_epoch else {
            return Ok(None);
        };
        if let Some(grant) = grant {
            for group in &epoch.groups {
                grant.check_group(group)?;
            }
        }
        self.normalize_epoch(epoch).map(Some)
    }

    /// Re-frame an epoch that another FEC receiver already recovered (the
    /// LL-HLS worker's, with `--aep1-shared-recovery`): the same output as
    /// [`Self::push_datagram`] gives for its last datagram.
    pub fn push_recovered_epoch(
        &mut self,
        epoch: DecodedMultichannelAudioEpoch,
    ) -> Result<Vec<Bytes>, String> {
        self.normalize_epoch(epoch)
    }

    fn normalize_epoch(
        &mut self,
        epoch: DecodedMultichannelAudioEpoch,
    ) -> Result<Vec<Bytes>, String> {
        let payloads = epoch
            .groups
            .iter()
            .map(canonicalize_group_payload)
            .collect::<Result<Vec<_>, _>>()?;
        let groups = epoch
            .groups
            .iter()
            .zip(payloads.iter())
            .map(|(group, payload)| MultichannelAudioGroup {
                group_id: group.group_id,
                channel_start: group.channel_start,
                channel_count: group.channel_count,
                payload_kind: AudioPayloadKind::SoundKitV2,
                sample_format: AudioSampleFormat::Unspecified,
                flags: group.flags,
                payload,
            })
            .collect::<Vec<_>>();
        let encoded = self
            .sender
            .encode_epoch(MultichannelAudioEpoch {
                session_id: epoch.session_id,
                config_generation: epoch.config_generation,
                epoch_id: epoch.epoch_id,
                pts_samples: epoch.pts_samples,
                sample_rate: epoch.sample_rate,
                frame_count: epoch.frame_count,
                groups: &groups,
            })
            .map_err(|error| format!("cannot encode canonical SoundKit v2 epoch: {error}"))?;
        let wrapped = self
            .transport
            .wrap_epoch(encoded)
            .map_err(|error| format!("cannot frame canonical SoundKit v2 epoch: {error}"))?;
        Ok(wrapped
            .datagrams
            .into_iter()
            .map(|datagram| datagram.payload)
            .collect())
    }
}

pub(crate) fn soundkit_group_payload_kind(
    group: &DecodedMultichannelAudioGroup,
) -> Result<AudioPayloadKind, String> {
    if group.payload_kind != AudioPayloadKind::SoundKitV2 {
        return Ok(group.payload_kind);
    }
    let (encoding, _) = validate_soundkit_group(group, true)?;
    terminal_payload_kind(encoding)
}

fn terminal_payload_kind(encoding: EncodingFlag) -> Result<AudioPayloadKind, String> {
    match encoding {
        EncodingFlag::Opus => Ok(AudioPayloadKind::Opus),
        EncodingFlag::FLAC => Ok(AudioPayloadKind::Flac),
        EncodingFlag::PCMSigned | EncodingFlag::PCMFloat => Ok(AudioPayloadKind::Pcm),
        _ => Err("unsupported SoundKit v2 terminal encoding".to_string()),
    }
}

fn canonicalize_group_payload(group: &DecodedMultichannelAudioGroup) -> Result<Bytes, String> {
    if group.payload_kind != AudioPayloadKind::SoundKitV2 {
        return Err("DAW mesh audio requires canonical SoundKit v2 framing".to_string());
    }
    validate_soundkit_group(group, true)?;
    Ok(group.payload.clone())
}

fn validate_soundkit_group<'a>(
    group: &'a DecodedMultichannelAudioGroup,
    require_crc32: bool,
) -> Result<(EncodingFlag, SoundKitV2StreamRef<'a>), String> {
    let stream = SoundKitV2StreamRef::parse(&group.payload, require_crc32)?;
    if stream.total_frame_count != u64::from(group.frame_count) {
        return Err("SoundKit v2 frame counts do not add up to the AEP1 group".to_string());
    }
    let mut encoding = None;
    let mut expected_pts = group.pts_samples;
    for packet in &stream.packets {
        let header = &packet.header;
        if header.sample_rate() != group.sample_rate
            || u16::from(header.channels()) != group.channel_count
        {
            return Err("SoundKit v2 metadata does not match its AEP1 group".to_string());
        }
        if header.pts().is_some_and(|pts| pts != expected_pts) {
            return Err("SoundKit v2 packet PTS is not contiguous".to_string());
        }
        if !matches!(
            header.encoding(),
            EncodingFlag::PCMSigned
                | EncodingFlag::PCMFloat
                | EncodingFlag::Opus
                | EncodingFlag::FLAC
                | EncodingFlag::AAC
        ) {
            return Err("SoundKit v2 mesh audio uses an unsupported encoding".to_string());
        }
        if encoding.is_some_and(|value| value != *header.encoding()) {
            return Err("SoundKit v2 group mixes encodings".to_string());
        }
        encoding = Some(*header.encoding());
        expected_pts = expected_pts
            .checked_add(u64::from(header.frame_count()))
            .ok_or_else(|| "SoundKit v2 PTS overflow".to_string())?;
    }
    let encoding = encoding.ok_or_else(|| "SoundKit v2 group contains no packets".to_string())?;
    Ok((encoding, stream))
}

#[derive(Debug, Clone)]
pub struct SoundKitV2OpusPacket {
    pub data: Bytes,
    pub frame_count: u32,
    pub id: u64,
    pub encrypted: bool,
}

pub fn terminalize_soundkit_group(
    group: DecodedMultichannelAudioGroup,
) -> Result<DecodedMultichannelAudioGroup, String> {
    terminalize_soundkit_group_with_opus(group, false).map(|(group, _)| group)
}

pub fn terminalize_soundkit_group_with_opus(
    mut group: DecodedMultichannelAudioGroup,
    extract_opus_packets: bool,
) -> Result<(DecodedMultichannelAudioGroup, Option<Vec<SoundKitV2OpusPacket>>), String> {
    if group.payload_kind != AudioPayloadKind::SoundKitV2 {
        return Err("DAW HLS input requires canonical SoundKit v2 framing".to_string());
    }
    let (payload_kind, sample_format, new_payload, opus_packets) = {
        let (encoding, stream) = validate_soundkit_group(&group, true)?;
        let payload_kind = terminal_payload_kind(encoding)?;
        let sample_format = match (encoding, stream.packets[0].header.bits_per_sample()) {
            (EncodingFlag::PCMSigned, 16) => AudioSampleFormat::S16Le,
            (EncodingFlag::PCMSigned, 24) => AudioSampleFormat::S24Le,
            (EncodingFlag::PCMSigned, 32) => AudioSampleFormat::S32Le,
            (EncodingFlag::PCMFloat, 32) => AudioSampleFormat::F32Le,
            _ => AudioSampleFormat::Unspecified,
        };
        let new_payload = if encoding != EncodingFlag::Opus {
            if stream.packets.len() == 1 {
                Some(group.payload.slice_ref(stream.packets[0].payload))
            } else {
                let total_len: usize = stream.packets.iter().map(|p| p.payload.len()).sum();
                let mut payload = Vec::with_capacity(total_len);
                for packet in &stream.packets {
                    payload.extend_from_slice(packet.payload);
                }
                Some(Bytes::from(payload))
            }
        } else {
            None
        };
        let opus_packets = if encoding == EncodingFlag::Opus && extract_opus_packets {
            let mut packets = Vec::with_capacity(stream.packets.len());
            for packet in &stream.packets {
                packets.push(SoundKitV2OpusPacket {
                    data: group.payload.slice_ref(packet.payload),
                    frame_count: packet.header.frame_count(),
                    id: packet.header.id().unwrap_or(group.epoch_id),
                    encrypted: packet.header.is_encrypted(),
                });
            }
            Some(packets)
        } else {
            None
        };
        (payload_kind, sample_format, new_payload, opus_packets)
    };
    group.payload_kind = payload_kind;
    group.sample_format = sample_format;
    if let Some(payload) = new_payload {
        group.payload = payload;
    }
    Ok((group, opus_packets))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(encoding: EncodingFlag, id: u64, pts: u64) -> SoundKitV2PacketMetadata {
        SoundKitV2PacketMetadata {
            encoding,
            frame_count: 240,
            sample_rate: 48_000,
            channels: 2,
            bits_per_sample: if matches!(encoding, EncodingFlag::PCMSigned) {
                24
            } else {
                0
            },
            endianness: Endianness::LittleEndian,
            id: Some(id),
            pts: Some(pts),
        }
    }

    #[test]
    fn pcm_flac_and_opus_use_the_same_packet_contract() {
        for (index, encoding) in [
            EncodingFlag::PCMSigned,
            EncodingFlag::FLAC,
            EncodingFlag::Opus,
        ]
        .into_iter()
        .enumerate()
        {
            let payload = vec![index as u8 + 1; 37 + index];
            let packet = frame_soundkit_v2_packet(
                metadata(encoding, index as u64, index as u64 * 240),
                &payload,
            )
            .unwrap();
            let stream = SoundKitV2StreamRef::parse(&packet, true).unwrap();

            assert_eq!(stream.packets.len(), 1);
            assert_eq!(stream.total_frame_count, 240);
            assert_eq!(*stream.packets[0].header.encoding(), encoding);
            assert_eq!(stream.packets[0].payload, payload);
        }
    }

    #[test]
    fn concatenated_opus_packets_keep_individual_boundaries() {
        let first =
            frame_soundkit_v2_packet(metadata(EncodingFlag::Opus, 1, 0), &[0x88, 0x11, 0x22])
                .unwrap();
        let second = frame_soundkit_v2_packet(
            metadata(EncodingFlag::Opus, 2, 240),
            &[0x88, 0x33, 0x44, 0x55],
        )
        .unwrap();
        let mut bytes = Vec::from(first.as_ref());
        bytes.extend_from_slice(&second);

        let stream = SoundKitV2StreamRef::parse(&bytes, true).unwrap();
        assert_eq!(stream.packets.len(), 2);
        assert_eq!(stream.total_frame_count, 480);
        assert_eq!(stream.packets[0].payload, &[0x88, 0x11, 0x22]);
        assert_eq!(stream.packets[1].payload, &[0x88, 0x33, 0x44, 0x55]);
    }

    #[test]
    fn terminalize_accepts_one_ms_opus_custom_packets() {
        let mut encoder = crate::opus_custom::new_lane_opus_encoder(
            48_000,
            2,
            crate::opus_custom::LANE_DEFAULT_OPUS_FRAME_SAMPLES,
            crate::opus_custom::LANE_DEFAULT_OPUS_BITRATE,
        )
        .unwrap();
        let mut payload = vec![0u8; 1_500];
        let len = encoder.encode_i16(&[0x100; 96], &mut payload).unwrap();
        // CBR at 320 kb/s: 40 bytes, the signalling byte and 39 of CELT data.
        assert_eq!(len, 40);
        let packet = frame_soundkit_v2_packet(
            SoundKitV2PacketMetadata {
                frame_count: 48,
                ..metadata(EncodingFlag::Opus, 7, 4_800)
            },
            &payload[..len],
        )
        .unwrap();
        let group = DecodedMultichannelAudioGroup {
            session_id: 1,
            config_generation: 1,
            epoch_id: 100,
            pts_samples: 4_800,
            sample_rate: 48_000,
            frame_count: 48,
            group_count: 1,
            group_id: 0,
            group_index: 0,
            channel_start: 0,
            channel_count: 2,
            payload_kind: AudioPayloadKind::SoundKitV2,
            sample_format: AudioSampleFormat::Unspecified,
            flags: 0,
            payload: packet.clone(),
            raptorq_recovered_fragments: 0,
        };
        let terminal = terminalize_soundkit_group(group).unwrap();
        assert_eq!(terminal.payload_kind, AudioPayloadKind::Opus);
        assert_eq!(terminal.frame_count, 48);
        // Opus keeps its SoundKit framing for the opaque rendition.
        assert_eq!(terminal.payload, packet);
        assert!(crate::opus_custom::is_custom_opus_frame(48_000, 48));
    }

    #[test]
    fn rejects_truncated_or_corrupt_packets() {
        let packet =
            frame_soundkit_v2_packet(metadata(EncodingFlag::FLAC, 1, 0), b"lossless-frame")
                .unwrap();
        assert!(SoundKitV2StreamRef::parse(&packet[..packet.len() - 1], true).is_err());

        let mut corrupt = packet.to_vec();
        *corrupt.last_mut().unwrap() ^= 0xff;
        assert!(SoundKitV2StreamRef::parse(&corrupt, true)
            .unwrap_err()
            .contains("CRC mismatch"));
    }

    #[test]
    fn raw_pcm_epoch_is_rejected_at_the_mesh_boundary() {
        let transport = MultichannelAudioTransportAdapter::udp(1_200);
        let fec = transport.prepare_fec_config(MultichannelAudioFecConfig::default());
        let mut source = MultichannelAudioSender::new(MultichannelAudioSessionConfig {
            fec,
            ..MultichannelAudioSessionConfig::default()
        });
        let pcm = vec![0x5a; 240 * 2 * 2];
        let groups = [MultichannelAudioGroup {
            group_id: 7,
            channel_start: 0,
            channel_count: 2,
            payload_kind: AudioPayloadKind::Pcm,
            sample_format: AudioSampleFormat::S16Le,
            flags: 0,
            payload: &pcm,
        }];
        let input = transport
            .wrap_epoch(
                source
                    .encode_epoch(MultichannelAudioEpoch {
                        session_id: 91,
                        config_generation: 3,
                        epoch_id: 12,
                        pts_samples: 2_880,
                        sample_rate: 48_000,
                        frame_count: 240,
                        groups: &groups,
                    })
                    .unwrap(),
            )
            .unwrap();
        let peer: SocketAddr = "127.0.0.1:41000".parse().unwrap();
        let mut normalizer = SoundKitV2EpochNormalizer::udp(1_200);
        let mut rejection = None;
        for datagram in input.datagrams {
            if let Err(error) = normalizer.push_datagram(peer, &datagram.payload) {
                rejection = Some(error);
                break;
            }
        }
        assert_eq!(
            rejection.as_deref(),
            Some("DAW mesh audio requires canonical SoundKit v2 framing")
        );
    }

    #[test]
    fn normalizer_retires_idle_receivers_and_caps_active_peers() {
        let mut normalizer = SoundKitV2EpochNormalizer::udp(1_200);
        let now = Instant::now();
        let stale = now
            .checked_sub(NORMALIZER_RECEIVER_IDLE_TIMEOUT + Duration::from_secs(1))
            .expect("instant supports idle timeout subtraction");
        let stale_peer: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let fresh_peer: SocketAddr = "127.0.0.1:41002".parse().unwrap();
        normalizer.receivers.insert(
            stale_peer,
            NormalizerReceiverState {
                receiver: MultichannelAudioReceiver::new(MultichannelAudioSessionConfig::default()),
                last_seen: stale,
                publish_session: None,
            },
        );
        normalizer.receivers.insert(
            fresh_peer,
            NormalizerReceiverState {
                receiver: MultichannelAudioReceiver::new(MultichannelAudioSessionConfig::default()),
                last_seen: now,
                publish_session: None,
            },
        );

        assert_eq!(normalizer.retire_idle_receivers(now), 1);
        assert!(!normalizer.receivers.contains_key(&stale_peer));
        assert!(normalizer.receivers.contains_key(&fresh_peer));

        normalizer.receivers.clear();
        for port in 0..MAX_NORMALIZER_RECEIVERS {
            let peer = SocketAddr::from(([127, 0, 0, 1], 20_000 + port as u16));
            normalizer.receivers.insert(
                peer,
                NormalizerReceiverState {
                    receiver: MultichannelAudioReceiver::new(
                        MultichannelAudioSessionConfig::default(),
                    ),
                    last_seen: now,
                    publish_session: None,
                },
            );
        }
        assert_eq!(normalizer.receivers.len(), MAX_NORMALIZER_RECEIVERS);
        let extra_peer: SocketAddr = "127.0.0.1:50000".parse().unwrap();
        // Send an AEP1-prefixed datagram (even invalid FEC payload) to exercise peer insertion cap.
        let _ = normalizer.push_datagram(extra_peer, b"AEP1invalid");
        assert!(normalizer.receivers.len() <= MAX_NORMALIZER_RECEIVERS);
    }
}
