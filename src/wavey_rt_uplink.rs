//! Unified `wavey-rt` Contributor Uplink for Needletail (`av-contrib`).
//!
//! Replaces separate SRT/RIST contributor transports and per-object RaptorQ
//! uplinks with one pure-Rust adaptive sliding-window RLNC + coded ARQ uplink
//! supporting 4K H.264/HEVC video, 1 ms Opus Custom, 2.5 ms Opus, and 48 kHz
//! 24-bit PCM audio over the exact Needletail `stream_id` object framing.

use mio::{Events, Poll, Token};
use raptorq_datagram_fec::MediaCodec;
use raptorq_fec_transport::encode_stream_id_prefix;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use wavey_rt::mesh::MediaLane;
use wavey_rt::{Engine, Priority, SessionStats};

const UPLINK_TOK: Token = Token(201);

/// Selects the contributor uplink lane preset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaveyRtUplinkLane {
    /// Zero-TSBPD inter-mesh 4K video contributor uplink (`W=64` RLNC, 4 Gbit/s pacer).
    Video4kMesh,
    /// Fixed-TSBPD broadcast contribution uplink (replaces C SRT & C RIST).
    BroadcastVideo,
    /// Ultra-low-latency 1 ms Opus Custom / 2.5 ms Opus / 24-bit PCM audio lane (`W=32`).
    AudioLowLatency,
}

impl WaveyRtUplinkLane {
    pub fn to_media_lane(self) -> MediaLane {
        match self {
            Self::Video4kMesh => MediaLane::Video4k,
            Self::BroadcastVideo => MediaLane::BroadcastIngest,
            Self::AudioLowLatency => MediaLane::AudioOpus1ms,
        }
    }
}

/// Non-blocking `wavey-rt` contributor uplink sending `stream_id`-prefixed Needletail objects.
pub struct WaveyRtUplink {
    poll: Poll,
    events: Events,
    engine: Engine,
    conn_id: u32,
    frame_buf: Vec<u8>,
}

impl WaveyRtUplink {
    pub fn connect(
        parent: SocketAddr,
        lane: WaveyRtUplinkLane,
        max_recovery_ms: u64,
    ) -> io::Result<Self> {
        let poll = Poll::new()?;
        let bind: SocketAddr = if parent.is_ipv4() {
            "0.0.0.0:0".parse().unwrap()
        } else {
            "[::]:0".parse().unwrap()
        };
        let mut engine = Engine::bind(poll.registry(), UPLINK_TOK, bind, false)?;
        let cfg = lane.to_media_lane().session_config(max_recovery_ms);
        let conn_id = engine.connect(Instant::now(), parent, cfg);
        Ok(Self {
            poll,
            events: Events::with_capacity(64),
            engine,
            conn_id,
            frame_buf: Vec::with_capacity(64 * 1024),
        })
    }

    pub fn is_connected(&self) -> bool {
        self.engine.is_connected(self.conn_id)
    }

    pub fn service(&mut self, max_wait: Duration) -> io::Result<()> {
        self.engine.service(Instant::now())?;
        if !max_wait.is_zero() {
            let wait = self
                .engine
                .next_timeout(Instant::now())
                .unwrap_or(max_wait)
                .min(max_wait);
            let _ = self.poll.poll(&mut self.events, Some(wait));
        }
        Ok(())
    }

    /// Maps Needletail [`MediaCodec`] + keyframe flag onto `wavey-rt` [`Priority`].
    #[inline]
    pub fn priority_for(codec: MediaCodec, is_keyframe: bool) -> Priority {
        match codec {
            MediaCodec::Aac | MediaCodec::Opus => Priority::Audio,
            _ if is_keyframe => Priority::Idr,
            _ => Priority::Ref,
        }
    }

    /// Transmits one Needletail media object with its 8-byte `stream_id` prefix.
    pub fn send_media_object(
        &mut self,
        stream_id: u64,
        frame_id: u32,
        codec: MediaCodec,
        is_keyframe: bool,
        payload: &[u8],
    ) -> io::Result<usize> {
        self.frame_buf.clear();
        self.frame_buf
            .extend_from_slice(&encode_stream_id_prefix(stream_id));
        self.frame_buf.extend_from_slice(payload);
        let prio = Self::priority_for(codec, is_keyframe);
        let frags = self
            .engine
            .send_frame(Instant::now(), self.conn_id, frame_id, prio, &self.frame_buf)
            .ok_or_else(|| io::Error::new(io::ErrorKind::WouldBlock, "wavey-rt send ring full"))?;
        self.engine.service(Instant::now())?;
        Ok(frags)
    }

    pub fn stats(&self) -> Option<SessionStats> {
        self.engine.stats(self.conn_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raptorq_fec_transport::split_stream_id_prefix;
    use wavey_rt::mesh::FrameReassembler;

    #[test]
    fn contributor_uplink_ships_4k_video_and_1ms_opus_with_stream_id_prefix() {
        let mut rx_poll = Poll::new().unwrap();
        let mut rx_events = Events::with_capacity(64);
        let mut rx_eng = Engine::bind(
            rx_poll.registry(),
            Token(1),
            "127.0.0.1:0".parse().unwrap(),
            false,
        )
        .unwrap();
        rx_eng.set_listen_config(MediaLane::Video4k.session_config(200));
        let rx_addr = rx_eng.local_addr();

        let mut uplink =
            WaveyRtUplink::connect(rx_addr, WaveyRtUplinkLane::Video4kMesh, 200).unwrap();
        let hs_deadline = Instant::now() + Duration::from_secs(3);
        while !uplink.is_connected() && Instant::now() < hs_deadline {
            uplink.service(Duration::from_millis(1)).unwrap();
            rx_eng.service(Instant::now()).unwrap();
            let _ = rx_poll.poll(&mut rx_events, Some(Duration::from_millis(1)));
        }
        assert!(uplink.is_connected(), "contributor handshake connected");

        let sid_v = 42u64;
        let sid_a = 99u64;
        let idr: Vec<u8> = (0..120_000).map(|i| (i * 13 % 251) as u8).collect();
        let opus_1ms = vec![0x7Eu8; 80];
        uplink
            .send_media_object(sid_v, 0, MediaCodec::H264, true, &idr)
            .unwrap();
        uplink
            .send_media_object(sid_a, 1, MediaCodec::Opus, false, &opus_1ms)
            .unwrap();

        let mut reasm = FrameReassembler::new(64);
        let mut got = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(3);
        while got.len() < 2 && Instant::now() < deadline {
            uplink.service(Duration::from_millis(1)).unwrap();
            rx_eng.service(Instant::now()).unwrap();
            while rx_eng
                .recv_any_with(Instant::now(), |_cid, m, d| {
                    if let Some(obj) = reasm.push(m, d) {
                        got.push(obj);
                    }
                })
                .is_some()
            {}
            let _ = rx_poll.poll(&mut rx_events, Some(Duration::from_millis(1)));
        }
        assert_eq!(got.len(), 2);
        let (s0, p0) = split_stream_id_prefix(&got[0].payload).expect("stream prefix 0");
        let (s1, p1) = split_stream_id_prefix(&got[1].payload).expect("stream prefix 1");
        assert_eq!((s0, p0.len()), (sid_v, idr.len()));
        assert_eq!(p0, idr.as_slice());
        assert_eq!((s1, p1), (sid_a, opus_1ms.as_slice()));
    }
}
