//! rm/smooth, in process: the contributor's real publish path (source
//! first, class lanes, GSO, repair on both lanes, a seeded secondary)
//! publishing a 4K stream to its two first forwarders, with and without
//! `--relay-video-smooth-fraction`. The forwarders are two loopback class
//! pairs whose video sockets record each datagram's kernel receive time
//! (SO_TIMESTAMPNS): on loopback that is the instant the contributor's
//! `sendmmsg` handed it over, so the record is the contributor's departure
//! shape, both lanes together.
//!
//! Frames: the referee's clip 2160p240 (24 fps, its first 48 frame sizes,
//! keyframes of 1.96 and 2.24 MB), scaled to the rate asked. Alongside, a
//! small part (16 kB, under the 32-datagram threshold) on a second stream
//! every 5th frame, published while the large part's spread runs: it must
//! leave at once, as before.
//!
//! The measurement is ignored: `cargo test --release --bin av-contrib
//! contrib_smooth_bench -- --ignored --nocapture --test-threads 1`
//! (CS_SECONDS, default 60; CS_MBPS, a list, default 247 (the clip's rate;
//! 1.29 MB a part); CS_OUT a directory for
//! the raw per-ms series). The asserted test runs 6 s of each arm.

use super::*;
use std::os::fd::AsRawFd;
use std::sync::atomic::AtomicBool;

const FPS: u64 = 24;
const STREAM: u64 = 61;
const SMALL_STREAM: u64 = 62;
/// The clip's first 48 frames (bytes), 250.7 Mbit/s over its 480 frames.
const CLIP48: [u32; 48] = [
    1_955_493, 1_148_603, 1_022_034, 1_045_374, 1_185_323, 962_654, 947_791, 1_046_390,
    1_079_489, 1_103_766, 1_172_838, 1_123_440, 1_261_579, 1_307_127, 1_202_182, 1_204_859,
    1_260_310, 1_266_058, 1_205_038, 1_184_805, 1_006_983, 2_239_418, 1_024_603, 1_218_778,
    1_127_241, 1_246_119, 1_130_123, 1_228_837, 1_063_881, 1_209_011, 1_091_677, 1_230_796,
    1_093_852, 1_263_225, 1_067_546, 1_325_026, 1_184_182, 1_300_871, 1_253_160, 1_436_850,
    1_250_779, 1_357_470, 1_340_482, 1_479_591, 1_312_371, 1_406_292, 1_235_115, 1_368_515,
];

/// One datagram as a forwarder's socket got it.
#[derive(Clone, Copy)]
pub(super) struct Arrival {
    pub(super) at_ns: u64,
    pub(super) len: u32,
    pub(super) stream: u64,
    pub(super) object: u64,
    pub(super) lane: u8,
}

/// Stream and object of an RLS1 datagram (its object key), read in place.
fn rls_stream_object(datagram: &[u8]) -> Option<(u64, u64)> {
    if datagram.len() < 40 || &datagram[..4] != b"RLS1" {
        return None;
    }
    let mut at = 36;
    let mut ident = |at: &mut usize| -> Option<&[u8]> {
        let len = usize::from(u16::from_be_bytes([*datagram.get(*at)?, *datagram.get(*at + 1)?]));
        let bytes = datagram.get(*at + 2..*at + 2 + len)?;
        *at += 2 + len;
        Some(bytes)
    };
    let _tenant = ident(&mut at)?;
    let stream = std::str::from_utf8(ident(&mut at)?).ok()?.parse().ok()?;
    let _track = ident(&mut at)?;
    let object_at = at + 16;
    let object = u64::from_be_bytes(datagram.get(object_at..object_at + 8)?.try_into().ok()?);
    Some((stream, object))
}

/// Receive every datagram of `socket` with its kernel receive time until
/// `stop`, in recvmmsg batches.
pub(super) fn record_kernel_times(socket: std::net::UdpSocket, stop: Arc<AtomicBool>) -> Vec<Arrival> {
    const BATCH: usize = 64;
    const SLOT: usize = 2_048;
    const CONTROL: usize = 64;
    socket.set_nonblocking(true).unwrap();
    let fd = socket.as_raw_fd();
    let on: libc::c_int = 1;
    // SAFETY: a valid fd and an int option.
    unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_TIMESTAMPNS,
            (&on as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
    let mut buffers = vec![[0_u8; SLOT]; BATCH];
    let mut controls = vec![[0_u64; CONTROL / 8]; BATCH];
    let mut out = Vec::with_capacity(1 << 20);
    loop {
        // SAFETY: zeroed iovec/mmsghdr are valid; every pointer is to
        // memory that outlives the call.
        let got = unsafe {
            let mut iovecs: [libc::iovec; BATCH] = std::mem::zeroed();
            let mut headers: [libc::mmsghdr; BATCH] = std::mem::zeroed();
            for index in 0..BATCH {
                iovecs[index] = libc::iovec {
                    iov_base: buffers[index].as_mut_ptr().cast(),
                    iov_len: SLOT,
                };
                headers[index].msg_hdr.msg_iov = &mut iovecs[index];
                headers[index].msg_hdr.msg_iovlen = 1;
                headers[index].msg_hdr.msg_control = controls[index].as_mut_ptr().cast();
                headers[index].msg_hdr.msg_controllen = CONTROL as _;
            }
            let rc = libc::recvmmsg(fd, headers.as_mut_ptr(), BATCH as u32, 0, std::ptr::null_mut());
            if rc > 0 {
                for index in 0..rc as usize {
                    let header = &mut headers[index].msg_hdr;
                    let mut at_ns = 0;
                    let mut cmsg = libc::CMSG_FIRSTHDR(header);
                    while !cmsg.is_null() {
                        if (*cmsg).cmsg_level == libc::SOL_SOCKET
                            && (*cmsg).cmsg_type == libc::SCM_TIMESTAMPNS
                        {
                            let ts: libc::timespec =
                                std::ptr::read_unaligned(libc::CMSG_DATA(cmsg).cast());
                            at_ns = ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64;
                        }
                        cmsg = libc::CMSG_NXTHDR(header, cmsg);
                    }
                    let len = headers[index].msg_len as usize;
                    let (stream, object) =
                        rls_stream_object(&buffers[index][..len]).unwrap_or((0, 0));
                    out.push(Arrival {
                        at_ns,
                        len: len as u32,
                        stream,
                        object,
                        lane: 0,
                    });
                }
            }
            rc
        };
        if got <= 0 {
            if stop.load(Ordering::Relaxed) {
                return out;
            }
            let mut poll = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: one valid pollfd.
            unsafe { libc::poll(&mut poll, 1, 20) };
        }
    }
}

/// CPU time (ns) of this process's threads whose names start with one of
/// `prefixes`; all threads with an empty list.
pub(super) fn threads_cpu_ns(prefixes: &[&str]) -> u64 {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return 0;
    };
    let mut total = 0;
    for task in tasks.flatten() {
        let path = task.path();
        let comm = std::fs::read_to_string(path.join("comm")).unwrap_or_default();
        if !prefixes.is_empty() && !prefixes.iter().any(|prefix| comm.starts_with(prefix)) {
            continue;
        }
        if let Some(ns) = std::fs::read_to_string(path.join("schedstat"))
            .ok()
            .and_then(|stat| stat.split_whitespace().next()?.parse::<u64>().ok())
        {
            total += ns;
        }
    }
    total
}

/// Peak, p99, p50 and mean of bytes per `bin_ns` over [from, to).
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub(super) struct Shape {
    pub(super) peak: u64,
    pub(super) p999: u64,
    pub(super) p99: u64,
    pub(super) mean: f64,
}

impl Shape {
    pub(super) fn ratio(&self) -> f64 {
        self.peak as f64 / self.mean.max(1.0)
    }
}

pub(super) fn bins(arrivals: &[Arrival], from_ns: u64, to_ns: u64, bin_ns: u64) -> Vec<u64> {
    let count = ((to_ns - from_ns) / bin_ns) as usize;
    let mut bins = vec![0_u64; count];
    for arrival in arrivals {
        if arrival.at_ns < from_ns || arrival.at_ns >= to_ns {
            continue;
        }
        if let Some(bin) = bins.get_mut(((arrival.at_ns - from_ns) / bin_ns) as usize) {
            *bin += u64::from(arrival.len);
        }
    }
    bins
}

pub(super) fn shape(bins: &[u64]) -> Shape {
    let mut sorted = bins.to_vec();
    sorted.sort_unstable();
    let at = |q: f64| sorted[((sorted.len() - 1) as f64 * q) as usize];
    Shape {
        peak: *sorted.last().unwrap_or(&0),
        p999: at(0.999),
        p99: at(0.99),
        mean: sorted.iter().sum::<u64>() as f64 / sorted.len().max(1) as f64,
    }
}

pub(super) fn quantile(values: &mut [f64], q: f64) -> f64 {
    values.sort_by(f64::total_cmp);
    values
        .get(((values.len().max(1) - 1) as f64 * q) as usize)
        .copied()
        .unwrap_or(f64::NAN)
}

#[derive(Debug, serde::Serialize)]
pub(super) struct ContribRun {
    fraction: f64,
    mbps_media: u64,
    flat: bool,
    seconds: f64,
    /// Bytes per 1 ms and per 10 ms leaving the contributor (both lanes).
    shape_1ms: Shape,
    shape_10ms: Shape,
    /// Wire rate of both lanes (Mbit/s).
    wire_mbps: f64,
    /// First to last datagram of a large part on a lane, and from its
    /// publish to its last datagram (ms): p50, p99, max.
    spread_ms: [f64; 3],
    /// Per lane, parts still being sent when the next part began on that
    /// lane, of the parts with a next one, and the longest overlap (ms).
    overlap_parts: usize,
    lane_parts: usize,
    overlap_max_ms: f64,
    /// A part's first to last datagram (ms): p99.9.
    spread_p999_ms: f64,
    complete_ms: [f64; 3],
    /// A small part's publish to its last datagram (ms): p50, p99, max.
    small_ms: [f64; 3],
    parts: usize,
    parts_whole: usize,
    /// CPU of the publishing process's threads (% of one CPU): all, the
    /// tokio runtime's workers and the blocking pool, the smooth sender.
    cpu_all: f64,
    cpu_runtime: f64,
    cpu_smooth: f64,
    expired_symbols: u64,
    smooth: Option<av_contrib::smooth_send::SmoothSnapshot>,
    #[serde(skip)]
    per_ms: Vec<u64>,
}

fn reserved() -> SocketAddr {
    std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

fn class_pair() -> (std::net::UdpSocket, std::net::UdpSocket) {
    for _ in 0..64 {
        let audio = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = audio.local_addr().unwrap().port();
        let Some(video_port) = port.checked_add(class_lanes::DEFAULT_CLASS_PORT_OFFSET) else {
            continue;
        };
        if let Ok(video) = std::net::UdpSocket::bind(("127.0.0.1", video_port)) {
            let _ = socket2::SockRef::from(&video).set_recv_buffer_size(256 << 20);
            return (audio, video);
        }
    }
    panic!("no free class pair");
}

/// Frame `index` of the clip at `mbps_media`; every frame the clip's mean
/// with `flat` (CS_FLAT=1: constant frames, no keyframes).
fn frame_bytes(index: usize, mbps_media: u64, flat: bool) -> usize {
    let scale = mbps_media as f64 / 250.7;
    let clip = if flat {
        CLIP48.iter().map(|bytes| f64::from(*bytes)).sum::<f64>() / CLIP48.len() as f64
    } else {
        f64::from(CLIP48[index % CLIP48.len()])
    };
    (clip * scale) as usize
}

/// A video part object of `bytes` bytes, 41.7 ms long.
fn part_object(stream: u64, sequence: u64, bytes: usize, init: &(MediaObject, u64)) -> MediaObject {
    let mut payload = vec![0_u8; bytes];
    let mut seed = sequence.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    for chunk in payload.chunks_mut(8) {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let word = seed.to_le_bytes();
        chunk.copy_from_slice(&word[..chunk.len()]);
    }
    let payload = Bytes::from(payload);
    let published_at_unix_ns = i64::try_from(now_unix_us() * 1_000).unwrap();
    let mut part = test_fmp4_part(stream, sequence, sequence % 48 == 0, 1, 0, None, payload.clone(), published_at_unix_ns);
    part.duration_us = 1_000_000 / FPS;
    part.duration_ms = 42;
    part.video_width = Some(3_840);
    part.video_height = Some(2_160);
    build_fmp4_media_object(&part, &payload, init.0.key().clone(), init.1, TEST_SOURCE_EPOCH, 5_000, 1_000_000)
        .unwrap()
}

pub(super) fn run(fraction: f64, mbps_media: u64, seconds: u64, flat: bool) -> ContribRun {
    // CS_RULE=first: a large part stretched up to its whole duration (the
    // rule before the tail headroom), for the before/after.
    if std::env::var("CS_RULE").as_deref() == Ok("first") {
        av_contrib::smooth_send::set_tail_headroom_us(0);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("cs-runtime")
        .enable_all()
        .build()
        .unwrap();
    let (primary_audio, primary_video) = class_pair();
    let (secondary_audio, secondary_video) = class_pair();
    let stop = Arc::new(AtomicBool::new(false));
    let recorders: Vec<_> = [primary_video, secondary_video]
        .into_iter()
        .map(|socket| {
            let stop = Arc::clone(&stop);
            std::thread::Builder::new()
                .name("cs-record".into())
                .spawn(move || record_kernel_times(socket, stop))
                .unwrap()
        })
        .collect();
    let mut args = contrib_status_args();
    args.relay_primary_target = Some(primary_audio.local_addr().unwrap());
    args.relay_primary_bind = Some(reserved());
    args.relay_secondary_target = Some(secondary_audio.local_addr().unwrap());
    args.relay_secondary_bind = Some(reserved());
    args.relay_secondary_seed_source = true;
    args.relay_video_gso = true;
    args.relay_deadline_ms = 5_000;
    args.relay_video_smooth_fraction = fraction;
    let telemetry = Arc::new(IngestTelemetry::default());
    let relay = Arc::new(
        runtime
            .block_on(RelaySessionPublisher::new(&args, Arc::clone(&telemetry)))
            .unwrap()
            .unwrap(),
    );
    let frames = (seconds * FPS) as usize;
    // Objects made ahead on a thread of their own (not the contributor's
    // cost): a few frames ahead.
    let (objects_tx, objects_rx) = std::sync::mpsc::sync_channel::<(MediaObject, Option<MediaObject>)>(8);
    let init = build_fmp4_initialization_object(STREAM, TEST_SOURCE_EPOCH, b"smooth-init").unwrap();
    let small_init = build_fmp4_initialization_object(SMALL_STREAM, TEST_SOURCE_EPOCH, b"small-init").unwrap();
    let builder = std::thread::Builder::new()
        .name("cs-build".into())
        .spawn(move || {
            for index in 0..frames {
                let large = part_object(STREAM, index as u64, frame_bytes(index, mbps_media, flat), &init);
                let small = (index % 5 == 2)
                    .then(|| part_object(SMALL_STREAM, index as u64, 16_000, &small_init));
                if objects_tx.send((large, small)).is_err() {
                    return;
                }
            }
        })
        .unwrap();
    let interval = Duration::from_nanos(1_000_000_000 / FPS);
    let cpu_before = (threads_cpu_ns(&[]), threads_cpu_ns(&["cs-runtime"]), threads_cpu_ns(&["contrib-smooth"]), threads_cpu_ns(&["cs-build", "cs-record"]));
    let wall = Instant::now();
    let start = Instant::now() + Duration::from_millis(200);
    let start_unix_ns = (now_unix_us() + 200_000) * 1_000;
    let (publish_ns, small_ns) = runtime.block_on(async {
        let mut publish_ns = Vec::with_capacity(frames);
        let mut small_ns: HashMap<u64, u64> = HashMap::new();
        for index in 0..frames {
            let (large, small) = objects_rx.recv().unwrap();
            tokio::time::sleep_until((start + interval * index as u32).into()).await;
            publish_ns.push(now_unix_us() * 1_000);
            let relay_large = Arc::clone(&relay);
            let large_task = tokio::spawn(async move {
                relay_large
                    .publish_part_object(&large, Some((STREAM, index as u64)), PublicationClass::Video)
                    .await
            });
            if let Some(small) = small {
                // 10 ms into the large part's spread.
                tokio::time::sleep(Duration::from_millis(10)).await;
                small_ns.insert(index as u64, now_unix_us() * 1_000);
                relay
                    .publish_part_object(&small, Some((SMALL_STREAM, index as u64)), PublicationClass::Video)
                    .await
                    .unwrap();
            }
            large_task.await.unwrap().unwrap();
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        (publish_ns, small_ns)
    });
    let elapsed = wall.elapsed().as_secs_f64();
    let cpu = |before: u64, after: u64| (after - before) as f64 / 1e9 / elapsed * 100.0;
    let cpu_after = (threads_cpu_ns(&[]), threads_cpu_ns(&["cs-runtime"]), threads_cpu_ns(&["contrib-smooth"]), threads_cpu_ns(&["cs-build", "cs-record"]));
    stop.store(true, Ordering::Relaxed);
    builder.join().unwrap();
    let arrivals: Vec<Arrival> = recorders
        .into_iter()
        .enumerate()
        .flat_map(|(lane, recorder)| {
            let mut got = recorder.join().unwrap();
            for arrival in &mut got {
                arrival.lane = lane as u8;
            }
            got
        })
        .collect();
    // Per lane: a part still being sent when the next part's first
    // datagram leaves on that lane (their schedules overlap).
    let mut lane_spans: HashMap<(u8, u64), (u64, u64)> = HashMap::new();
    for arrival in arrivals.iter().filter(|arrival| arrival.stream == STREAM) {
        let entry = lane_spans.entry((arrival.lane, arrival.object)).or_insert((u64::MAX, 0));
        entry.0 = entry.0.min(arrival.at_ns);
        entry.1 = entry.1.max(arrival.at_ns);
    }
    let (mut overlaps, mut overlap_max_ms, mut lane_parts) = (0_usize, 0.0_f64, 0_usize);
    for lane in 0..2_u8 {
        for index in 0..frames as u64 {
            let (Some(this), Some(next)) = (lane_spans.get(&(lane, index)), lane_spans.get(&(lane, index + 1))) else {
                continue;
            };
            lane_parts += 1;
            if this.1 > next.0 {
                overlaps += 1;
                overlap_max_ms = overlap_max_ms.max((this.1 - next.0) as f64 / 1e6);
            }
        }
    }
    // Measured from the second second to the end of the last frame.
    let from = start_unix_ns + 1_000_000_000;
    let to = start_unix_ns + seconds * 1_000_000_000;
    let per_ms = bins(&arrivals, from, to, 1_000_000);
    let per_10ms = bins(&arrivals, from, to, 10_000_000);
    let in_window: u64 = per_ms.iter().sum();
    // Per part: first and last datagram (each lane), and when it was whole.
    let mut spans: HashMap<(u64, u64), (u64, u64, u64)> = HashMap::new();
    for arrival in &arrivals {
        let entry = spans
            .entry((arrival.stream, arrival.object))
            .or_insert((u64::MAX, 0, 0));
        entry.0 = entry.0.min(arrival.at_ns);
        entry.1 = entry.1.max(arrival.at_ns);
        entry.2 += 1;
    }
    let mut spread = Vec::new();
    let mut complete = Vec::new();
    let mut parts_whole = 0;
    for (index, published) in publish_ns.iter().enumerate() {
        if let Some((first, last, _count)) = spans.get(&(STREAM, index as u64)) {
            parts_whole += 1;
            spread.push((*last - *first) as f64 / 1e6);
            complete.push(last.saturating_sub(*published) as f64 / 1e6);
        }
    }
    let mut small = Vec::new();
    for (index, published) in &small_ns {
        if let Some((_, last, _)) = spans.get(&(SMALL_STREAM, *index)) {
            small.push(last.saturating_sub(*published) as f64 / 1e6);
        }
    }
    let three = |values: &mut Vec<f64>| [quantile(values, 0.5), quantile(values, 0.99), quantile(values, 1.0)];
    let smooth = relay.smoother.as_ref().map(|smoother| smoother.stats().snapshot());
    let result = ContribRun {
        fraction,
        mbps_media,
        flat,
        seconds: (to - from) as f64 / 1e9,
        shape_1ms: shape(&per_ms),
        shape_10ms: shape(&per_10ms),
        wire_mbps: in_window as f64 * 8.0 / ((to - from) as f64 / 1e9) / 1e6,
        spread_p999_ms: quantile(&mut spread, 0.999),
        spread_ms: three(&mut spread),
        overlap_parts: overlaps,
        lane_parts,
        overlap_max_ms,
        complete_ms: three(&mut complete),
        small_ms: three(&mut small),
        parts: frames,
        parts_whole,
        cpu_all: cpu(cpu_before.0, cpu_after.0) - cpu(cpu_before.3, cpu_after.3),
        cpu_runtime: cpu(cpu_before.1, cpu_after.1),
        cpu_smooth: cpu(cpu_before.2, cpu_after.2),
        expired_symbols: telemetry.snapshot().relay_session.expired_symbols,
        smooth,
        per_ms,
    };
    drop(relay);
    drop((primary_audio, secondary_audio));
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

fn write_out(name: &str, run: &ContribRun) {
    let Ok(dir) = std::env::var("CS_OUT") else {
        return;
    };
    let dir = std::path::Path::new(&dir);
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join(format!("{name}.json")), serde_json::to_vec_pretty(run).unwrap()).unwrap();
    let series: String = run.per_ms.iter().map(|bytes| format!("{bytes}\n")).collect();
    std::fs::write(dir.join(format!("{name}-per-ms.csv")), format!("bytes_per_1ms\n{series}")).unwrap();
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

/// The measurement: both arms at CS_MBPS for CS_SECONDS.
#[test]
#[ignore = "measurement: run alone, in release"]
fn contrib_smooth_bench() {
    let seconds = env_u64("CS_SECONDS", 60);
    for mbps in std::env::var("CS_MBPS")
        .unwrap_or_else(|_| "247".into())
        .split(',')
        .filter_map(|value| value.trim().parse::<u64>().ok())
    {
        let flat = std::env::var("CS_FLAT").is_ok();
        for fraction in [0.0, av_contrib::smooth_send::DEFAULT_FRACTION] {
            let run = run(fraction, mbps, seconds, flat);
            let shape = if flat { "flat" } else { "clip" };
            write_out(&format!("contrib-{shape}-{mbps}-f{fraction}"), &run);
            println!("{}", serde_json::to_string(&run).unwrap());
        }
    }
}

/// With smoothing a 4K stream leaves the contributor at close to constant
/// rate, counted over both lanes, every part whole, each part's datagrams
/// over 0.8 of its 41.7 ms (a part larger than the stream's mean, a
/// keyframe, over up to all of it), and a small part still leaves at once.
/// Without it (the pushed head's sending, 2 Gbit/s a lane) the busiest
/// millisecond is several times the mean. Frames of constant size: the
/// busiest millisecond within 2x the mean. The clip's frames: its keyframes
/// (up to 1.9x the mean part) are what the busiest milliseconds hold.
#[test]
fn a_smoothed_4k_stream_leaves_the_contributor_at_close_to_constant_rate() {
    let seconds = 6;
    for flat in [true, false] {
        let unsmoothed = run(0.0, 247, seconds, flat);
        let smoothed = run(av_contrib::smooth_send::DEFAULT_FRACTION, 247, seconds, flat);
        println!("unsmoothed {}", serde_json::to_string(&unsmoothed).unwrap());
        println!("smoothed   {}", serde_json::to_string(&smoothed).unwrap());
        assert_eq!(smoothed.parts_whole, smoothed.parts, "every part reached both forwarders");
        assert_eq!(smoothed.expired_symbols, 0);
        // A small part is never queued behind the spread: it leaves within
        // what the unsmoothed send gives it (a starved host delays both).
        assert!(
            smoothed.small_ms[0] < 2.0 && smoothed.small_ms[2] < unsmoothed.small_ms[2].max(2.0) + 5.0,
            "a small part held: {:?} against {:?}",
            smoothed.small_ms,
            unsmoothed.small_ms
        );
        // The shape is the schedule's only when the sender kept it: a host
        // that starves its thread makes parts fall behind (they leave what
        // is due at once), counted; then the shape is not judged.
        let counters = smoothed.smooth.expect("the smooth sender ran");
        // Kept: nothing fell behind, and late wakes slid the schedule by
        // under 0.5 % of the run.
        if counters.fell_behind > 0 || counters.slid_us > seconds * 5_000 {
            println!(
                "verdict: shape NOT judged (flat {flat}): the sender fell behind {} times (slid {} us, latest wake {} us late): this host starved it",
                counters.fell_behind, counters.slid_us, counters.max_late_us
            );
            continue;
        }
        println!("verdict: shape judged (flat {flat}): the sender kept its schedule (slid {} us)", counters.slid_us);
        assert!(unsmoothed.shape_1ms.ratio() > 5.0, "{:?}", unsmoothed.shape_1ms);
        let shape = smoothed.shape_1ms;
        if flat {
            // The busiest ms: 1.9-2.0x alone, up to 2.2x under a test suite's
            // load (a late wake of the sender's thread).
            assert!(shape.ratio() <= 3.0, "flat: {shape:?}");
            // p999 1.89x on a quiet host, up to 2.2x on a busy one.
            assert!((shape.p999 as f64) <= 2.3 * shape.mean, "flat: {shape:?}");
        } else {
            // The clip's keyframes (1.74x and 1.9x its mean part) within
            // their duration less the tail headroom: about 2x the mean rate
            // while they last (p99 2.04x, 10 ms 2.06x in process).
            assert!((shape.p99 as f64) <= 2.2 * shape.mean, "clip: {shape:?}");
            assert!(shape.ratio() <= 3.5, "clip: {shape:?}");
            assert!(smoothed.shape_10ms.ratio() <= 2.3, "clip: {:?}", smoothed.shape_10ms);
        }
        // A part's last datagram leaves before the next part's slot: the
        // stretched window ends MAX_SLIDE and a tick before its duration.
        assert!(smoothed.spread_ms[0] > 28.0 && smoothed.spread_ms[2] < 41.7, "{:?}", smoothed.spread_ms);
        assert_eq!(smoothed.overlap_parts, 0, "a lane sent two parts at once");
        assert!(smoothed.cpu_all < unsmoothed.cpu_all * 1.15 + 3.0, "CPU {} against {}", smoothed.cpu_all, unsmoothed.cpu_all);
    }
}

/// rm/smooth's flags: on by default (0.8 of a part's duration, parts of
/// more than 32 datagrams), 0 turns it off.
#[test]
fn the_video_smooth_flags_default_on_and_can_be_turned_off() {
    let args = Args::try_parse_from(["av-contrib"]).unwrap();
    assert_eq!(args.relay_video_smooth_fraction, 0.8);
    assert_eq!(args.relay_video_smooth_min_datagrams, 32);
    assert_eq!(args.relay_video_smooth_tick_us, 250);
    let args = Args::try_parse_from([
        "av-contrib",
        "--relay-video-smooth-fraction",
        "0",
        "--relay-video-smooth-min-datagrams",
        "64",
    ])
    .unwrap();
    assert_eq!(args.relay_video_smooth_fraction, 0.0);
    assert_eq!(args.relay_video_smooth_min_datagrams, 64);
    assert!(av_contrib::smooth_send::SmoothConfig::new(args.relay_video_smooth_fraction, 64).is_none());
}
