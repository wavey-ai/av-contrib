//! Smooth departures of large parts (rm/smooth, 26 Nov 2026).
//!
//! A 4K part of about 1.3 MB used to leave each lane as fast as the kernel
//! took it (2 to 5 ms, about 4 Gbit/s for both lanes while it lasted). On
//! Linode that burst shape, not the rate, kept the virtual NIC's transmit
//! ring full, and when the host slowed the queue the backlog jumped to
//! hundreds of MB and parts were lost; the same rate sent smoothly (iperf3
//! with a 1 ms pacing timer) never stalled (egress-iso, egr11260339).
//!
//! The smooth sender is such a timer for the contributor's video lanes:
//! one thread, woken every millisecond while it has work, that hands each
//! lane the slice of each large part that is due by then. A part's
//! datagrams (its sources, then its repair as soon as it is computed) are
//! spread evenly over `fraction` of the part's own duration, so that the
//! lanes' output is close to constant rate. A part is "large" by size only
//! (more than `min_datagrams` datagrams); a small part never comes here and
//! leaves at once, as before. The thread never blocks on a socket: a slice
//! that a full socket refuses is tried again at the next tick (a full
//! socket is not a stall), and what is still unsent at the part's deadline
//! is dropped and counted.
//!
//! No qdisc is needed: the spacing is made in user space, as iperf3's
//! pacing timer made it. Each slice leaves as one GSO message (about 8
//! datagrams a lane at 247 Mbit/s) at line rate, so the shape is constant
//! per millisecond, not per datagram.

use crate::udp_batch::{self, GsoLimits, Outbound};
use bytes::Bytes;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;

/// Default of `--relay-video-smooth-fraction`: a large part's datagrams
/// leave over 0.8 of its duration (33 ms of a 41.7 ms part).
pub const DEFAULT_FRACTION: f64 = 0.8;
/// Default of `--relay-video-smooth-min-datagrams`: a part of more
/// datagrams than this (sources and repair) is spread.
pub const DEFAULT_MIN_DATAGRAMS: usize = 32;
/// The sender's tick: a slice is due every millisecond, as iperf3's pacing
/// timer that ran clean on Linode. 250 µs gave a finer shape in process
/// (bytes per 1 ms p99 1.7x the mean against 2.1x) but slices of 8
/// datagrams, which every forwarder forwards as it gets them: in the local
/// lab (int8-smooth3, 26 Nov) the first forwarder's video class thread ran
/// 39.0 % of a CPU at 250 µs, 25.5 % (its unsmoothed cost) at 1,000 µs; the
/// smooth thread 14 % against 9 %; 458k against 398k send calls; 17 parts
/// fell behind a pass against 0; spread and overlap no worse.
pub const DEFAULT_TICK_US: u64 = 1_000;
static TICK_NS: AtomicU64 = AtomicU64::new(DEFAULT_TICK_US * 1_000);

/// The tick (`--relay-video-smooth-tick-us`): set once at start. A longer
/// tick sends larger slices (fewer, larger GSO messages: less CPU here and
/// at every forwarder, which forwards what it gets as it gets it) at the
/// cost of a coarser shape; 1,000 µs gave p99 2.1x per ms in process.
pub fn set_tick_us(us: u64) {
    TICK_NS.store(us.clamp(50, 5_000) * 1_000, Ordering::Relaxed);
}

/// The tick now.
pub fn tick() -> Duration {
    Duration::from_nanos(TICK_NS.load(Ordering::Relaxed))
}
/// The longest window a part is spread over, whatever its duration says.
pub const MAX_WINDOW: Duration = Duration::from_millis(500);
/// The longest a part's start waits for the end of the previous part on
/// its lane.
pub const MAX_HOLD: Duration = Duration::from_millis(5);
/// A part's schedule slides at most this much in all for the thread's late
/// wakes; past it the part has fallen behind and what is due leaves at once
/// (no catch-up cap), so a starved host delays a part by at most this.
pub const MAX_SLIDE: Duration = Duration::from_millis(5);
/// Parts running at once at most (both lanes, a few streams): past it the
/// oldest falls behind, so the backlog is bounded whatever the host does.
pub const MAX_ACTIVE: usize = 8;

/// Which parts are spread, and over how long.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SmoothConfig {
    /// Fraction of a part's duration its datagrams are spread over
    /// (0: off).
    pub fraction: f64,
    /// A part of more datagrams than this is spread.
    pub min_datagrams: usize,
}

impl SmoothConfig {
    pub fn new(fraction: f64, min_datagrams: usize) -> Option<Self> {
        (fraction.is_finite() && fraction > 0.0).then_some(Self {
            fraction: fraction.min(1.0),
            min_datagrams,
        })
    }

    /// Whether a part of `datagrams` datagrams is spread.
    pub fn applies(&self, datagrams: usize) -> bool {
        datagrams > self.min_datagrams
    }

    /// The window a part of `duration` is spread over.
    pub fn window(&self, duration: Duration) -> Duration {
        duration.mul_f64(self.fraction).min(MAX_WINDOW)
    }

    /// The window of a part of `bytes` in a stream whose parts have been
    /// `mean_bytes` lately: [`Self::window`], stretched for a part larger
    /// than the mean in proportion to its size (a keyframe of twice the
    /// mean leaves at about twice the stream's rate, not 2.5 times), but
    /// never past its duration less the tail headroom (MAX_SLIDE and a
    /// tick, [`tail_headroom`]): a part's last datagram leaves before the
    /// next part's slot even when the thread's late wakes slid it the most
    /// they may, so one lane sends one part at a time.
    pub fn window_for(&self, duration: Duration, bytes: usize, mean_bytes: f64) -> Duration {
        let stretch = if mean_bytes > 0.0 {
            (bytes as f64 / mean_bytes).max(1.0)
        } else {
            1.0
        };
        let base = duration.mul_f64(self.fraction);
        let ceiling = duration.saturating_sub(tail_headroom()).max(base);
        base.mul_f64(stretch).min(ceiling).min(MAX_WINDOW)
    }
}

static TAIL_HEADROOM_US: AtomicU64 = AtomicU64::new(u64::MAX);

/// What a stretched part's window leaves free before the end of its
/// duration: MAX_SLIDE and a tick (5.25 ms), unless set (tests and the
/// bench set 0 for the first rule, stretched up to the whole duration).
pub fn tail_headroom() -> Duration {
    match TAIL_HEADROOM_US.load(Ordering::Relaxed) {
        u64::MAX => MAX_SLIDE + tick(),
        us => Duration::from_micros(us),
    }
}

/// Set [`tail_headroom`] (µs; `u64::MAX`: the default).
pub fn set_tail_headroom_us(us: u64) {
    TAIL_HEADROOM_US.store(us, Ordering::Relaxed);
}

/// The mean part size of each stream lately (an exponential mean over
/// about 16 parts), for [`SmoothConfig::window_for`].
#[derive(Debug, Default)]
pub struct PartSizes {
    means: std::sync::Mutex<std::collections::HashMap<u64, f64>>,
}

impl PartSizes {
    /// The mean of `stream` before this part, then this part counted.
    pub fn observe(&self, stream: u64, bytes: usize) -> f64 {
        let mut means = self
            .means
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if means.len() > 4_096 {
            means.clear();
        }
        let mean = means.entry(stream).or_insert(bytes as f64);
        let before = *mean;
        *mean += (bytes as f64 - *mean) / 16.0;
        before
    }
}

/// Counters of the smooth sender, for status.
#[derive(Debug, Default)]
pub struct SmoothStats {
    /// Parts' lane jobs taken, and those finished whole.
    pub jobs: AtomicU64,
    pub jobs_done: AtomicU64,
    /// Datagrams and bytes handed to the kernel, and the GSO messages.
    pub datagrams: AtomicU64,
    pub bytes: AtomicU64,
    pub gso_messages: AtomicU64,
    /// Ticks at which a job's socket was full (the slice waits a tick).
    pub would_block: AtomicU64,
    /// Datagrams dropped at their part's deadline, or refused by the kernel.
    pub expired: AtomicU64,
    pub failed: AtomicU64,
    /// Ticks the thread woke more than 2 ms late, and the latest wake (µs).
    pub late_ticks: AtomicU64,
    pub max_late_us: AtomicU64,
    /// Time the running parts' schedules slid for the thread's late wakes.
    pub slid_us: AtomicU64,
    /// Parts that fell behind (slid MAX_SLIDE, or past MAX_ACTIVE): what
    /// was due left at once. Non-zero means the host starved the sender
    /// and its shape is not the schedule's.
    pub fell_behind: AtomicU64,
    /// Jobs running now.
    pub active: AtomicU64,
    /// The sender thread's id (for its CPU in /proc).
    pub tid: AtomicU64,
    /// First to last datagram of the latest finished job, and the most (µs).
    pub last_spread_us: AtomicU64,
    pub max_spread_us: AtomicU64,
}

impl SmoothStats {
    pub fn snapshot(&self) -> SmoothSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        SmoothSnapshot {
            jobs: load(&self.jobs),
            jobs_done: load(&self.jobs_done),
            datagrams: load(&self.datagrams),
            bytes: load(&self.bytes),
            gso_messages: load(&self.gso_messages),
            would_block: load(&self.would_block),
            expired: load(&self.expired),
            failed: load(&self.failed),
            late_ticks: load(&self.late_ticks),
            max_late_us: load(&self.max_late_us),
            slid_us: load(&self.slid_us),
            fell_behind: load(&self.fell_behind),
            active: load(&self.active),
            last_spread_us: load(&self.last_spread_us),
            max_spread_us: load(&self.max_spread_us),
        }
    }
}

/// [`SmoothStats`] as status shows them, with the settings.
#[derive(Debug, Clone, Copy, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct SmoothSnapshot {
    pub jobs: u64,
    pub jobs_done: u64,
    pub datagrams: u64,
    pub bytes: u64,
    pub gso_messages: u64,
    pub would_block: u64,
    pub expired: u64,
    pub failed: u64,
    pub late_ticks: u64,
    pub max_late_us: u64,
    pub slid_us: u64,
    pub fell_behind: u64,
    pub active: u64,
    pub last_spread_us: u64,
    pub max_spread_us: u64,
}

/// The node's smooth sender, for status (set once, when it starts).
pub static NODE: OnceLock<(SmoothConfig, Arc<SmoothStats>)> = OnceLock::new();

/// How a job ended.
#[derive(Debug)]
pub enum JobEnd {
    /// Every datagram is with the kernel.
    Done,
    /// The part's deadline passed with `left` datagrams unsent.
    Expired { left: usize },
    /// The kernel refused datagram `at` (not a full buffer): the rest of the
    /// job, `left` datagrams, is dropped.
    Failed { left: usize, error: std::io::Error },
}

/// What a job's owner hears, on the sender's thread.
pub trait JobSink: Send {
    /// `wires` (from index `first` of the job: sources first, then repair)
    /// were handed to the kernel in `gso_messages` GSO messages.
    fn sent(&mut self, first: usize, wires: &[Bytes], gso_messages: usize);
    fn finished(&mut self, end: JobEnd);
}

/// The repair of a part, computed after its sources were handed over: set
/// once (empty when it could not be computed).
pub type RepairSlot = Arc<OnceLock<Vec<Bytes>>>;

/// One part on one lane.
pub struct Job {
    /// The lane's (connected, non-blocking) socket.
    pub socket: Arc<UdpSocket>,
    /// The part's sources, in order (and its repair, when known already).
    pub wires: Vec<Bytes>,
    /// Its repair, appended when set (`None`: none to come).
    pub repair: Option<RepairSlot>,
    /// Datagrams of the whole job, repair included: the schedule's length.
    pub planned: usize,
    /// The part's datagrams leave evenly over this, from when it is taken.
    pub window: Duration,
    /// The part's deadline: what is unsent then is dropped.
    pub give_up: Instant,
    pub sink: Box<dyn JobSink>,
}

impl std::fmt::Debug for Job {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Job")
            .field("wires", &self.wires.len())
            .field("planned", &self.planned)
            .field("window", &self.window)
            .finish_non_exhaustive()
    }
}

struct Active {
    job: Job,
    start: Instant,
    /// How far its schedule slid for late wakes, and whether it fell behind
    /// (what is due leaves at once).
    slid: Duration,
    behind: bool,
    next: usize,
    first_sent: Option<Instant>,
    last_sent: Instant,
}

impl Active {
    /// Repair still to come and not yet appended.
    fn repair_pending(&mut self) -> bool {
        if let Some(slot) = &self.job.repair {
            if let Some(repair) = slot.get() {
                self.job.wires.extend(repair.iter().cloned());
                self.job.repair = None;
                return false;
            }
            return true;
        }
        false
    }
}

/// The smooth sender: a thread and the queue of jobs it takes.
pub struct Smoother {
    config: SmoothConfig,
    jobs: mpsc::Sender<Job>,
    stats: Arc<SmoothStats>,
}

impl std::fmt::Debug for Smoother {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Smoother")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Smoother {
    /// Start the sender's thread. `gso` and `limits` are the video lanes'
    /// (GSO is cleared for good when the host refuses it). The thread ends
    /// when the `Smoother` is dropped and its jobs are through.
    pub fn start(
        config: SmoothConfig,
        gso: Arc<AtomicBool>,
        limits: GsoLimits,
    ) -> std::io::Result<Self> {
        let (jobs, rx) = mpsc::channel();
        let stats = Arc::new(SmoothStats::default());
        let thread_stats = Arc::clone(&stats);
        std::thread::Builder::new()
            .name("contrib-smooth".into())
            .spawn(move || run(rx, &gso, limits, &thread_stats))?;
        let _ = NODE.set((config, Arc::clone(&stats)));
        Ok(Self {
            config,
            jobs,
            stats,
        })
    }

    pub fn config(&self) -> SmoothConfig {
        self.config
    }

    pub fn stats(&self) -> &Arc<SmoothStats> {
        &self.stats
    }

    /// Hand the sender a job; its first slice leaves at once. A job the
    /// thread can no longer take (it panicked) is given back.
    pub fn submit(&self, job: Job) -> Result<(), Job> {
        self.stats.jobs.fetch_add(1, Ordering::Relaxed);
        self.jobs.send(job).map_err(|error| error.0)
    }
}

fn record_max(counter: &AtomicU64, value: u64) {
    counter.fetch_max(value, Ordering::Relaxed);
}

/// Sleeps (and timed waits) of this thread end within a microsecond or so
/// of when they are asked to, not 50 µs later.
fn precise_sleeps() {
    #[cfg(target_os = "linux")]
    // SAFETY: PR_SET_TIMERSLACK takes the slack in nanoseconds.
    unsafe {
        libc::prctl(libc::PR_SET_TIMERSLACK, 1_000_u64);
    }
}

#[cfg(test)]
static TEST_STALL_US: AtomicU64 = AtomicU64::new(0);

fn run(rx: mpsc::Receiver<Job>, gso: &AtomicBool, limits: GsoLimits, stats: &SmoothStats) {
    precise_sleeps();
    // SAFETY: gettid has no preconditions.
    stats.tid.store(unsafe { libc::gettid() } as u64, Ordering::Relaxed);
    #[allow(non_snake_case)]
    let TICK = tick();
    let mut active: Vec<Active> = Vec::new();
    let mut next_tick = Instant::now();
    let take = |job: Job, active: &mut Vec<Active>| {
        let now = Instant::now();
        // A lane's parts follow one another: a part that comes while the
        // lane's previous one is still in its last few ms starts when that
        // one ends (its first datagrams wait up to MAX_HOLD), so the two
        // never leave at once. A longer overlap (two streams on one lane)
        // runs side by side.
        let previous_end = active
            .iter()
            .filter(|other| Arc::ptr_eq(&other.job.socket, &job.socket))
            .map(|other| other.start + other.job.window)
            .max();
        let start = match previous_end {
            Some(end) if end > now && end - now <= MAX_HOLD => end,
            _ => now,
        };
        active.push(Active {
            job,
            start,
            slid: Duration::ZERO,
            behind: false,
            next: 0,
            first_sent: None,
            last_sent: now,
        });
    };
    loop {
        if active.is_empty() {
            match rx.recv() {
                Ok(job) => take(job, &mut active),
                Err(_) => return,
            }
            next_tick = Instant::now();
        }
        while let Ok(job) = rx.try_recv() {
            take(job, &mut active);
        }
        #[cfg(test)]
        {
            // A host that stops the thread (tests).
            let stall = TEST_STALL_US.swap(0, Ordering::Relaxed);
            if stall > 0 {
                std::thread::sleep(Duration::from_micros(stall));
            }
        }
        let now = Instant::now();
        let late = now.saturating_duration_since(next_tick);
        if late > Duration::from_millis(2) {
            stats.late_ticks.fetch_add(1, Ordering::Relaxed);
        }
        record_max(&stats.max_late_us, late.as_micros() as u64);
        if late > TICK {
            // The thread did not run (the host stopped it): the running
            // parts' schedules slide by the stop instead of catching up
            // with a burst of everything that fell due meanwhile. They end
            // that much later (`slid_us`).
            let slide = late - TICK;
            for job in &mut active {
                if job.start > next_tick || job.behind {
                    continue;
                }
                if job.slid + slide <= MAX_SLIDE {
                    job.start += slide;
                    job.slid += slide;
                    stats
                        .slid_us
                        .fetch_add(slide.as_micros() as u64, Ordering::Relaxed);
                } else {
                    fall_behind(job, stats);
                }
            }
        }
        // A bounded backlog: past MAX_ACTIVE the oldest running parts fall
        // behind and leave what is due at once.
        let mut running = active.iter().filter(|job| !job.behind).count();
        for job in &mut active {
            if running <= MAX_ACTIVE {
                break;
            }
            if !job.behind {
                fall_behind(job, stats);
                running -= 1;
            }
        }
        for job in &mut active {
            step(job, now, gso, limits, stats);
        }
        active.retain_mut(|job| !finish_if_done(job, stats));
        stats.active.store(active.len() as u64, Ordering::Relaxed);
        if active.is_empty() {
            continue;
        }
        next_tick += TICK;
        let now = Instant::now();
        if next_tick + TICK < now {
            // A long stop of the thread: the schedule runs on from now
            // (each job's own schedule catches up by its elapsed time).
            next_tick = now;
        }
        // A new job wakes the thread at once: its first slice is not held
        // to the next tick.
        match rx.recv_timeout(next_tick.saturating_duration_since(now)) {
            Ok(job) => take(job, &mut active),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                // The owner is gone: finish what is running.
                std::thread::sleep(next_tick.saturating_duration_since(Instant::now()));
            }
        }
    }
}

/// Datagrams of a job of `planned` datagrams due `elapsed` into `window`:
/// a tick's slice ahead, so the first slice leaves at once and the last a
/// tick before the window ends.
pub fn due(planned: usize, elapsed: Duration, window: Duration) -> usize {
    #[allow(non_snake_case)]
    let TICK = tick();
    if window <= TICK {
        return planned;
    }
    let ahead = (elapsed + TICK).as_nanos();
    let due = (planned as u128 * ahead).div_ceil(window.as_nanos());
    usize::try_from(due).unwrap_or(planned).min(planned)
}

fn fall_behind(job: &mut Active, stats: &SmoothStats) {
    job.behind = true;
    stats.fell_behind.fetch_add(1, Ordering::Relaxed);
}

/// Datagrams of one tick's slice of a job of `planned` over `window`.
fn due_slice(planned: usize, window: Duration) -> usize {
    #[allow(non_snake_case)]
    let TICK = tick();
    if window <= TICK {
        return planned;
    }
    usize::try_from((planned as u128 * TICK.as_nanos()).div_ceil(window.as_nanos()))
        .unwrap_or(planned)
        .max(1)
}

fn step(job: &mut Active, now: Instant, gso: &AtomicBool, limits: GsoLimits, stats: &SmoothStats) {
    if now >= job.job.give_up || job.job.planned == usize::MAX || now < job.start {
        return;
    }
    if job.next >= job.job.wires.len() {
        job.repair_pending();
    }
    let due = due(
        job.job.planned.max(job.job.wires.len()),
        now.saturating_duration_since(job.start),
        job.job.window,
    );
    // At most two ticks' slices a tick: what fell behind (repair computed
    // after its slots came due, a full socket) catches up at twice the
    // part's rate, not in one burst.
    let slice = due_slice(job.job.planned.max(job.job.wires.len()), job.job.window);
    let cap = if job.behind { usize::MAX } else { job.next + 2 * slice };
    let end = due.min(job.job.wires.len()).min(cap);
    if end <= job.next {
        return;
    }
    let messages: Vec<Outbound<'_>> = job.job.wires[job.next..end]
        .iter()
        .map(|wire| Outbound::connected(wire))
        .collect();
    let outcome = udp_batch::try_send_gso_or_plain(&job.job.socket, &messages, limits, gso);
    drop(messages);
    if let Some(error) = &outcome.turned_off {
        tracing::warn!(%error, "UDP GSO is unavailable: smoothed video symbols leave one datagram each");
    }
    if outcome.sent > 0 {
        let first = job.next;
        let wires = &job.job.wires[first..first + outcome.sent];
        let bytes: u64 = wires.iter().map(|wire| wire.len() as u64).sum();
        stats.datagrams.fetch_add(outcome.sent as u64, Ordering::Relaxed);
        stats.bytes.fetch_add(bytes, Ordering::Relaxed);
        stats
            .gso_messages
            .fetch_add(outcome.gso_messages as u64, Ordering::Relaxed);
        job.job.sink.sent(first, wires, outcome.gso_messages);
        job.next += outcome.sent;
        let sent_at = Instant::now();
        job.first_sent.get_or_insert(sent_at);
        job.last_sent = sent_at;
    }
    if outcome.would_block() {
        stats.would_block.fetch_add(1, Ordering::Relaxed);
    } else if let Some(error) = outcome.error {
        let left = job.job.wires.len() - job.next;
        stats.failed.fetch_add(left as u64, Ordering::Relaxed);
        job.next = job.job.wires.len();
        job.job.repair = None;
        job.job.sink.finished(JobEnd::Failed { left, error });
        job.job.planned = usize::MAX;
    }
}

/// Whether `job` is over (its end told to its sink).
fn finish_if_done(job: &mut Active, stats: &SmoothStats) -> bool {
    if job.job.planned == usize::MAX {
        // Failed: already told.
        return true;
    }
    let pending = job.repair_pending();
    if !pending && job.next >= job.job.wires.len() {
        let spread = job
            .first_sent
            .map_or(0, |first| job.last_sent.duration_since(first).as_micros() as u64);
        stats.last_spread_us.store(spread, Ordering::Relaxed);
        record_max(&stats.max_spread_us, spread);
        stats.jobs_done.fetch_add(1, Ordering::Relaxed);
        job.job.sink.finished(JobEnd::Done);
        return true;
    }
    if Instant::now() >= job.job.give_up {
        let mut left = job.job.wires.len() - job.next;
        if pending {
            left += job.job.planned.saturating_sub(job.job.wires.len());
        }
        stats.expired.fetch_add(left as u64, Ordering::Relaxed);
        job.job.sink.finished(JobEnd::Expired { left });
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// The unit tests' numbers are worked out for a 250 µs tick.
    fn tick_250() {
        set_tick_us(250);
    }

    #[test]
    fn a_job_is_due_evenly_over_its_window_with_the_first_slice_at_once() {
        tick_250();
        let window = Duration::from_millis(40);
        assert_eq!(tick(), Duration::from_micros(250));
        assert_eq!(due(1_000, Duration::ZERO, window), 7);
        assert_eq!(due(1_000, Duration::from_millis(16), window), 407);
        assert_eq!(due(1_000, Duration::from_micros(39_500), window), 994);
        assert_eq!(due(1_000, Duration::from_micros(39_750), window), 1_000);
        assert_eq!(due(1_000, Duration::from_secs(1), window), 1_000);
        assert_eq!(due_slice(1_000, window), 7);
        // A window of a tick or less: everything at once.
        assert_eq!(due(77, Duration::ZERO, tick()), 77);
    }

    #[test]
    fn the_config_spreads_large_parts_only() {
        tick_250();
        assert!(SmoothConfig::new(0.0, 32).is_none());
        let config = SmoothConfig::new(0.8, 32).unwrap();
        assert!(!config.applies(32));
        assert!(config.applies(33));
        assert_eq!(
            config.window(Duration::from_micros(41_667)),
            Duration::from_micros(41_667).mul_f64(0.8)
        );
        assert_eq!(config.window(Duration::from_secs(5)), MAX_WINDOW);
        // A part larger than the stream's mean is stretched in proportion;
        // a smaller one is spread over 0.8 of its duration.
        let part = Duration::from_millis(40);
        // ...up to its duration less MAX_SLIDE and a tick (40 - 5.25 ms).
        assert_eq!(config.window_for(part, 2_000, 1_000.0), Duration::from_micros(34_750));
        assert_eq!(config.window_for(part, 1_050, 1_000.0), part.mul_f64(0.8).mul_f64(1.05));
        assert_eq!(config.window_for(part, 500, 1_000.0), part.mul_f64(0.8));
        let sizes = PartSizes::default();
        assert_eq!(sizes.observe(1, 1_600), 1_600.0);
        assert_eq!(sizes.observe(1, 0), 1_600.0);
        assert_eq!(sizes.observe(1, 0), 1_500.0);
    }

    #[derive(Default)]
    struct Record {
        sent: Vec<(Instant, usize, usize)>,
        end: Option<String>,
    }

    struct Sink(Arc<Mutex<Record>>);

    impl JobSink for Sink {
        fn sent(&mut self, first: usize, wires: &[Bytes], _gso: usize) {
            self.0
                .lock()
                .unwrap()
                .sent
                .push((Instant::now(), first, wires.len()));
        }
        fn finished(&mut self, end: JobEnd) {
            self.0.lock().unwrap().end = Some(format!("{end:?}"));
        }
    }

    /// A part of 600 datagrams over 30 ms leaves in slices of about 20 a
    /// millisecond, sources then repair (set after the sources began), and
    /// every datagram reaches the receiver once, in order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_large_part_leaves_in_millisecond_slices_with_its_repair_last() {
        tick_250();
        let receiver = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let _ = socket2::SockRef::from(&receiver).set_recv_buffer_size(8 << 20);
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket.connect(receiver.local_addr().unwrap()).await.unwrap();
        let smoother = Smoother::start(
            SmoothConfig::new(0.8, 32).unwrap(),
            Arc::new(AtomicBool::new(true)),
            GsoLimits::new(16, None),
        )
        .unwrap();
        let wires: Vec<Bytes> = (0..580_u32)
            .map(|index| Bytes::from([index.to_be_bytes().to_vec(), vec![7; 1_000]].concat()))
            .collect();
        let repair: RepairSlot = Arc::default();
        let record = Arc::new(Mutex::new(Record::default()));
        let started = Instant::now();
        smoother
            .submit(Job {
                socket: Arc::new(socket),
                wires,
                repair: Some(Arc::clone(&repair)),
                planned: 600,
                window: Duration::from_millis(30),
                give_up: Instant::now() + Duration::from_secs(5),
                sink: Box::new(Sink(Arc::clone(&record))),
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let _ = repair.set(
            (580..600_u32)
                .map(|index| Bytes::from([index.to_be_bytes().to_vec(), vec![9; 1_000]].concat()))
                .collect(),
        );
        receiver.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut buf = [0_u8; 2_048];
        for expected in 0..600_u32 {
            let len = receiver.recv(&mut buf).unwrap();
            assert_eq!(len, 1_004);
            assert_eq!(u32::from_be_bytes(buf[..4].try_into().unwrap()), expected);
        }
        let took = started.elapsed();
        tokio::time::sleep(Duration::from_millis(10)).await;
        let record = record.lock().unwrap();
        assert_eq!(record.end.as_deref(), Some("Done"));
        let total: usize = record.sent.iter().map(|sent| sent.2).sum();
        assert_eq!(total, 600);
        assert!(record.sent.len() >= 20, "{} slices", record.sent.len());
        let largest = record.sent.iter().map(|sent| sent.2).max().unwrap();
        assert!(largest <= 60, "a slice of {largest}");
        assert!(took >= Duration::from_millis(28), "{took:?}");
        assert!(took < Duration::from_millis(80), "{took:?}");
        let snapshot = smoother.stats().snapshot();
        assert_eq!((snapshot.datagrams, snapshot.jobs_done, snapshot.expired), (600, 1, 0));
    }

    /// A part whose deadline passes is dropped and counted, never sent late.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_is_unsent_at_the_deadline_is_dropped_and_counted() {
        tick_250();
        let receiver = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket.connect(receiver.local_addr().unwrap()).await.unwrap();
        let smoother = Smoother::start(
            SmoothConfig::new(0.8, 32).unwrap(),
            Arc::new(AtomicBool::new(false)),
            GsoLimits::new(1, None),
        )
        .unwrap();
        let record = Arc::new(Mutex::new(Record::default()));
        smoother
            .submit(Job {
                socket: Arc::new(socket),
                wires: (0..100).map(|_| Bytes::from(vec![1_u8; 100])).collect(),
                repair: None,
                planned: 100,
                window: Duration::from_millis(100),
                give_up: Instant::now() + Duration::from_millis(20),
                sink: Box::new(Sink(Arc::clone(&record))),
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        let record = record.lock().unwrap();
        let sent: usize = record.sent.iter().map(|sent| sent.2).sum();
        assert!((15..=30).contains(&sent), "{sent} sent before the deadline");
        assert_eq!(record.end.as_deref(), Some(format!("Expired {{ left: {} }}", 100 - sent).as_str()));
        assert_eq!(smoother.stats().snapshot().expired, (100 - sent) as u64);
    }

    /// A sender the host stops: a 3 ms stop slides the part (it ends about
    /// 3 ms later, no burst, nothing fell behind); a 12 ms stop is past
    /// MAX_SLIDE, so the part falls behind, what is due leaves at once and
    /// it still ends within its window plus a few ms; every datagram
    /// arrives once. Idle, the thread costs nothing (it waits on its queue).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stopped_sender_slides_then_falls_behind_and_costs_nothing_idle() {
        tick_250();
        let receiver = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let _ = socket2::SockRef::from(&receiver).set_recv_buffer_size(8 << 20);
        receiver.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        socket.connect(receiver.local_addr().unwrap()).await.unwrap();
        let smoother = Smoother::start(
            SmoothConfig::new(0.8, 32).unwrap(),
            Arc::new(AtomicBool::new(true)),
            GsoLimits::new(16, None),
        )
        .unwrap();
        let mut ends = Vec::new();
        for (stall_us, behind) in [(3_000_u64, 0_u64), (12_000, 1)] {
            let record = Arc::new(Mutex::new(Record::default()));
            let started = Instant::now();
            smoother
                .submit(Job {
                    socket: Arc::clone(&socket),
                    wires: (0..600_u32).map(|index| Bytes::from(index.to_be_bytes().to_vec())).collect(),
                    repair: None,
                    planned: 600,
                    window: Duration::from_millis(30),
                    give_up: Instant::now() + Duration::from_secs(5),
                    sink: Box::new(Sink(Arc::clone(&record))),
                })
                .unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            TEST_STALL_US.store(stall_us, Ordering::Relaxed);
            let mut buf = [0_u8; 64];
            for expected in 0..600_u32 {
                receiver.recv(&mut buf).unwrap();
                assert_eq!(u32::from_be_bytes(buf[..4].try_into().unwrap()), expected);
            }
            let end = record.lock().unwrap().sent.last().unwrap().0 - started;
            ends.push(end);
            let largest = record.lock().unwrap().sent.iter().map(|sent| sent.2).max().unwrap();
            let snapshot = smoother.stats().snapshot();
            assert_eq!(snapshot.fell_behind, behind, "{snapshot:?}");
            if behind == 0 {
                assert!(largest <= 2 * 5 + 1, "a slid part sent {largest} at once");
                assert!(end >= Duration::from_millis(31), "slid: ended at {end:?}");
            } else {
                assert!(largest > 2 * 5 + 1, "a part behind sends what is due at once");
            }
            assert!(end < Duration::from_millis(30 + 12), "ended at {end:?}");
        }
        // Idle: no wake, no CPU.
        let tid = smoother.stats().tid.load(Ordering::Relaxed);
        let cpu = || {
            std::fs::read_to_string(format!("/proc/self/task/{tid}/schedstat"))
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let before = cpu();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(cpu() - before < 200_000, "idle sender used {} ns", cpu() - before);
    }
}
