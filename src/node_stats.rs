//! Unified per-node host, network, UDP kernel, process, disk, and NETINT Quadra VPU
//! stats sampler for `GET /api/node/stats` (`schema: "wavey.node-stats.v1"`) and `/metrics`.
//!
//! Host stats sample every 1s from Linux `/proc` + `statvfs`; NETINT Quadra VPU hardware
//! telemetry samples every 2s via `ni_rsrc_mon -n 1` when `ni_rsrc_mon` is installed, so
//! HTTP stats reads are instant, lock-free, and never block ingest or transcode pipelines.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const NODE_STATS_SCHEMA: &str = "wavey.node-stats.v1";

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct HostCpuStats {
    pub cores: usize,
    pub total_pct: f64,
    pub user_pct: f64,
    pub system_pct: f64,
    pub iowait_pct: f64,
    pub softirq_pct: f64,
    pub load_1m: f64,
    pub load_5m: f64,
    pub load_15m: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct HostMemoryStats {
    pub total_bytes: u64,
    pub available_bytes: u64,
    pub used_bytes: u64,
    pub used_pct: f64,
    pub swap_total_bytes: u64,
    pub swap_used_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ProcessStats {
    pub pid: u32,
    pub cpu_pct: f64,
    pub rss_bytes: u64,
    pub threads: u64,
    pub open_fds: u64,
    pub fd_limit: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct NetworkInterfaceStats {
    pub name: String,
    pub rx_bps: u64,
    pub tx_bps: u64,
    pub rx_pps: u64,
    pub tx_pps: u64,
    pub rx_bytes_total: u64,
    pub tx_bytes_total: u64,
    pub rx_drops_total: u64,
    pub tx_drops_total: u64,
    pub rx_errors_total: u64,
    pub tx_errors_total: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct HostNetworkStats {
    pub rx_bps: u64,
    pub tx_bps: u64,
    pub rx_pps: u64,
    pub tx_pps: u64,
    pub rx_bytes_total: u64,
    pub tx_bytes_total: u64,
    pub rx_drops_total: u64,
    pub tx_drops_total: u64,
    pub rx_errors_total: u64,
    pub tx_errors_total: u64,
    pub interfaces: Vec<NetworkInterfaceStats>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct KernelUdpStats {
    pub in_datagrams: u64,
    pub out_datagrams: u64,
    pub in_errors: u64,
    pub no_ports: u64,
    pub rcvbuf_errors: u64,
    pub sndbuf_errors: u64,
    pub softnet_dropped: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct HostDiskStats {
    pub root_total_bytes: u64,
    pub root_available_bytes: u64,
    pub root_used_pct: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct HostStatsSnapshot {
    pub sampled_unix_ms: u64,
    pub cpu: HostCpuStats,
    pub memory: HostMemoryStats,
    pub process: ProcessStats,
    pub network: HostNetworkStats,
    pub udp: KernelUdpStats,
    pub disk: HostDiskStats,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct NetintVpuStats {
    pub present: bool,
    pub device: String,
    pub serial: String,
    pub firmware: String,
    pub temp_c: u32,
    pub power_mw: u32,
    pub decoder_load_pct: u32,
    pub decoder_instances: u32,
    pub encoder_load_pct: u32,
    pub encoder_instances: u32,
    pub scaler_load_pct: u32,
    pub scaler_instances: u32,
    pub ai_load_pct: u32,
    pub ai_instances: u32,
    pub mem_pct: u32,
    pub share_mem_pct: u32,
    pub sampled_unix_ms: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct RawCpuTicks {
    user: u64,
    nice: u64,
    system: u64,
    idle: u64,
    iowait: u64,
    irq: u64,
    softirq: u64,
    steal: u64,
}

impl RawCpuTicks {
    fn total(self) -> u64 {
        self.user
            .saturating_add(self.nice)
            .saturating_add(self.system)
            .saturating_add(self.idle)
            .saturating_add(self.iowait)
            .saturating_add(self.irq)
            .saturating_add(self.softirq)
            .saturating_add(self.steal)
    }

    fn busy(self) -> u64 {
        self.total()
            .saturating_sub(self.idle)
            .saturating_sub(self.iowait)
    }
}

#[derive(Debug, Clone, Default)]
struct RawNetDev {
    rx_bytes: u64,
    rx_packets: u64,
    rx_errors: u64,
    rx_drops: u64,
    tx_bytes: u64,
    tx_packets: u64,
    tx_errors: u64,
    tx_drops: u64,
}

struct SamplerState {
    prev_cpu: Option<RawCpuTicks>,
    prev_proc_ticks: Option<u64>,
    prev_net: HashMap<String, RawNetDev>,
    prev_at: Option<Instant>,
}

pub struct HostStatsSampler {
    latest: Arc<RwLock<HostStatsSnapshot>>,
    latest_vpu: Arc<RwLock<Option<NetintVpuStats>>>,
    started_at: Instant,
    hostname: String,
}

impl HostStatsSampler {
    pub fn spawn() -> Arc<Self> {
        let mut state = SamplerState {
            prev_cpu: None,
            prev_proc_ticks: None,
            prev_net: HashMap::new(),
            prev_at: None,
        };
        let initial = sample_once(&mut state);
        let latest = Arc::new(RwLock::new(initial));
        let latest_vpu = Arc::new(RwLock::new(None));
        let bg = Arc::clone(&latest);
        let bg_vpu = Arc::clone(&latest_vpu);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(1));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                interval.tick().await;
                loop {
                    interval.tick().await;
                    let snap = sample_once(&mut state);
                    if let Ok(mut guard) = bg.write() {
                        *guard = snap;
                    }
                }
            });
            // Spawn background NETINT Quadra VPU monitor only when `ni_rsrc_mon` binary is present
            if let Some(mon_bin) = find_ni_rsrc_mon() {
                handle.spawn(async move {
                    let mut interval = tokio::time::interval(Duration::from_secs(2));
                    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop {
                        interval.tick().await;
                        if let Some(vpu) = sample_vpu_once(&mon_bin).await {
                            if let Ok(mut guard) = bg_vpu.write() {
                                *guard = Some(vpu);
                            }
                        }
                    }
                });
            }
        }
        Arc::new(Self {
            latest,
            latest_vpu,
            started_at: Instant::now(),
            hostname: read_hostname(),
        })
    }

    pub fn snapshot(&self) -> HostStatsSnapshot {
        self.latest.read().map(|g| g.clone()).unwrap_or_default()
    }

    pub fn vpu_snapshot(&self) -> Option<NetintVpuStats> {
        self.latest_vpu.read().ok().and_then(|g| g.clone())
    }

    pub fn uptime_s(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn hostname(&self) -> &str {
        &self.hostname
    }

    pub fn prometheus_metrics(&self, service_prefix: &str) -> String {
        let s = self.snapshot();
        let mut out = format!(
            "# HELP {p}_host_cpu_pct Total host CPU utilization percentage (0..100).\n\
             # TYPE {p}_host_cpu_pct gauge\n\
             {p}_host_cpu_pct {cpu_tot:.2}\n\
             {p}_host_cpu_cores {cores}\n\
             {p}_host_load_1m {l1:.2}\n\
             {p}_host_mem_total_bytes {mtot}\n\
             {p}_host_mem_used_bytes {mused}\n\
             {p}_host_mem_available_bytes {mavail}\n\
             {p}_host_net_rx_bps {rx_bps}\n\
             {p}_host_net_tx_bps {tx_bps}\n\
             {p}_host_net_rx_pps {rx_pps}\n\
             {p}_host_net_tx_pps {tx_pps}\n\
             {p}_host_net_rx_drops_total {rx_drops}\n\
             {p}_host_net_tx_drops_total {tx_drops}\n\
             {p}_host_udp_in_errors_total {udp_in_err}\n\
             {p}_host_udp_rcvbuf_errors_total {udp_rcvbuf}\n\
             {p}_host_udp_sndbuf_errors_total {udp_sndbuf}\n\
             {p}_host_udp_softnet_dropped_total {softnet}\n\
             {p}_process_cpu_pct {pcpu:.2}\n\
             {p}_process_rss_bytes {prss}\n\
             {p}_process_threads {pthreads}\n\
             {p}_process_open_fds {pfds}\n\
             {p}_disk_root_used_pct {dused:.2}\n",
            p = service_prefix,
            cpu_tot = s.cpu.total_pct,
            cores = s.cpu.cores,
            l1 = s.cpu.load_1m,
            mtot = s.memory.total_bytes,
            mused = s.memory.used_bytes,
            mavail = s.memory.available_bytes,
            rx_bps = s.network.rx_bps,
            tx_bps = s.network.tx_bps,
            rx_pps = s.network.rx_pps,
            tx_pps = s.network.tx_pps,
            rx_drops = s.network.rx_drops_total,
            tx_drops = s.network.tx_drops_total,
            udp_in_err = s.udp.in_errors,
            udp_rcvbuf = s.udp.rcvbuf_errors,
            udp_sndbuf = s.udp.sndbuf_errors,
            softnet = s.udp.softnet_dropped,
            pcpu = s.process.cpu_pct,
            prss = s.process.rss_bytes,
            pthreads = s.process.threads,
            pfds = s.process.open_fds,
            dused = s.disk.root_used_pct,
        );
        if let Some(vpu) = self.vpu_snapshot() {
            out.push_str(&format!(
                "# HELP {p}_vpu_temp_celsius NETINT Quadra VPU temperature in Celsius.\n\
                 # TYPE {p}_vpu_temp_celsius gauge\n\
                 {p}_vpu_temp_celsius {temp}\n\
                 {p}_vpu_power_mw {pwr}\n\
                 {p}_vpu_decoder_load_pct {dload}\n\
                 {p}_vpu_decoder_instances {dinst}\n\
                 {p}_vpu_encoder_load_pct {eload}\n\
                 {p}_vpu_encoder_instances {einst}\n\
                 {p}_vpu_scaler_load_pct {sload}\n\
                 {p}_vpu_scaler_instances {sinst}\n\
                 {p}_vpu_mem_pct {vmem}\n",
                p = service_prefix,
                temp = vpu.temp_c,
                pwr = vpu.power_mw,
                dload = vpu.decoder_load_pct,
                dinst = vpu.decoder_instances,
                eload = vpu.encoder_load_pct,
                einst = vpu.encoder_instances,
                sload = vpu.scaler_load_pct,
                sinst = vpu.scaler_instances,
                vmem = vpu.mem_pct,
            ));
        }
        out
    }
}

fn find_ni_rsrc_mon() -> Option<String> {
    for candidate in ["/usr/local/bin/ni_rsrc_mon", "/usr/bin/ni_rsrc_mon"] {
        if std::path::Path::new(candidate).exists() {
            return Some(candidate.to_string());
        }
    }
    None
}

async fn sample_vpu_once(bin: &str) -> Option<NetintVpuStats> {
    // `ni_rsrc_mon -n 1` prints a snapshot every second and runs indefinitely until stopped;
    // kill it cleanly after ~1.3s to grab the latest frame.
    let mut child = tokio::process::Command::new(bin)
        .args(["-n", "1"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let mut buf = Vec::with_capacity(4096);
    let _ = tokio::time::timeout(Duration::from_millis(1400), async {
        use tokio::io::AsyncReadExt;
        let mut chunk = [0u8; 1024];
        while let Ok(n) = stdout.read(&mut chunk).await {
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.len() >= 2048 || buf.windows(8).any(|w| w == b"Num AIs:") && buf.len() > 600 {
                break;
            }
        }
    })
    .await;
    let _ = child.kill().await;
    let _ = child.wait().await;
    let text = String::from_utf8_lossy(&buf);
    parse_ni_rsrc_mon_output(&text, now_unix_ms())
}

pub fn parse_ni_rsrc_mon_output(raw: &str, sampled_unix_ms: u64) -> Option<NetintVpuStats> {
    let mut vpu = NetintVpuStats {
        present: false,
        sampled_unix_ms,
        ..Default::default()
    };
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Section {
        None,
        Card,
        Decoder,
        Encoder,
        Scaler,
        Ai,
    }
    let mut section = Section::None;
    for raw_line in raw.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('*') {
            continue;
        }
        if line.starts_with("INDEX") && line.contains("TEMP") && line.contains("POWER") {
            section = Section::Card;
            continue;
        }
        if line.starts_with("Num decoders:") {
            section = Section::Decoder;
            continue;
        }
        if line.starts_with("Num encoders:") {
            section = Section::Encoder;
            continue;
        }
        if line.starts_with("Num scalers:") {
            section = Section::Scaler;
            continue;
        }
        if line.starts_with("Num AIs:") {
            section = Section::Ai;
            continue;
        }
        if line.starts_with("INDEX") {
            continue;
        }
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.is_empty() || cols[0].parse::<u32>().is_err() {
            continue;
        }
        match section {
            Section::Card if cols.len() >= 6 => {
                vpu.present = true;
                vpu.temp_c = cols[1].parse().unwrap_or(0);
                vpu.power_mw = cols[2].trim_end_matches("mW").parse().unwrap_or(0);
                vpu.firmware = cols[4].to_string();
                vpu.serial = cols[5].to_string();
            }
            Section::Decoder if cols.len() >= 8 => {
                vpu.present = true;
                vpu.decoder_load_pct = cols[1].parse().unwrap_or(0);
                vpu.decoder_instances = cols[3].parse().unwrap_or(0);
                vpu.mem_pct = cols[4].parse().unwrap_or(vpu.mem_pct);
                vpu.share_mem_pct = cols[5].parse().unwrap_or(vpu.share_mem_pct);
                vpu.device = cols[7].to_string();
            }
            Section::Encoder if cols.len() >= 8 => {
                vpu.present = true;
                vpu.encoder_load_pct = cols[1].parse().unwrap_or(0);
                vpu.encoder_instances = cols[3].parse().unwrap_or(0);
                vpu.mem_pct = cols[4].parse().unwrap_or(vpu.mem_pct);
                vpu.share_mem_pct = cols[5].parse().unwrap_or(vpu.share_mem_pct);
                if vpu.device.is_empty() {
                    vpu.device = cols[7].to_string();
                }
            }
            Section::Scaler if cols.len() >= 8 => {
                vpu.present = true;
                vpu.scaler_load_pct = cols[1].parse().unwrap_or(0);
                vpu.scaler_instances = cols[3].parse().unwrap_or(0);
            }
            Section::Ai if cols.len() >= 4 => {
                vpu.present = true;
                vpu.ai_load_pct = cols[1].parse().unwrap_or(0);
                vpu.ai_instances = cols[3].parse().unwrap_or(0);
            }
            _ => {}
        }
    }
    vpu.present.then_some(vpu)
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn read_hostname() -> String {
    if let Ok(raw) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    if let Ok(raw) = std::fs::read_to_string("/etc/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_string())
}

fn sample_once(state: &mut SamplerState) -> HostStatsSnapshot {
    let now = Instant::now();
    let dt_s = state
        .prev_at
        .map(|prev| now.saturating_duration_since(prev).as_secs_f64())
        .filter(|&d| d > 0.05);
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    let mut cpu = HostCpuStats {
        cores,
        ..Default::default()
    };
    if let Ok(raw) = std::fs::read_to_string("/proc/stat") {
        if let Some(cur) = parse_proc_stat(&raw) {
            if let Some(prev) = state.prev_cpu {
                let d_tot = cur.total().saturating_sub(prev.total()) as f64;
                if d_tot > 0.0 {
                    cpu.total_pct =
                        round2((cur.busy().saturating_sub(prev.busy()) as f64) * 100.0 / d_tot);
                    cpu.user_pct = round2(
                        ((cur.user.saturating_sub(prev.user) + cur.nice.saturating_sub(prev.nice))
                            as f64)
                            * 100.0
                            / d_tot,
                    );
                    cpu.system_pct =
                        round2((cur.system.saturating_sub(prev.system) as f64) * 100.0 / d_tot);
                    cpu.iowait_pct =
                        round2((cur.iowait.saturating_sub(prev.iowait) as f64) * 100.0 / d_tot);
                    cpu.softirq_pct = round2(
                        ((cur.softirq.saturating_sub(prev.softirq)
                            + cur.irq.saturating_sub(prev.irq)) as f64)
                            * 100.0
                            / d_tot,
                    );
                }
            }
            state.prev_cpu = Some(cur);
        }
    }
    if let Ok(raw) = std::fs::read_to_string("/proc/loadavg") {
        let mut parts = raw.split_whitespace();
        cpu.load_1m = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0.0);
        cpu.load_5m = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0.0);
        cpu.load_15m = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0.0);
    }

    let memory = std::fs::read_to_string("/proc/meminfo")
        .map(|raw| parse_proc_meminfo(&raw))
        .unwrap_or_default();

    let mut process = ProcessStats {
        pid: std::process::id(),
        ..Default::default()
    };
    if let Ok(raw) = std::fs::read_to_string("/proc/self/stat") {
        if let Some((proc_ticks, threads)) = parse_proc_self_stat(&raw) {
            process.threads = threads;
            if let (Some(prev_ticks), Some(dt)) = (state.prev_proc_ticks, dt_s) {
                let clk = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
                let d_ticks = proc_ticks.saturating_sub(prev_ticks) as f64;
                process.cpu_pct = round2((d_ticks / clk) * 100.0 / dt);
            }
            state.prev_proc_ticks = Some(proc_ticks);
        }
    }
    if let Ok(raw) = std::fs::read_to_string("/proc/self/status") {
        for line in raw.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(kb) = rest.split_whitespace().next().and_then(|v| v.parse::<u64>().ok())
                {
                    process.rss_bytes = kb.saturating_mul(1024);
                }
            } else if let Some(rest) = line.strip_prefix("Threads:") {
                if let Some(t) = rest.split_whitespace().next().and_then(|v| v.parse::<u64>().ok())
                {
                    process.threads = t;
                }
            }
        }
    }
    if let Ok(entries) = std::fs::read_dir("/proc/self/fd") {
        process.open_fds = entries.count() as u64;
    }
    if let Ok(raw) = std::fs::read_to_string("/proc/self/limits") {
        for line in raw.lines() {
            if line.starts_with("Max open files") {
                if let Some(soft) = line
                    .strip_prefix("Max open files")
                    .and_then(|s| s.split_whitespace().next())
                    .and_then(|v| v.parse::<u64>().ok())
                {
                    process.fd_limit = soft;
                }
            }
        }
    }

    let mut network = HostNetworkStats::default();
    if let Ok(raw) = std::fs::read_to_string("/proc/net/dev") {
        let cur_map = parse_proc_net_dev(&raw);
        let mut names: Vec<String> = cur_map.keys().cloned().collect();
        names.sort();
        for name in names {
            let cur = &cur_map[&name];
            let (rx_bps, tx_bps, rx_pps, tx_pps) = match (state.prev_net.get(&name), dt_s) {
                (Some(prev), Some(dt)) => (
                    ((cur.rx_bytes.saturating_sub(prev.rx_bytes) as f64) * 8.0 / dt) as u64,
                    ((cur.tx_bytes.saturating_sub(prev.tx_bytes) as f64) * 8.0 / dt) as u64,
                    ((cur.rx_packets.saturating_sub(prev.rx_packets) as f64) / dt) as u64,
                    ((cur.tx_packets.saturating_sub(prev.tx_packets) as f64) / dt) as u64,
                ),
                _ => (0, 0, 0, 0),
            };
            if name != "lo" {
                network.rx_bps = network.rx_bps.saturating_add(rx_bps);
                network.tx_bps = network.tx_bps.saturating_add(tx_bps);
                network.rx_pps = network.rx_pps.saturating_add(rx_pps);
                network.tx_pps = network.tx_pps.saturating_add(tx_pps);
                network.rx_bytes_total = network.rx_bytes_total.saturating_add(cur.rx_bytes);
                network.tx_bytes_total = network.tx_bytes_total.saturating_add(cur.tx_bytes);
                network.rx_drops_total = network.rx_drops_total.saturating_add(cur.rx_drops);
                network.tx_drops_total = network.tx_drops_total.saturating_add(cur.tx_drops);
                network.rx_errors_total = network.rx_errors_total.saturating_add(cur.rx_errors);
                network.tx_errors_total = network.tx_errors_total.saturating_add(cur.tx_errors);
            }
            network.interfaces.push(NetworkInterfaceStats {
                name,
                rx_bps,
                tx_bps,
                rx_pps,
                tx_pps,
                rx_bytes_total: cur.rx_bytes,
                tx_bytes_total: cur.tx_bytes,
                rx_drops_total: cur.rx_drops,
                tx_drops_total: cur.tx_drops,
                rx_errors_total: cur.rx_errors,
                tx_errors_total: cur.tx_errors,
            });
        }
        state.prev_net = cur_map;
    }

    let mut udp = std::fs::read_to_string("/proc/net/snmp")
        .map(|raw| parse_proc_net_snmp_udp(&raw))
        .unwrap_or_default();
    if let Ok(raw) = std::fs::read_to_string("/proc/net/softnet_stat") {
        udp.softnet_dropped = parse_softnet_dropped(&raw);
    }

    let disk = sample_root_disk();

    state.prev_at = Some(now);
    HostStatsSnapshot {
        sampled_unix_ms: now_unix_ms(),
        cpu,
        memory,
        process,
        network,
        udp,
        disk,
    }
}

fn parse_proc_stat(raw: &str) -> Option<RawCpuTicks> {
    let line = raw.lines().find(|l| l.starts_with("cpu "))?;
    let nums: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|v| v.parse().ok())
        .collect();
    if nums.len() < 4 {
        return None;
    }
    Some(RawCpuTicks {
        user: nums[0],
        nice: nums[1],
        system: nums[2],
        idle: nums[3],
        iowait: *nums.get(4).unwrap_or(&0),
        irq: *nums.get(5).unwrap_or(&0),
        softirq: *nums.get(6).unwrap_or(&0),
        steal: *nums.get(7).unwrap_or(&0),
    })
}

fn parse_proc_meminfo(raw: &str) -> HostMemoryStats {
    let mut total_kb = 0u64;
    let mut avail_kb = 0u64;
    let mut swap_total_kb = 0u64;
    let mut swap_free_kb = 0u64;
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else { continue };
        let Some(val) = parts.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "MemTotal:" => total_kb = val,
            "MemAvailable:" => avail_kb = val,
            "SwapTotal:" => swap_total_kb = val,
            "SwapFree:" => swap_free_kb = val,
            _ => {}
        }
    }
    let total_bytes = total_kb.saturating_mul(1024);
    let available_bytes = avail_kb.saturating_mul(1024);
    let used_bytes = total_bytes.saturating_sub(available_bytes);
    let used_pct = if total_bytes > 0 {
        round2((used_bytes as f64) * 100.0 / (total_bytes as f64))
    } else {
        0.0
    };
    let swap_total_bytes = swap_total_kb.saturating_mul(1024);
    let swap_used_bytes = swap_total_bytes.saturating_sub(swap_free_kb.saturating_mul(1024));
    HostMemoryStats {
        total_bytes,
        available_bytes,
        used_bytes,
        used_pct,
        swap_total_bytes,
        swap_used_bytes,
    }
}

fn parse_proc_self_stat(raw: &str) -> Option<(u64, u64)> {
    let rparen = raw.rfind(')')?;
    let fields: Vec<&str> = raw[rparen + 1..].split_whitespace().collect();
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    let threads: u64 = fields.get(17).and_then(|v| v.parse().ok()).unwrap_or(1);
    Some((utime.saturating_add(stime), threads))
}

fn parse_proc_net_dev(raw: &str) -> HashMap<String, RawNetDev> {
    let mut out = HashMap::new();
    for line in raw.lines().skip(2) {
        let Some((iface_raw, rest)) = line.split_once(':') else {
            continue;
        };
        let iface = iface_raw.trim().to_string();
        let nums: Vec<u64> = rest
            .split_whitespace()
            .filter_map(|v| v.parse().ok())
            .collect();
        if nums.len() < 12 {
            continue;
        }
        out.insert(
            iface,
            RawNetDev {
                rx_bytes: nums[0],
                rx_packets: nums[1],
                rx_errors: nums[2],
                rx_drops: nums[3],
                tx_bytes: nums[8],
                tx_packets: nums[9],
                tx_errors: nums[10],
                tx_drops: nums[11],
            },
        );
    }
    out
}

fn parse_proc_net_snmp_udp(raw: &str) -> KernelUdpStats {
    let mut out = KernelUdpStats::default();
    let lines: Vec<&str> = raw.lines().collect();
    for pair in lines.windows(2) {
        if let (Some(hdr), Some(vals)) = (pair[0].strip_prefix("Udp:"), pair[1].strip_prefix("Udp:"))
        {
            let keys: Vec<&str> = hdr.split_whitespace().collect();
            let nums: Vec<u64> = vals
                .split_whitespace()
                .filter_map(|v| v.parse().ok())
                .collect();
            if keys.len() == nums.len() && !keys.is_empty() {
                for (k, v) in keys.into_iter().zip(nums.into_iter()) {
                    match k {
                        "InDatagrams" => out.in_datagrams = v,
                        "NoPorts" => out.no_ports = v,
                        "InErrors" => out.in_errors = v,
                        "OutDatagrams" => out.out_datagrams = v,
                        "RcvbufErrors" => out.rcvbuf_errors = v,
                        "SndbufErrors" => out.sndbuf_errors = v,
                        _ => {}
                    }
                }
                break;
            }
        }
    }
    out
}

fn parse_softnet_dropped(raw: &str) -> u64 {
    raw.lines()
        .filter_map(|l| l.split_whitespace().nth(1))
        .filter_map(|hex| u64::from_str_radix(hex, 16).ok())
        .sum()
}

fn sample_root_disk() -> HostDiskStats {
    let path = std::ffi::CString::new("/").ok();
    let Some(cpath) = path else {
        return HostDiskStats::default();
    };
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(cpath.as_ptr(), &mut stat) };
    if rc != 0 {
        return HostDiskStats::default();
    }
    let frsize = if stat.f_frsize > 0 {
        stat.f_frsize as u64
    } else {
        stat.f_bsize as u64
    };
    let total = (stat.f_blocks as u64).saturating_mul(frsize);
    let avail = (stat.f_bavail as u64).saturating_mul(frsize);
    let used = total.saturating_sub(avail);
    let used_pct = if total > 0 {
        round2((used as f64) * 100.0 / (total as f64))
    } else {
        0.0
    };
    HostDiskStats {
        root_total_bytes: total,
        root_available_bytes: avail,
        root_used_pct: used_pct,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_real_netint_quadra_ni_rsrc_mon_output() {
        let sample = "\
**************************************************
Sun Dec  6 11:33:38 2026 up 00:00:00 v5906tFr1
INDEX    TEMP     POWER    FLAVOR   FR       SN                   
0        33       5834mW   D        5506sQr2 Q1UA4FA11CC127-0451 
Num decoders: 1
INDEX LOAD MODEL_LOAD INST MEM  SHARE_MEM P2P_MEM DEVICE        
0     1    2          1    1    3         0       /dev/nvme0n1  
Num encoders: 1
INDEX LOAD MODEL_LOAD INST MEM  SHARE_MEM P2P_MEM DEVICE        
0     4    4          5    1    3         0       /dev/nvme0n1  
Num scalers: 1
INDEX LOAD MODEL_LOAD INST MEM  SHARE_MEM P2P_MEM DEVICE        
0     1    0          5    0    3         0       /dev/nvme0n1  
Num AIs: 1
INDEX LOAD MODEL_LOAD INST MEM  SHARE_MEM P2P_MEM DEVICE        
0     0    0          0    0    3         0       /dev/nvme0n1  
";
        let vpu = parse_ni_rsrc_mon_output(sample, 1_700_000_000_000).expect("parsed quadra");
        assert!(vpu.present);
        assert_eq!(vpu.device, "/dev/nvme0n1");
        assert_eq!(vpu.serial, "Q1UA4FA11CC127-0451");
        assert_eq!(vpu.firmware, "5506sQr2");
        assert_eq!(vpu.temp_c, 33);
        assert_eq!(vpu.power_mw, 5834);
        assert_eq!(vpu.decoder_load_pct, 1);
        assert_eq!(vpu.decoder_instances, 1);
        assert_eq!(vpu.encoder_load_pct, 4);
        assert_eq!(vpu.encoder_instances, 5);
        assert_eq!(vpu.scaler_load_pct, 1);
        assert_eq!(vpu.scaler_instances, 5);
        assert_eq!(vpu.mem_pct, 1);
        assert_eq!(vpu.share_mem_pct, 3);
    }
}
