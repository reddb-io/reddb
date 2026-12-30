use std::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CpuTimes {
    total: u64,
    idle: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Occupancy {
    Measured(f64),
    NotSampled,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OccupancySample {
    pub cpu: Occupancy,
    pub ram: Occupancy,
}

#[derive(Debug, Default)]
pub struct OccupancySampler {
    prev_cpu: Mutex<Option<CpuTimes>>,
    latest: Mutex<Option<OccupancySample>>,
}

impl OccupancySampler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn sample(&self) -> OccupancySample {
        let sample = self.measure();
        *self
            .latest
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(sample);
        sample
    }

    pub fn latest(&self) -> OccupancySample {
        self.latest
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .unwrap_or_else(unsampled_baseline)
    }

    #[cfg(target_os = "linux")]
    fn measure(&self) -> OccupancySample {
        let ram = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|c| parse_meminfo_used_ratio(&c))
            .map(Occupancy::Measured)
            .unwrap_or(Occupancy::NotSampled);

        let current = std::fs::read_to_string("/proc/stat")
            .ok()
            .and_then(|c| parse_proc_stat_cpu(&c));

        let mut prev = self
            .prev_cpu
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let cpu = match (*prev, current) {
            (Some(p), Some(c)) => cpu_busy_ratio(p, c)
                .map(Occupancy::Measured)
                .unwrap_or(Occupancy::NotSampled),
            _ => Occupancy::NotSampled,
        };
        if let Some(c) = current {
            *prev = Some(c);
        }
        OccupancySample { cpu, ram }
    }

    #[cfg(not(target_os = "linux"))]
    fn measure(&self) -> OccupancySample {
        OccupancySample {
            cpu: Occupancy::Unsupported,
            ram: Occupancy::Unsupported,
        }
    }
}

#[cfg(target_os = "linux")]
fn unsampled_baseline() -> OccupancySample {
    OccupancySample {
        cpu: Occupancy::NotSampled,
        ram: Occupancy::NotSampled,
    }
}

#[cfg(not(target_os = "linux"))]
fn unsampled_baseline() -> OccupancySample {
    OccupancySample {
        cpu: Occupancy::Unsupported,
        ram: Occupancy::Unsupported,
    }
}

fn parse_proc_stat_cpu(contents: &str) -> Option<CpuTimes> {
    let line = contents.lines().next()?;
    let mut fields = line.split_whitespace();
    if fields.next()? != "cpu" {
        return None;
    }
    let vals: Vec<u64> = fields.filter_map(|v| v.parse::<u64>().ok()).collect();
    if vals.len() < 4 {
        return None;
    }
    let idle = vals[3] + vals.get(4).copied().unwrap_or(0);
    let total: u64 = vals.iter().sum();
    Some(CpuTimes { total, idle })
}

fn cpu_busy_ratio(prev: CpuTimes, current: CpuTimes) -> Option<f64> {
    let total_delta = current.total.checked_sub(prev.total)?;
    let idle_delta = current.idle.checked_sub(prev.idle)?;
    if total_delta == 0 {
        return None;
    }
    let busy = total_delta.saturating_sub(idle_delta);
    Some((busy as f64 / total_delta as f64).clamp(0.0, 1.0))
}

fn parse_meminfo_used_ratio(contents: &str) -> Option<f64> {
    let mut total: Option<u64> = None;
    let mut available: Option<u64> = None;
    for line in contents.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total = rest.split_whitespace().next().and_then(|v| v.parse().ok());
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            available = rest.split_whitespace().next().and_then(|v| v.parse().ok());
        }
    }
    let total = total?;
    let available = available?;
    if total == 0 {
        return None;
    }
    let used = total.saturating_sub(available);
    Some((used as f64 / total as f64).clamp(0.0, 1.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proc_stat_sums_total_and_idle() {
        let stat = "cpu  100 0 50 800 40 0 10 0 0 0\ncpu0 ...\n";
        let times = parse_proc_stat_cpu(stat).unwrap();
        assert_eq!(times.idle, 840);
        assert_eq!(times.total, 1000);
    }

    #[test]
    fn parse_proc_stat_rejects_malformed() {
        assert!(parse_proc_stat_cpu("").is_none());
        assert!(parse_proc_stat_cpu("notcpu 1 2 3 4\n").is_none());
        assert!(parse_proc_stat_cpu("cpu 1 2\n").is_none());
    }

    #[test]
    fn cpu_ratio_is_busy_over_total() {
        let prev = CpuTimes {
            total: 1000,
            idle: 840,
        };
        let current = CpuTimes {
            total: 2000,
            idle: 1090,
        };
        let ratio = cpu_busy_ratio(prev, current).unwrap();
        assert!((ratio - 0.75).abs() < 1e-9);
    }

    #[test]
    fn cpu_ratio_none_when_no_time_elapsed() {
        let t = CpuTimes {
            total: 1000,
            idle: 840,
        };
        assert_eq!(cpu_busy_ratio(t, t), None);
    }

    #[test]
    fn cpu_ratio_none_on_counter_reset() {
        let prev = CpuTimes {
            total: 2000,
            idle: 1000,
        };
        let current = CpuTimes {
            total: 1000,
            idle: 500,
        };
        assert_eq!(cpu_busy_ratio(prev, current), None);
    }

    #[test]
    fn cpu_ratio_clamps_to_unit_interval() {
        let prev = CpuTimes {
            total: 1000,
            idle: 500,
        };
        let current = CpuTimes {
            total: 1100,
            idle: 800,
        };
        let ratio = cpu_busy_ratio(prev, current).unwrap();
        assert!((0.0..=1.0).contains(&ratio));
    }

    #[test]
    fn meminfo_used_ratio_is_one_minus_available() {
        let meminfo = "MemTotal:       16000 kB\nMemFree:  1000 kB\nMemAvailable:    4000 kB\n";
        let ratio = parse_meminfo_used_ratio(meminfo).unwrap();
        assert!((ratio - 0.75).abs() < 1e-9);
    }

    #[test]
    fn meminfo_none_when_fields_missing() {
        assert!(parse_meminfo_used_ratio("MemTotal: 16000 kB\n").is_none());
        assert!(parse_meminfo_used_ratio("MemAvailable: 4000 kB\n").is_none());
        assert!(parse_meminfo_used_ratio("MemTotal: 0 kB\nMemAvailable: 0 kB\n").is_none());
    }

    #[test]
    fn first_sample_establishes_baseline_only() {
        let sampler = OccupancySampler::new();
        let first = sampler.sample();
        assert!(
            !matches!(first.cpu, Occupancy::Measured(_)),
            "first CPU sample must not be a measured value, got {:?}",
            first.cpu
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn second_sample_returns_measured_cpu_on_linux() {
        let sampler = OccupancySampler::new();
        let _ = sampler.sample();
        let mut acc: u64 = 0;
        for i in 0..2_000_000u64 {
            acc = acc.wrapping_add(i);
        }
        std::hint::black_box(acc);
        std::thread::sleep(std::time::Duration::from_millis(50));

        let second = sampler.sample();
        match second.cpu {
            Occupancy::Measured(ratio) => {
                assert!(
                    (0.0..=1.0).contains(&ratio),
                    "cpu ratio {ratio} must be in 0..=1"
                );
            }
            other => panic!("expected a measured CPU ratio on the second sample, got {other:?}"),
        }
        assert!(
            matches!(second.ram, Occupancy::Measured(r) if (0.0..=1.0).contains(&r)),
            "expected a measured RAM ratio on Linux, got {:?}",
            second.ram
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_baseline_is_not_sampled_before_first_sample() {
        let sampler = OccupancySampler::new();
        assert!(matches!(sampler.latest().cpu, Occupancy::NotSampled));
        assert!(matches!(sampler.latest().ram, Occupancy::NotSampled));
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn non_linux_is_unsupported() {
        let sampler = OccupancySampler::new();
        let sample = sampler.sample();
        assert!(matches!(sample.cpu, Occupancy::Unsupported));
        assert!(matches!(sample.ram, Occupancy::Unsupported));
        assert!(matches!(sampler.latest().cpu, Occupancy::Unsupported));
    }
}
