// SPDX-License-Identifier: Apache-2.0
//! Process resources read on each scrape (USE: utilization and saturation of CPU, memory and
//! file descriptors). Linux only: `/proc/self`. Elsewhere the collector writes nothing.

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::registry::Unit;

/// `USER_HZ` is 100 on every Linux target this product builds for.
const CLOCK_TICKS_PER_SECOND: f64 = 100.0;

#[derive(Debug, Default)]
pub(crate) struct ProcessCollector;

impl ProcessCollector {
    pub(crate) fn new() -> Self {
        ProcessCollector
    }
}

/// What one scrape read. A field the platform did not give stays `None` and is not written.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Sample {
    pub(crate) cpu_seconds: Option<f64>,
    pub(crate) resident_bytes: Option<i64>,
    pub(crate) threads: Option<i64>,
    pub(crate) start_time_seconds: Option<f64>,
    pub(crate) open_fds: Option<i64>,
    pub(crate) max_fds: Option<i64>,
}

impl Collector for ProcessCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let sample = read();
        if let Some(value) = sample.cpu_seconds {
            let metric = ConstCounter::new(value);
            metric.encode(encoder.encode_descriptor(
                "process_cpu",
                "User and system CPU time spent by this process",
                Some(&Unit::Seconds),
                metric.metric_type(),
            )?)?;
        }
        let gauges: [(&str, &str, Option<Unit>, Option<i64>); 4] = [
            (
                "process_resident_memory",
                "Resident memory of this process",
                Some(Unit::Bytes),
                sample.resident_bytes,
            ),
            (
                "process_threads",
                "OS threads of this process",
                None,
                sample.threads,
            ),
            (
                "process_open_fds",
                "Open file descriptors of this process",
                None,
                sample.open_fds,
            ),
            (
                "process_max_fds",
                "File descriptor limit of this process",
                None,
                sample.max_fds,
            ),
        ];
        for (name, help, unit, value) in gauges {
            if let Some(value) = value {
                let metric = ConstGauge::new(value);
                metric.encode(encoder.encode_descriptor(
                    name,
                    help,
                    unit.as_ref(),
                    metric.metric_type(),
                )?)?;
            }
        }
        if let Some(value) = sample.start_time_seconds {
            let metric = ConstGauge::new(value);
            metric.encode(encoder.encode_descriptor(
                "process_start_time",
                "Start of this process, seconds since the Unix epoch",
                Some(&Unit::Seconds),
                metric.metric_type(),
            )?)?;
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn read() -> Sample {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let boot = std::fs::read_to_string("/proc/stat").unwrap_or_default();
    let limits = std::fs::read_to_string("/proc/self/limits").unwrap_or_default();
    let open_fds = std::fs::read_dir("/proc/self/fd")
        .ok()
        .map(|entries| entries.count() as i64);
    let mut sample = parse(&stat, &status, &boot, &limits);
    sample.open_fds = open_fds;
    sample
}

#[cfg(not(target_os = "linux"))]
fn read() -> Sample {
    Sample::default()
}

/// Parses the four `/proc` texts. Pure, so the field positions are tested without a process.
pub(crate) fn parse(stat: &str, status: &str, boot: &str, limits: &str) -> Sample {
    // Fields after the command name, which is in parentheses and may hold spaces.
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map(|(_, rest)| rest.split_whitespace().collect())
        .unwrap_or_default();
    // `fields[0]` is field 3 (state); field n is `fields[n - 3]`.
    let field = |n: usize| fields.get(n - 3).and_then(|v| v.parse::<f64>().ok());
    let cpu_seconds = match (field(14), field(15)) {
        (Some(user), Some(system)) => Some((user + system) / CLOCK_TICKS_PER_SECOND),
        _ => None,
    };
    let threads = field(20).map(|v| v as i64);
    let boot_time = boot
        .lines()
        .find_map(|line| line.strip_prefix("btime "))
        .and_then(|v| v.trim().parse::<f64>().ok());
    let start_time_seconds = match (boot_time, field(22)) {
        (Some(boot), Some(ticks)) => Some(boot + ticks / CLOCK_TICKS_PER_SECOND),
        _ => None,
    };
    let resident_bytes = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|kib| kib.parse::<i64>().ok())
        .map(|kib| kib * 1024);
    let max_fds = limits
        .lines()
        .find_map(|line| line.strip_prefix("Max open files"))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|soft| soft.parse::<i64>().ok());
    Sample {
        cpu_seconds,
        resident_bytes,
        threads,
        start_time_seconds,
        open_fds: None,
        max_fds,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_process_parse_reads_proc_fields() {
        let stat = "4242 (stair worker) S 1 4242 4242 0 -1 4194560 100 0 0 0 250 50 0 0 20 0 \
                    7 0 12345 1000000 300 18446744073709551615";
        let status = "Name:\tstair\nVmRSS:\t   2048 kB\nThreads:\t7\n";
        let boot = "cpu  1 2 3\nbtime 1700000000\n";
        let limits = "Limit Soft Limit Hard Limit Units\nMax open files 1024 4096 files\n";
        let sample = parse(stat, status, boot, limits);
        assert_eq!(sample.cpu_seconds, Some(3.0));
        assert_eq!(sample.threads, Some(7));
        assert_eq!(sample.resident_bytes, Some(2048 * 1024));
        let start = sample.start_time_seconds.unwrap();
        assert!((start - 1_700_000_123.45).abs() < 1e-3, "{start}");
        assert_eq!(sample.max_fds, Some(1024));
    }

    #[test]
    fn metrics_process_parse_tolerates_garbage() {
        assert_eq!(parse("", "", "", ""), Sample::default());
    }
}
