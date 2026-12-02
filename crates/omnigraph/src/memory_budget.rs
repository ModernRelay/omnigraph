//! What one load may use of the host's memory when nothing says otherwise.
//!
//! `query_memory_bytes` (150 MiB) is one read query's pool. A load statement
//! also tracks its memory against it, and a load is a different shape of work:
//! a 100,000-node CSV of 27 MB tracks 222 MB (the admission is accurate: the
//! process peaked at 494 MiB resident), so the fixed default refused an
//! ordinary first load. A load's default allowance is derived from the memory
//! the process can actually use instead, and any explicit setting (environment,
//! file or request) still wins, so an operator who lowers it is believed.

/// The setting's own default: the floor of every derived value.
pub const FLOOR_BYTES: u64 = 150 * 1024 * 1024;

/// The most a derived load allowance reaches, whatever the host holds.
pub const CEILING_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// The share of usable memory one load may track: a host runs other work and
/// other loads, so one load claims an eighth.
pub const SHARE_DIVISOR: u64 = 8;

/// The memory this process can use: the container limit when there is one,
/// else what the host reports available, and the smaller of the two when both
/// exist. `None` where the host does not say (a platform without `/proc`).
pub fn usable_memory_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let meminfo = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|text| parse_meminfo_available(&text));
        let limit = cgroup_limit_bytes();
        match (meminfo, limit) {
            (Some(available), Some(limit)) => Some(available.min(limit)),
            (one, other) => one.or(other),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// `MemAvailable` of `/proc/meminfo`, in bytes.
pub fn parse_meminfo_available(text: &str) -> Option<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))
        .and_then(|rest| rest.trim().strip_suffix("kB"))
        .and_then(|kilobytes| kilobytes.trim().parse::<u64>().ok())
        .map(|kilobytes| kilobytes.saturating_mul(1024))
}

#[cfg(target_os = "linux")]
fn cgroup_limit_bytes() -> Option<u64> {
    // Values at or above this are the kernel's "no limit" (v1 reports a page
    // count near 2^63; v2 reports the word `max`).
    const UNLIMITED: u64 = 1 << 60;
    [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ]
    .iter()
    .filter_map(|path| std::fs::read_to_string(path).ok())
    .filter_map(|text| text.trim().parse::<u64>().ok())
    .find(|limit| *limit < UNLIMITED)
}

/// A load's allowance on a host with `usable` bytes of memory: an eighth,
/// within [`FLOOR_BYTES`] and [`CEILING_BYTES`]; the floor where the host does
/// not say.
pub fn derive_load_memory(usable: Option<u64>) -> u64 {
    usable
        .map(|usable| (usable / SHARE_DIVISOR).clamp(FLOOR_BYTES, CEILING_BYTES))
        .unwrap_or(FLOOR_BYTES)
}

/// The memory one load statement may track by default, on this host. Read once
/// per process: the answer does not drift under a running server.
pub fn default_load_memory() -> u64 {
    static DERIVED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *DERIVED.get_or_init(|| derive_load_memory(usable_memory_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    #[test]
    fn a_load_takes_an_eighth_of_the_usable_memory_within_its_bounds() {
        assert_eq!(derive_load_memory(None), FLOOR_BYTES);
        assert_eq!(derive_load_memory(Some(512 * MIB)), FLOOR_BYTES);
        assert_eq!(derive_load_memory(Some(16 * GIB)), 2 * GIB);
        assert_eq!(derive_load_memory(Some(512 * GIB)), CEILING_BYTES);
        // The 100,000-node CSV that tracked 222 MB is admitted on any host with
        // 2 GiB or more, and not by the old fixed allowance.
        assert!(derive_load_memory(Some(2 * GIB)) >= 222_000_000);
        const { assert!(FLOOR_BYTES < 222_000_000) };
    }

    #[test]
    fn meminfo_available_is_read_in_bytes() {
        let text = "MemTotal:       67108864 kB\nMemFree: 1 kB\nMemAvailable:   65446384 kB\n";
        assert_eq!(parse_meminfo_available(text), Some(65_446_384 * 1024));
        assert_eq!(parse_meminfo_available("MemTotal: 1 kB\n"), None);
    }
}
