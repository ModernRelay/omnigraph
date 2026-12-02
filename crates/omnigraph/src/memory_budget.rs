//! What one load may use of the host's memory when nothing says otherwise.
//!
//! A load statement tracks its memory against its own allowance
//! (`load_memory_bytes`), and a load is a different shape of work from a read:
//! a 100,000-node CSV of 27 MB tracks 222 MB (the admission is accurate: the
//! process peaked at 494 MiB resident), so the fixed 150 MiB refused an
//! ordinary first load. The allowance is derived once, when the process starts
//! ([`with_host_defaults`], called by each door at start), from the memory the process can actually
//! use, and any explicit setting (environment, file or request) still wins, so
//! an operator who lowers it is believed.

/// The setting's own default: the floor of every derived value.
pub const FLOOR_BYTES: u64 = 150 * 1024 * 1024;

/// The most a derived load allowance reaches, whatever the host holds.
pub const CEILING_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// The share of usable memory one load may track: a host runs other work and
/// other loads, so one load claims an eighth.
pub const SHARE_DIVISOR: u64 = 8;

/// The memory this process can use: what the host reports available, bounded
/// by the headroom (limit minus usage) of the process's own cgroup and of each
/// cgroup above it. `None` where the host does not say (a platform without
/// `/proc`).
pub fn usable_memory_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let meminfo = std::fs::read_to_string("/proc/meminfo").ok();
        let membership = std::fs::read_to_string("/proc/self/cgroup").ok();
        usable_from(
            meminfo.as_deref(),
            membership.as_deref(),
            std::path::Path::new("/sys/fs/cgroup"),
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// [`usable_memory_bytes`] over its three inputs: the text of `/proc/meminfo`,
/// the text of `/proc/self/cgroup`, and the directory the cgroup hierarchies
/// are mounted at, so a test supplies a fixture tree for any host layout.
pub fn usable_from(
    meminfo: Option<&str>,
    membership: Option<&str>,
    cgroup_root: &std::path::Path,
) -> Option<u64> {
    let available = meminfo.and_then(parse_meminfo_available);
    let headroom = membership.and_then(|text| cgroup_headroom_bytes(text, cgroup_root));
    match (available, headroom) {
        (Some(available), Some(headroom)) => Some(available.min(headroom)),
        (one, other) => one.or(other),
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

/// Values at or above this are the kernel's "no limit" (version 1 reports a
/// byte count near 2^63; version 2 reports the word `max`).
const UNLIMITED: u64 = 1 << 60;

/// The smallest headroom (limit minus usage) over the process's own cgroup and
/// every cgroup above it, in either hierarchy version. `/proc/self/cgroup` has
/// one line per hierarchy, `id:controllers:path`: version 2 is `0::path`, and
/// version 1 names its controllers, `memory` among them, each mounted under
/// its own directory. A limit on a parent slice binds the process although its
/// own cgroup is unlimited, so every ancestor is read; a container that sees
/// its own cgroup as the mount root has no directory for the named path, and
/// its limit is read at the root.
fn cgroup_headroom_bytes(membership: &str, root: &std::path::Path) -> Option<u64> {
    let mut smallest: Option<u64> = None;
    for line in membership.lines() {
        let mut parts = line.splitn(3, ':');
        let (Some(_), Some(controllers), Some(path)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let (base, limit_file, usage_file) = if controllers.is_empty() {
            (root.to_path_buf(), "memory.max", "memory.current")
        } else if controllers.split(',').any(|name| name == "memory") {
            (
                root.join("memory"),
                "memory.limit_in_bytes",
                "memory.usage_in_bytes",
            )
        } else {
            continue;
        };
        let relative = path.trim_matches('/');
        let own = if relative.is_empty() {
            base.clone()
        } else {
            base.join(relative)
        };
        let mut directory = if own.is_dir() { own } else { base.clone() };
        loop {
            if let Some(limit) = read_u64(&directory.join(limit_file))
                && limit < UNLIMITED
            {
                let usage = read_u64(&directory.join(usage_file)).unwrap_or(0);
                let headroom = limit.saturating_sub(usage);
                smallest = Some(smallest.map_or(headroom, |held| held.min(headroom)));
            }
            if directory == base || !directory.pop() {
                break;
            }
        }
    }
    smallest
}

fn read_u64(path: &std::path::Path) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// Give the settings a door read from its environment (the process defaults)
/// the defaults that depend on the host: a `load_memory_bytes` nobody set is
/// derived from `usable` bytes of memory and recorded with the source
/// `derived`, and one the environment set is left as given. A host that does
/// not say (`None`) leaves the definition's default. The engine reads no
/// environment itself: the CLI and the server call this once at start with
/// [`usable_memory_bytes`], and a test calls it with a stated figure.
///
/// # Errors
///
/// The settings table's refusal of the derived value (never, for a derived
/// value within its row).
pub fn with_host_defaults(
    mut settings: omnigraph_compiler::settings::SessionSettings,
    mut sources: omnigraph_compiler::settings::Sources,
    usable: Option<u64>,
) -> Result<
    (
        omnigraph_compiler::settings::SessionSettings,
        omnigraph_compiler::settings::Sources,
    ),
    omnigraph_compiler::settings::SessionSettingsError,
> {
    use omnigraph_compiler::settings::{SettingId, derive_default};
    if usable.is_some() {
        derive_default(
            &mut settings,
            &mut sources,
            SettingId::LoadMemoryBytes,
            &derive_load_memory(usable).to_string(),
        )?;
    }
    Ok((settings, sources))
}

/// A load's allowance on a host with `usable` bytes of memory: an eighth,
/// within [`FLOOR_BYTES`] and [`CEILING_BYTES`]; the floor where the host does
/// not say.
pub fn derive_load_memory(usable: Option<u64>) -> u64 {
    usable
        .map(|usable| (usable / SHARE_DIVISOR).clamp(FLOOR_BYTES, CEILING_BYTES))
        .unwrap_or(FLOOR_BYTES)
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

    fn tree(files: &[(&str, &str)]) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        for (path, text) in files {
            let path = root.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        root
    }

    const MEMINFO: &str = "MemAvailable: 33554432 kB\n"; // 32 GiB

    #[test]
    fn a_version_2_limit_on_the_process_cgroup_bounds_usable_memory_by_its_headroom() {
        let root = tree(&[
            ("app.slice/job.service/memory.max", "2147483648\n"),
            ("app.slice/job.service/memory.current", "1073741824\n"),
        ]);
        let usable = usable_from(
            Some(MEMINFO),
            Some("0::/app.slice/job.service\n"),
            root.path(),
        );
        assert_eq!(usable, Some(GIB));
    }

    #[test]
    fn a_limit_on_a_parent_slice_binds_though_the_process_cgroup_is_unlimited() {
        let root = tree(&[
            ("app.slice/memory.max", "4294967296\n"),
            ("app.slice/memory.current", "0\n"),
            ("app.slice/job.service/memory.max", "max\n"),
            ("app.slice/job.service/memory.current", "1048576\n"),
        ]);
        let usable = usable_from(
            Some(MEMINFO),
            Some("0::/app.slice/job.service\n"),
            root.path(),
        );
        assert_eq!(usable, Some(4 * GIB));
    }

    #[test]
    fn the_nearest_ancestor_limit_wins_when_several_bind() {
        let root = tree(&[
            ("a/memory.max", "8589934592\n"),
            ("a/b/memory.max", "1073741824\n"),
            ("a/b/c/memory.max", "max\n"),
        ]);
        assert_eq!(
            usable_from(Some(MEMINFO), Some("0::/a/b/c\n"), root.path()),
            Some(GIB)
        );
    }

    #[test]
    fn a_version_1_memory_controller_path_is_read_with_its_own_file_names() {
        let root = tree(&[
            ("memory/docker/abc/memory.limit_in_bytes", "3221225472\n"),
            ("memory/docker/abc/memory.usage_in_bytes", "1073741824\n"),
            // The kernel's "no limit" on the parent does not bind.
            (
                "memory/docker/memory.limit_in_bytes",
                "9223372036854771712\n",
            ),
        ]);
        let membership = "4:cpu,cpuacct:/docker/abc\n3:memory:/docker/abc\n";
        assert_eq!(
            usable_from(Some(MEMINFO), Some(membership), root.path()),
            Some(2 * GIB)
        );
    }

    #[test]
    fn a_container_that_sees_its_own_cgroup_as_the_root_reads_the_root() {
        // The named path (`/kubepods/pod1`) has no directory in the container's
        // mount; its own limit is at the mount root.
        let root = tree(&[("memory.max", "1073741824\n"), ("memory.current", "0\n")]);
        assert_eq!(
            usable_from(Some(MEMINFO), Some("0::/kubepods/pod1\n"), root.path()),
            Some(GIB)
        );
    }

    #[test]
    fn an_unlimited_or_absent_cgroup_leaves_the_host_figure_and_nothing_leaves_none() {
        let root = tree(&[("memory.max", "max\n")]);
        assert_eq!(
            usable_from(Some(MEMINFO), Some("0::/\n"), root.path()),
            Some(32 * GIB)
        );
        assert_eq!(usable_from(None, None, root.path()), None);
        // A cgroup alone, with no meminfo, still bounds.
        let limited = tree(&[("memory.max", "1073741824\n")]);
        assert_eq!(usable_from(None, Some("0::/\n"), limited.path()), Some(GIB));
    }
}
