//! The process allocator, chosen at build time.
//!
//! A binary that links this crate gets jemalloc where the `jemalloc` feature
//! (on by default) is on and the target has a jemalloc port, and the platform
//! allocator otherwise. The `#[global_allocator]` lives here and nowhere else:
//! a binary only needs `use omnigraph_allocator as _;`. [`report`] says which
//! allocator a build has.
//!
//! # Page size on aarch64 Linux
//!
//! jemalloc fixes its page size when it is built, and refuses to start on a
//! kernel whose pages are larger. aarch64 Linux kernels come with 4, 16 and
//! 64 KiB pages, so every aarch64 Linux build sets
//! `JEMALLOC_SYS_WITH_LG_PAGE=16` (64 KiB, which also runs on the smaller
//! sizes). The one place that does so is `[env]` in `.cargo/config.toml`;
//! [`Report::page_size`] shows what a build ended up with.

/// Which allocator a build has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Report {
    /// `jemalloc`, or `system` for the platform allocator.
    pub name: &'static str,
    /// The page size jemalloc was built for, in bytes; `None` for `system`.
    pub page_size: Option<usize>,
}

impl std::fmt::Display for Report {
    /// `jemalloc page-size 65536`, or `system`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.page_size {
            Some(page) => write!(f, "{} page-size {page}", self.name),
            None => f.write_str(self.name),
        }
    }
}

/// The allocator this build installed.
pub fn report() -> Report {
    #[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
    {
        Report {
            name: "jemalloc",
            page_size: jemalloc_page_size(),
        }
    }
    #[cfg(not(all(feature = "jemalloc", not(target_env = "msvc"))))]
    {
        Report {
            name: "system",
            page_size: None,
        }
    }
}

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
fn jemalloc_page_size() -> Option<usize> {
    let mut page: usize = 0;
    let mut len = std::mem::size_of::<usize>();
    // SAFETY: `arenas.page` is a read-only `size_t`; `page` and `len` match it.
    let status = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"arenas.page".as_ptr(),
            (&raw mut page).cast(),
            &raw mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (status == 0).then_some(page)
}

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// jemalloc defaults to four arenas per core. Concurrent readers each keep their
// own arena's freed pages, so on a many-core host the default held two to three
// times the platform allocator's resident memory in the measurement that chose
// `narenas:8`: a 32 vCPU host, at most 16 concurrent readers, point, 1-hop and
// 2-hop reads (point lookups, 8 readers: 585 MB with the default, 341 MB with
// eight arenas, 275 MB with the platform allocator). Eight arenas gave the
// same throughput there. The number is fixed, not derived from the host or the
// worker count, and it was not measured above 16 readers or on another host:
// with more than eight threads allocating at once, threads share arenas and
// the lock contention the default avoids can return.
//
// Linux also enables background purging. Without it jemalloc returns an
// arena's dirty pages only when that arena is next used, so a server that
// served a burst and went idle keeps the burst's memory. Other targets have no
// background-thread support, and jemalloc rejects the option there.
//
// `_RJEM_MALLOC_CONF` overrides both.
#[cfg(all(feature = "jemalloc", target_os = "linux", not(target_env = "msvc")))]
const CONF: &core::ffi::CStr = c"narenas:8,background_thread:true";
#[cfg(all(
    feature = "jemalloc",
    not(target_os = "linux"),
    not(target_env = "msvc")
))]
const CONF: &core::ffi::CStr = c"narenas:8";

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[unsafe(export_name = "_rjem_malloc_conf")]
static MALLOC_CONF: Option<&'static core::ffi::c_char> =
    // SAFETY: a C string literal is static, NUL-terminated and never written.
    Some(unsafe { &*CONF.as_ptr() });

#[cfg(test)]
mod tests {
    /// Every aarch64 Linux build takes 64 KiB jemalloc pages from `[env]` in
    /// `.cargo/config.toml`, the one place that sets it. A jemalloc built for
    /// 4 KiB aborts at start on a 16 or 64 KiB kernel.
    #[test]
    fn every_aarch64_linux_build_takes_64_kib_pages() {
        let config = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../.cargo/config.toml"
        ))
        .unwrap();
        for target in ["AARCH64_UNKNOWN_LINUX_GNU", "AARCH64_UNKNOWN_LINUX_MUSL"] {
            let line = format!("{target}_JEMALLOC_SYS_WITH_LG_PAGE = \"16\"");
            assert!(
                config.lines().any(|l| l.trim() == line),
                "`.cargo/config.toml` must hold `{line}`"
            );
        }
    }

    /// `--no-default-features` on each binary's package leaves jemalloc off. A
    /// dependency that took the allocator's default features would turn it
    /// back on and make the opt-out a no-op.
    #[test]
    fn no_default_features_turns_jemalloc_off_in_every_binary_package() {
        for package in ["omnigraph-cli", "omnigraph-server", "omnigraph-bench"] {
            let output = std::process::Command::new(env!("CARGO"))
                .args([
                    "tree",
                    "--offline",
                    "--locked",
                    "-e",
                    "features",
                    "--no-default-features",
                ])
                .args(["-p", package, "-i", "omnigraph-allocator"])
                .current_dir(env!("CARGO_MANIFEST_DIR"))
                .output()
                .unwrap();
            let tree = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success(),
                "{package}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                !tree.contains("feature \"jemalloc\""),
                "{package} still enables jemalloc with --no-default-features:\n{tree}"
            );
        }
    }

    #[test]
    fn the_report_names_the_build_and_its_page_size() {
        let report = super::report();
        match report.name {
            "jemalloc" => assert!(report.page_size.is_some_and(usize::is_power_of_two)),
            "system" => assert_eq!(report.page_size, None),
            other => panic!("unknown allocator {other}"),
        }
    }
}
