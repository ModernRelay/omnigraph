//! The process allocator, chosen at build time.
//!
//! A binary that links this crate gets jemalloc where the `jemalloc` feature
//! (on by default) is on and the target has a jemalloc port, and the platform
//! allocator otherwise. The `#[global_allocator]` lives here and nowhere else:
//! a binary only needs `use omnigraph_allocator as _;`.

/// Whether this build installed jemalloc.
pub const JEMALLOC: bool = cfg!(all(feature = "jemalloc", not(target_env = "msvc")));

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// jemalloc defaults to four arenas per core. Concurrent readers each keep
/// their own arena's freed pages, so on a many-core host the default holds two
/// to three times the platform allocator's resident memory (1.1 GB against
/// 470 MB at sixteen 2-hop readers). Eight arenas halved that with the same
/// throughput in the same measurement. `_RJEM_MALLOC_CONF` overrides it.
#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[unsafe(export_name = "_rjem_malloc_conf")]
static MALLOC_CONF: Option<&'static core::ffi::c_char> =
    // SAFETY: a C string literal is static, NUL-terminated and never written.
    Some(unsafe { &*c"narenas:8".as_ptr().cast::<core::ffi::c_char>() });
