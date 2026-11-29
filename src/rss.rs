/// Kernel-reported process high-water mark, not allocator or Arrow usage.
pub fn peak_bytes() -> Option<u64> {
    #[cfg(unix)]
    {
        let mut value = std::mem::MaybeUninit::uninit();
        // getrusage initializes the entire output structure on success.
        let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, value.as_mut_ptr()) };
        if status != 0 {
            return None;
        }
        let rss = u64::try_from(unsafe { value.assume_init() }.ru_maxrss).ok()?;
        Some(if cfg!(target_os = "macos") {
            rss
        } else {
            rss * 1024
        })
    }
    #[cfg(not(unix))]
    {
        None
    }
}
