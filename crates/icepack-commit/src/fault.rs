//! Opt-in process abort at one commit step, for fault-injection runs.
//!
//! `ICEPACK_FAULT=<Phase>:<n>` aborts the process the n-th time any commit
//! reaches `<Phase>` (for example `AfterCommit:3`). Abort runs no destructors,
//! rolls nothing back and flushes nothing, like `SIGKILL`.

use crate::Phase;
use std::sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering},
};

pub(crate) fn check(phase: Phase) {
    static PLAN: OnceLock<Option<(String, u64)>> = OnceLock::new();
    static SEEN: AtomicU64 = AtomicU64::new(0);
    let plan = PLAN.get_or_init(|| {
        let value = std::env::var("ICEPACK_FAULT").ok()?;
        let parsed = value
            .split_once(':')
            .and_then(|(p, n)| Some((p.to_owned(), n.parse().ok()?)));
        Some(parsed.unwrap_or_else(|| panic!("ICEPACK_FAULT must be <Phase>:<n>, got {value:?}")))
    });
    if let Some((at, n)) = plan
        && format!("{phase:?}") == *at
        && SEEN.fetch_add(1, Ordering::Relaxed) + 1 == *n
    {
        std::process::abort();
    }
}
