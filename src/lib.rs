use anyhow::{Result, ensure};
use icepack_commit::{Spec, Warehouse};
use icepack_compact::Layout;
use icepack_ingest::Delivery;
use icepack_memory::{Batch, Budget, FIXED_BYTES, Prepared, ROW_BYTES};
use icepack_state::Offset;
use serde::Serialize;
use std::{path::Path, time::Instant};

mod rss;

#[derive(Clone, Copy)]
pub struct Settings {
    pub spec: Spec,
    pub layout: Layout,
    pub arrow_bytes: usize,
    pub batch_rows: usize,
    pub commit_every: usize,
}

#[derive(Default, Debug, Serialize)]
pub struct Metrics {
    pub received: u64,
    pub skipped_replay: u64,
    pub batches: u64,
    pub commits: u64,
    pub applied_keys: u64,
    pub duplicate_in_window: u64,
    pub stale_in_window: u64,
    pub cas_retries: usize,
    pub budget_drains: u64,
    pub arrow_budget_bytes: usize,
    pub peak_arrow_reserved_bytes: usize,
    pub peak_arrow_batch_bytes: usize,
    pub peak_process_rss_bytes: Option<u64>,
    pub committed_offset: i64,
    pub elapsed_seconds: f64,
    pub records_per_second: f64,
}

pub struct Pipeline {
    store: Warehouse,
    settings: Settings,
    budget: Budget,
    buffer: Vec<Prepared>,
    buffered_bytes: usize,
    restart: Option<Offset>,
    last: Option<Offset>,
    since_commit: usize,
    started: Instant,
    metrics: Metrics,
}

impl Pipeline {
    pub fn open(root: &Path, stream: &str, settings: Settings) -> Result<Self> {
        ensure!(
            settings.commit_every > 0,
            "commit interval must be positive"
        );
        let budget = Budget::new(settings.arrow_bytes, settings.batch_rows)?;
        settings.layout.validate()?;
        let store = Warehouse::open(root, settings.spec, stream)?;
        let restart = store.durable_offset()?;
        let cursor = (restart >= 0).then(|| Offset::new(restart)).transpose()?;
        Ok(Self {
            store,
            settings,
            budget,
            buffer: Vec::new(),
            buffered_bytes: 0,
            restart: cursor,
            last: cursor,
            since_commit: 0,
            started: Instant::now(),
            metrics: Metrics {
                arrow_budget_bytes: settings.arrow_bytes,
                committed_offset: restart,
                ..Default::default()
            },
        })
    }
    pub fn restart_offset(&self) -> i64 {
        self.restart.map_or(-1, Offset::get)
    }
    pub fn pending(&self) -> bool {
        self.since_commit != 0
    }

    pub fn push(&mut self, d: Delivery, mut pause: impl FnMut(bool) -> Result<()>) -> Result<()> {
        let offset = Offset::new(d.offset)?;
        if Some(offset) <= self.restart {
            self.metrics.skipped_replay += 1;
            return Ok(());
        }
        offset.after(self.last)?;
        ensure!(
            self.buffer.len() < self.budget.capacity()
                && self.since_commit < self.settings.commit_every,
            "pending batch failed; retry publish or reopen from the checkpoint"
        );
        let row = Prepared::new(d.event)?;
        ensure!(self.budget.fits(row.bytes()), "row exceeds Arrow budget");
        if !self.budget.fits(self.buffered_bytes + row.bytes()) {
            pause(true)?;
            self.drain()?;
            self.metrics.budget_drains += 1;
            pause(false)?;
        }
        self.buffered_bytes += row.bytes();
        self.buffer.push(row);
        self.last = Some(offset);
        self.since_commit += 1;
        self.metrics.received += 1;
        let full = self.buffer.len() == self.budget.capacity();
        if full || self.since_commit == self.settings.commit_every {
            if full && self.budget.capacity() < self.settings.batch_rows {
                self.metrics.budget_drains += 1;
            }
            pause(true)?;
            self.drain()?;
            if self.since_commit == self.settings.commit_every {
                self.publish()?;
            }
            pause(false)?;
        }
        Ok(())
    }

    fn drain(&mut self) -> Result<()> {
        if !self.buffer.is_empty() {
            let batch = Batch::new(&self.buffer, self.last.unwrap())?;
            let bytes = batch.bytes();
            ensure!(
                bytes <= self.settings.arrow_bytes,
                "Arrow batch exceeded reserved capacity"
            );
            self.metrics.peak_arrow_batch_bytes = self.metrics.peak_arrow_batch_bytes.max(bytes);
            let reserved = FIXED_BYTES + self.buffered_bytes.max(self.buffer.len() * ROW_BYTES);
            self.metrics.peak_arrow_reserved_bytes =
                self.metrics.peak_arrow_reserved_bytes.max(reserved);
            let (dup, stale) = self.store.stage(batch)?;
            self.buffer.clear();
            self.buffered_bytes = 0;
            self.metrics.duplicate_in_window += dup;
            self.metrics.stale_in_window += stale;
            self.metrics.batches += 1;
        }
        Ok(())
    }

    pub fn publish(&mut self) -> Result<()> {
        if !self.pending() {
            return Ok(());
        }
        self.drain()?;
        let p = self.store.commit(self.settings.layout)?;
        self.metrics.applied_keys += p.applied;
        self.metrics.commits += u64::from(p.advanced);
        self.metrics.cas_retries += p.retries;
        self.metrics.committed_offset = self.store.durable_offset()?;
        self.since_commit = 0;
        Ok(())
    }

    pub fn finish(mut self) -> Result<Metrics> {
        self.publish()?;
        self.metrics.elapsed_seconds = self.started.elapsed().as_secs_f64();
        self.metrics.peak_process_rss_bytes = rss::peak_bytes();
        self.metrics.records_per_second =
            self.metrics.received as f64 / self.metrics.elapsed_seconds.max(f64::EPSILON);
        Ok(self.metrics)
    }
}
