use anyhow::{Result, ensure};
use icepack_commit::{Spec, Warehouse};
use icepack_compact::Layout;
use icepack_ingest::Delivery;
use icepack_memory::{Budget, Columns};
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
    columns: Option<Columns>,
    schema: u8,
    restart: i64,
    last: i64,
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
        Ok(Self {
            store,
            settings,
            budget,
            columns: None,
            schema: 1,
            restart,
            last: restart,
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
        self.restart
    }
    pub fn pending(&self) -> bool {
        self.since_commit != 0
    }

    pub fn push(&mut self, d: Delivery, mut pause: impl FnMut(bool) -> Result<()>) -> Result<()> {
        if d.offset <= self.restart {
            self.metrics.skipped_replay += 1;
            return Ok(());
        }
        ensure!(
            d.offset > self.last,
            "delivery offsets must strictly increase"
        );
        d.event.validate()?;
        if d.event.version > self.schema {
            if self.columns.is_some() {
                pause(true)?;
                self.drain()?;
                pause(false)?;
            }
            self.schema = d.event.version;
        }
        if self.columns.is_none() {
            self.columns = Some(Columns::new(self.schema, self.budget.capacity())?);
            self.metrics.peak_arrow_reserved_bytes = self.budget.reserved();
        }
        let c = self.columns.as_mut().unwrap();
        c.push(&d.event)?;
        self.last = d.offset;
        self.since_commit += 1;
        self.metrics.received += 1;
        let full = c.rows() == self.budget.capacity();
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
        if let Some(c) = self.columns.take() {
            let batch = c.finish()?;
            let bytes = batch.get_array_memory_size();
            ensure!(
                bytes <= self.budget.reserved(),
                "Arrow batch exceeded reserved capacity"
            );
            self.metrics.peak_arrow_batch_bytes = self.metrics.peak_arrow_batch_bytes.max(bytes);
            let (dup, stale) = self.store.stage(batch, self.last)?;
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
