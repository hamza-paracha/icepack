use clap::{Args, Parser, Subcommand, ValueEnum};
use icepack::Settings;
use icepack_commit::{Mode, Spec};
use icepack_compact::{Codec, Layout};
use icepack_ingest::Simulation;
use std::{
    num::{NonZeroU16, NonZeroUsize},
    path::PathBuf,
};

#[derive(Parser)]
#[command(
    version,
    about = "Compact ordered CDC state into atomic local Parquet snapshots",
    after_help = "Try: icepack simulate --events 50000\n     icepack inspect --verify\n     icepack scan --shop 7"
)]
pub struct Cli {
    /// Local catalog and immutable objects directory
    #[arg(long, global = true, default_value = "warehouse")]
    pub warehouse: PathBuf,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Run the deterministic source directly; increasing --events extends it
    Simulate {
        #[command(flatten)]
        source: Sim,
        #[command(flatten)]
        table: Table,
    },
    /// Write replayable NDJSON envelopes to stdout
    Generate {
        #[command(flatten)]
        source: Sim,
    },
    /// Import one ordered NDJSON transport partition, resuming by stream ID
    Run {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        stream: String,
        /// Record encoding; Debezium uses zero-based archive line offsets
        #[arg(long, value_enum, default_value = "normalized")]
        format: Format,
        /// Primary key columns, comma-separated
        #[arg(long, value_delimiter = ',')]
        key: Vec<String>,
        #[command(flatten)]
        table: Table,
    },
    /// Show snapshot metadata and optionally verify every Parquet footer
    Inspect {
        #[arg(long)]
        snapshot: Option<i64>,
        #[arg(long)]
        verify: bool,
    },
    /// Show the latest committed transport offsets
    Checkpoints,
    /// Read a snapshot, optionally restricted to one shop
    Scan {
        #[arg(long)]
        shop: Option<i64>,
        #[arg(long)]
        snapshot: Option<i64>,
        #[arg(long)]
        rows: bool,
    },
    /// List unpublished object generations; --apply removes them
    Gc {
        #[arg(long)]
        apply: bool,
    },
    /// Write Apache Iceberg v2 metadata so DuckDB and Amazon Athena can query the table
    Iceberg {
        /// URI readers will see the warehouse at, such as s3://bucket/prefix
        #[arg(long)]
        location: Option<String>,
    },
    /// Compare repeated writes and scans of three layouts on the same live records
    Bench {
        #[arg(long, default_value_t = 1000)]
        records: usize,
        #[arg(long, default_value = "8")]
        shops: NonZeroU16,
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(1..=100))]
        runs: u32,
        /// Flush this many arrivals per file in the micro-batch baseline
        #[arg(long, default_value = "500")]
        micro_batch_rows: NonZeroUsize,
    },
    #[cfg(feature = "kafka")]
    /// Consume CDC JSON records from an explicitly assigned Kafka partition
    Kafka {
        #[arg(long)]
        brokers: String,
        #[arg(long)]
        topic: String,
        #[arg(long)]
        partition: i32,
        /// Stable identity for the source cluster (independent of broker addresses)
        #[arg(long)]
        cluster: String,
        #[arg(long)]
        limit: Option<u64>,
        #[arg(long, default_value_t = 1000)]
        max_latency_ms: u64,
        /// Record encoding: icepack's normalized events or Debezium Postgres envelopes
        #[arg(long, value_enum, default_value = "normalized")]
        format: Format,
        /// Override primary key columns, comma-separated
        #[arg(long, value_delimiter = ',')]
        key: Vec<String>,
        #[command(flatten)]
        table: Table,
    },
}

#[derive(Args)]
pub struct Sim {
    /// Exclusive delivery offset; not the number of extra events on restart
    #[arg(long, default_value_t = 10000)]
    pub events: i64,
    #[arg(long, default_value_t = 17)]
    pub seed: u32,
    #[arg(long, default_value_t = 0)]
    pub partition: u16,
    #[arg(long, default_value_t = 4096)]
    pub keys: u32,
    #[arg(long, default_value_t = 128)]
    pub reorder_window: u32,
    #[arg(long, default_value_t = 5000)]
    pub drift_at: u64,
}
impl Sim {
    pub fn config(&self) -> anyhow::Result<Simulation> {
        anyhow::ensure!(self.events >= 0, "events must be nonnegative");
        Simulation {
            seed: self.seed,
            partition: self.partition,
            keys: self.keys,
            window: self.reorder_window,
            drift_at: self.drift_at,
        }
        .validate()
    }
}

#[derive(Clone, Copy, ValueEnum)]
pub enum Format {
    Normalized,
    Debezium,
}

#[derive(Clone, Copy, ValueEnum)]
pub enum WriteMode {
    Cow,
    Mor,
}
#[derive(Clone, Copy, ValueEnum)]
pub enum Compression {
    Snappy,
    Zstd,
}

#[derive(Args)]
pub struct Table {
    #[arg(long, value_enum, default_value = "cow")]
    mode: WriteMode,
    #[arg(long, default_value = "8")]
    buckets: NonZeroU16,
    #[arg(long, value_enum, default_value = "snappy")]
    compression: Compression,
    #[arg(long, default_value_t = 134217728)]
    target_bytes: usize,
    #[arg(long, default_value_t = 8192)]
    row_group_rows: usize,
    /// Budget for in-flight ingestion Arrow buffers, not total process RSS
    #[arg(long, default_value_t = 8388608)]
    arrow_bytes: usize,
    #[arg(long, default_value_t = 4096)]
    batch_rows: usize,
    #[arg(long, default_value_t = 50000)]
    commit_every: usize,
}
impl Table {
    pub fn settings(&self) -> Settings {
        Settings {
            spec: Spec {
                buckets: self.buckets,
                mode: match self.mode {
                    WriteMode::Cow => Mode::CopyOnWrite,
                    WriteMode::Mor => Mode::MergeOnRead,
                },
            },
            layout: Layout {
                codec: match self.compression {
                    Compression::Snappy => Codec::Snappy,
                    Compression::Zstd => Codec::Zstd,
                },
                target_bytes: self.target_bytes,
                group_rows: self.row_group_rows,
            },
            arrow_bytes: self.arrow_bytes,
            batch_rows: self.batch_rows,
            commit_every: self.commit_every,
        }
    }
}
