//! Source-order resolution shared by ingestion and storage.

mod schema;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, num::NonZeroU16};

pub use schema::{Column, Kind, Schema};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "i64")]
pub struct Offset(i64);

impl TryFrom<i64> for Offset {
    type Error = anyhow::Error;

    fn try_from(value: i64) -> Result<Self> {
        ensure!(value >= 0, "negative transport offset");
        Ok(Self(value))
    }
}

impl Offset {
    pub fn new(value: i64) -> Result<Self> {
        value.try_into()
    }

    pub fn after(self, previous: Option<Self>) -> Result<Self> {
        ensure!(Some(self) > previous, "transport offset regression");
        Ok(self)
    }

    pub fn get(self) -> i64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seq {
    pub file: u32,
    pub pos: i64,
    pub index: u16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[repr(u8)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Insert = 0,
    Update = 1,
    Delete = 2,
}

impl TryFrom<u8> for Op {
    type Error = anyhow::Error;

    fn try_from(code: u8) -> Result<Self> {
        match code {
            0 => Ok(Self::Insert),
            1 => Ok(Self::Update),
            2 => Ok(Self::Delete),
            _ => bail!("invalid operation {code}"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: Seq,
    pub op: Op,
    pub version: u8,
    pub keys: Vec<String>,
    pub row: BTreeMap<String, Value>,
}

impl Event {
    /// The demo's flat metadata must never shadow an actual source column.
    pub fn output(&self, with_metadata: bool) -> impl Serialize + '_ {
        #[derive(Serialize)]
        struct Metadata {
            seq: Seq,
            op: Op,
            version: u8,
        }
        #[derive(Serialize)]
        struct Output<'a> {
            #[serde(flatten)]
            metadata: Option<Metadata>,
            #[serde(flatten)]
            row: &'a BTreeMap<String, Value>,
        }
        let include = with_metadata
            && !["seq", "op", "version"]
                .iter()
                .any(|&k| self.row.contains_key(k));
        Output {
            metadata: include.then_some(Metadata {
                seq: self.seq,
                op: self.op,
                version: self.version,
            }),
            row: &self.row,
        }
    }

    pub fn key(&self) -> Result<RowKey> {
        ensure!(self.seq.pos >= 0, "negative source position");
        ensure!(!self.keys.is_empty(), "missing primary key");
        let mut bytes = Vec::new();
        for name in &self.keys {
            // Schema fixes component types. SQLite BLOB order must match
            // DuckDB's numeric and binary UTF-8 ORDER BY for the merge.
            match self.row.get(name) {
                Some(Value::Number(n)) if n.is_i64() => {
                    let signed = n.as_i64().context("invalid integer key")?;
                    bytes.extend((signed ^ i64::MIN).to_be_bytes());
                }
                Some(Value::String(s)) if !s.contains('\0') => {
                    bytes.extend(s.as_bytes());
                    bytes.push(0);
                }
                Some(Value::Bool(b)) => bytes.push(u8::from(*b)),
                _ => bail!("missing, null or unsupported primary key column {name:?}"),
            }
        }
        Ok(RowKey(bytes))
    }

    pub fn day(&self) -> i32 {
        self.row
            .get("day")
            .and_then(Value::as_i64)
            .and_then(|v| v.try_into().ok())
            .unwrap_or_default()
    }

    pub fn partition(&self, key: &RowKey, buckets: NonZeroU16) -> Partition {
        let hash = match (
            self.keys.first().map(String::as_str),
            self.row.get("shop_id").and_then(Value::as_i64),
        ) {
            (Some("shop_id"), Some(id)) => id as u64,
            _ => key.0.iter().fold(0xcbf29ce484222325u64, |h, &b| {
                (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
            }),
        };
        Partition {
            bucket: (hash % u64::from(buckets.get())) as u16,
            day: self.day(),
        }
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RowKey(Vec<u8>);

impl RowKey {
    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Apply,
    Duplicate,
    Stale,
}

pub fn resolve(current: Option<Seq>, incoming: Seq) -> Decision {
    match current.map(|s| incoming.cmp(&s)) {
        Some(std::cmp::Ordering::Equal) => Decision::Duplicate,
        Some(std::cmp::Ordering::Less) => Decision::Stale,
        _ => Decision::Apply,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Partition {
    bucket: u16,
    day: i32,
}

impl Partition {
    pub fn new(bucket: u16, day: i32, buckets: NonZeroU16) -> Result<Self> {
        ensure!(bucket < buckets.get(), "bucket outside table spec");
        Ok(Self { bucket, day })
    }

    pub fn bucket(self) -> u16 {
        self.bucket
    }

    pub fn day(self) -> i32 {
        self.day
    }
}
