//! Source-order resolution shared by ingestion and storage.

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seq {
    pub file: u32,
    pub pos: i64,
    pub index: u16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Insert,
    Update,
    Delete,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub shop_id: i64,
    pub id: i64,
    pub seq: Seq,
    pub op: Op,
    /// UTC days since the Unix epoch.
    pub day: i32,
    pub version: u8,
    pub amount: i64,
    pub status: String,
    pub currency: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl Event {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.shop_id >= 0 && self.id >= 0 && self.seq.pos >= 0,
            "negative source identifier"
        );
        ensure!(
            matches!(self.version, 1 | 2),
            "unsupported schema v{}",
            self.version
        );
        if self.version == 1 {
            ensure!(
                i32::try_from(self.amount).is_ok() && self.note.is_none(),
                "payload exceeds v1 schema"
            );
        }
        ensure!(
            self.status.len() <= 32 && self.currency.len() <= 8,
            "oversized categorical value"
        );
        ensure!(
            self.note.as_ref().is_none_or(|s| s.len() <= 256),
            "oversized note"
        );
        Ok(())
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
    pub bucket: u16,
    pub day: i32,
}

impl Partition {
    pub fn bucket_for(shop_id: i64, buckets: std::num::NonZeroU16) -> u16 {
        (shop_id as u64 % u64::from(buckets.get())) as u16
    }

    pub fn of(event: &Event, buckets: std::num::NonZeroU16) -> Self {
        Self {
            bucket: Self::bucket_for(event.shop_id, buckets),
            day: event.day,
        }
    }
}
