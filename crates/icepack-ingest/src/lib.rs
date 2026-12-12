//! Replayable change streams.

pub mod debezium;
#[cfg(feature = "kafka")]
pub mod kafka;

use anyhow::{Context, Result, ensure};
use icepack_state::{Event, Offset, Op, Seq};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;
use tokio::io::{AsyncBufRead, AsyncBufReadExt};

pub const MAX_FRAME: usize = 1 << 20;

pub struct Frames<R> {
    reader: R,
    buffer: Vec<u8>,
    line: u64,
    previous: Option<Offset>,
    debezium: bool,
    keys: Vec<String>,
}

impl<R: AsyncBufRead + Unpin> Frames<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            buffer: Vec::new(),
            line: 0,
            previous: None,
            debezium: false,
            keys: Vec::new(),
        }
    }

    pub fn debezium(reader: R) -> Self {
        Self {
            debezium: true,
            ..Self::new(reader)
        }
    }

    pub fn with_keys(mut self, keys: Vec<String>) -> Self {
        self.keys = keys;
        self
    }

    async fn read_frame(&mut self) -> Result<bool> {
        self.buffer.clear();
        loop {
            let chunk = self.reader.fill_buf().await?;
            if chunk.is_empty() {
                if self.buffer.is_empty() {
                    return Ok(false);
                }
                break;
            }
            let end = chunk.iter().position(|&b| b == b'\n');
            let len = end.unwrap_or(chunk.len());
            ensure!(
                len + self.buffer.len() <= MAX_FRAME,
                "line {} exceeds frame limit",
                self.line + 1
            );
            self.buffer.extend_from_slice(&chunk[..len]);
            self.reader.consume(len + usize::from(end.is_some()));
            if end.is_some() {
                break;
            }
        }
        self.line += 1;
        Ok(true)
    }

    pub async fn next(&mut self) -> Result<Option<Delivery>> {
        while self.read_frame().await? {
            if self.debezium {
                // The delete envelope carries the row. A Kafka null tombstone
                // has no row, but its line still occupies an archive offset.
                if self.buffer.trim_ascii() == b"null" {
                    continue;
                }
                return Ok(Some(Delivery {
                    offset: i64::try_from(self.line - 1)?,
                    event: debezium::decode(&self.buffer, &self.keys)
                        .with_context(|| format!("invalid Debezium row at line {}", self.line))?,
                }));
            }
            let mut frame: Delivery = serde_json::from_slice(&self.buffer)
                .with_context(|| format!("invalid CDC envelope at line {}", self.line))?;
            if !self.keys.is_empty() {
                frame.event.keys.clone_from(&self.keys);
            }
            self.previous = Some(
                Offset::new(frame.offset)?
                    .after(self.previous)
                    .with_context(|| format!("offset regression at line {}", self.line))?,
            );
            frame
                .event
                .key()
                .with_context(|| format!("invalid row at line {}", self.line))?;
            return Ok(Some(frame));
        }
        Ok(None)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    /// Transport offset, independent of binlog order.
    pub offset: i64,
    #[serde(
        serialize_with = "serialize_event",
        deserialize_with = "deserialize_event"
    )]
    pub event: Event,
}

fn serialize_event<S: Serializer>(event: &Event, serializer: S) -> Result<S::Ok, S::Error> {
    event.output(true).serialize(serializer)
}

#[derive(Deserialize)]
struct Wire {
    seq: Seq,
    op: Op,
    version: u8,
    #[serde(flatten)]
    row: BTreeMap<String, Value>,
}

fn deserialize_event<'de, D: Deserializer<'de>>(de: D) -> Result<Event, D::Error> {
    let Wire {
        seq,
        op,
        version,
        row,
    } = Wire::deserialize(de)?;
    let keys = default_keys(&row);
    Ok(Event {
        seq,
        op,
        version,
        keys,
        row,
    })
}

fn default_keys(row: &BTreeMap<String, Value>) -> Vec<String> {
    if row.contains_key("shop_id") {
        vec!["shop_id".into(), "id".into()]
    } else {
        vec!["id".into()]
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Simulation {
    pub seed: u32,
    pub partition: u16,
    pub keys: u32,
    pub window: u32,
    pub drift_at: u64,
}

impl Simulation {
    pub fn validate(self) -> Result<Self> {
        ensure!(
            self.keys > 0 && self.window > 0,
            "keys and reorder window must be positive"
        );
        Ok(self)
    }

    pub fn stream_id(self) -> String {
        format!(
            "sim:v1:{}:{}:{}:{}:{}",
            self.seed, self.partition, self.keys, self.window, self.drift_at
        )
    }

    pub fn at(self, offset: i64) -> Result<Delivery> {
        ensure!(offset >= 0, "negative transport offset");
        self.validate()?;
        let n = offset as u64;
        let width = u64::from(self.window);
        // Rotate each complete logical block independently, so extending a run
        // never changes a previously delivered offset, even in a partial block.
        let rotation = mix((n / width) ^ u64::from(self.seed)) % width;
        let logical = n / width * width + (n % width + rotation) % width;
        let seq = logical.saturating_sub(u64::from(logical > 0 && logical.is_multiple_of(23)));
        let hash = mix(seq ^ u64::from(self.seed));
        let key = (hash % u64::from(self.keys)) as i64;
        let schema2 = seq >= self.drift_at;
        let event = Event {
            seq: Seq {
                file: u32::try_from(seq / 1_000_000)?,
                pos: ((seq % 1_000_000) / 4) as i64,
                index: (seq % 4) as u16,
            },
            op: match hash % 13 {
                0 => Op::Delete,
                1..=4 => Op::Insert,
                _ => Op::Update,
            },
            version: if schema2 { 2 } else { 1 },
            keys: vec!["shop_id".into(), "id".into()],
            row: BTreeMap::from([
                (
                    "shop_id".into(),
                    ((i64::from(self.partition) << 32) + key % 64).into(),
                ),
                ("id".into(), key.into()),
                ("day".into(), (20_000 + ((seq / 40_000) % 7) as i32).into()),
                (
                    "amount".into(),
                    ((hash % 100_000) as i64 + if schema2 { 3_000_000_000 } else { 0 }).into(),
                ),
                (
                    "status".into(),
                    ["open", "paid", "refunded"][(hash >> 16) as usize % 3].into(),
                ),
                (
                    "currency".into(),
                    ["CAD", "USD", "EUR"][(hash >> 32) as usize % 3].into(),
                ),
                (
                    "note".into(),
                    (schema2 && hash.is_multiple_of(3))
                        .then_some("adjusted")
                        .into(),
                ),
            ]),
        };
        Ok(Delivery { offset, event })
    }
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}
