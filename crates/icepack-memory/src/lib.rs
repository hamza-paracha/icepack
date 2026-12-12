//! Bounded input payloads and the shared Arrow/Parquet row codec.

mod parquet;

use anyhow::{Result, ensure};
use arrow_array::{Array, StringArray, builder::StringBuilder};
use icepack_state::{Event, Offset, RowKey, Schema};

pub use parquet::{encode, visit};

pub const FIXED_BYTES: usize = 8192;
pub const ROW_BYTES: usize = 512;

#[derive(Clone, Copy)]
pub struct Budget {
    capacity: usize,
    bytes: usize,
}

impl Budget {
    pub fn new(bytes: usize, batch_rows: usize) -> Result<Self> {
        let capacity = (bytes.saturating_sub(FIXED_BYTES) / ROW_BYTES)
            .min(batch_rows)
            .min(1_000_000);
        ensure!(
            capacity > 0,
            "Arrow budget needs at least {} bytes and one row",
            FIXED_BYTES + ROW_BYTES
        );
        Ok(Self { capacity, bytes })
    }

    pub fn capacity(self) -> usize {
        self.capacity
    }

    pub fn fits(self, bytes: usize) -> bool {
        bytes <= self.bytes - FIXED_BYTES && bytes <= i32::MAX as usize
    }
}

pub struct Prepared {
    event: Event,
    key: RowKey,
    payload: String,
}

impl Prepared {
    pub fn new(event: Event) -> Result<Self> {
        let key = event.key()?;
        let payload = serde_json::to_string(&event.row)?;
        Ok(Self {
            event,
            key,
            payload,
        })
    }

    pub fn bytes(&self) -> usize {
        self.payload.len() + size_of::<i32>()
    }
}

/// Non-empty window. Borrow validated keys and expose Arrow payloads in the
/// exact form bound to SQLite, without an Arrow-to-event staging round trip.
pub struct Batch<'a> {
    input: &'a [Prepared],
    payloads: StringArray,
    schema: Schema,
    offset: Offset,
}

impl<'a> Batch<'a> {
    pub fn new(input: &'a [Prepared], offset: Offset) -> Result<Self> {
        ensure!(!input.is_empty(), "empty batch");
        let bytes = input.iter().map(|r| r.payload.len()).sum();
        ensure!(bytes <= i32::MAX as usize, "batch too large");
        let mut payloads = StringBuilder::with_capacity(input.len(), bytes);
        let mut schema = Schema::default();
        for row in input {
            schema.observe(&row.event)?;
            payloads.append_value(&row.payload);
        }
        Ok(Self {
            input,
            payloads: payloads.finish(),
            schema,
            offset,
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn offset(&self) -> Offset {
        self.offset
    }

    pub fn bytes(&self) -> usize {
        self.payloads.get_array_memory_size()
    }

    pub fn rows(&self) -> impl Iterator<Item = (&Event, &RowKey, &str)> {
        self.input
            .iter()
            .enumerate()
            .map(|(i, row)| (&row.event, &row.key, self.payloads.value(i)))
    }
}
