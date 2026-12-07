//! Bounded columnar ingestion.

use std::sync::Arc;

use anyhow::{Result, ensure};
use arrow_array::builder::{
    Int32Builder, Int64Builder, StringBuilder, UInt8Builder, UInt16Builder, UInt32Builder,
};
use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, UInt8Array, UInt16Array,
    UInt32Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use icepack_state::{Event, Op, Seq};

pub fn schema(version: u8) -> SchemaRef {
    use DataType::*;
    let mut fields = vec![
        Field::new("shop_id", Int64, false),
        Field::new("id", Int64, false),
        Field::new("log_file", UInt32, false),
        Field::new("log_pos", Int64, false),
        Field::new("event_index", UInt16, false),
        Field::new("op", UInt8, false),
        Field::new("day", Int32, false),
        Field::new("schema_version", UInt8, false),
        Field::new("amount", if version == 1 { Int32 } else { Int64 }, false),
        Field::new("status", Utf8, false),
        Field::new("currency", Utf8, false),
    ];
    if version == 2 {
        fields.push(Field::new("note", Utf8, true));
    }
    // Iceberg readers match Parquet columns to table columns by field id.
    let fields = fields
        .into_iter()
        .zip(1..)
        .map(|(field, id): (Field, u32)| {
            field.with_metadata(std::collections::HashMap::from([(
                "PARQUET:field_id".to_owned(),
                id.to_string(),
            )]))
        });
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

pub fn visit(batch: &RecordBatch, mut f: impl FnMut(Event) -> Result<()>) -> Result<()> {
    let version = if batch.num_columns() == 11 { 1 } else { 2 };
    ensure!(
        batch.schema().fields() == schema(version).fields(),
        "unrecognized data schema"
    );
    macro_rules! col {
        ($i:expr,$t:ty) => {
            batch.column($i).as_any().downcast_ref::<$t>().unwrap()
        };
    }
    let shop = col!(0, Int64Array);
    let id = col!(1, Int64Array);
    let file = col!(2, UInt32Array);
    let pos = col!(3, Int64Array);
    let index = col!(4, UInt16Array);
    let op = col!(5, UInt8Array);
    let day = col!(6, Int32Array);
    let source = col!(7, UInt8Array);
    let narrow = (version == 1).then(|| col!(8, Int32Array));
    let wide = (version == 2).then(|| col!(8, Int64Array));
    let status = col!(9, StringArray);
    let currency = col!(10, StringArray);
    let notes = (version == 2).then(|| col!(11, StringArray));
    for i in 0..batch.num_rows() {
        f(Event {
            shop_id: shop.value(i),
            id: id.value(i),
            seq: Seq {
                file: file.value(i),
                pos: pos.value(i),
                index: index.value(i),
            },
            op: match op.value(i) {
                0 => Op::Insert,
                1 => Op::Update,
                2 => Op::Delete,
                _ => anyhow::bail!("invalid op"),
            },
            day: day.value(i),
            version: source.value(i),
            amount: narrow.map_or_else(|| wide.unwrap().value(i), |a| i64::from(a.value(i))),
            status: status.value(i).into(),
            currency: currency.value(i).into(),
            note: notes.filter(|a| !a.is_null(i)).map(|a| a.value(i).into()),
        })?;
    }
    Ok(())
}

/// Includes conservative headroom for Arrow's aligned capacity rounding.
/// Parquet encoders, SQLite page caches and transport are separate allocations.
pub const FIXED_BYTES: usize = 8192;
pub const ROW_BYTES: usize = 512;

#[derive(Clone, Copy)]
pub struct Budget {
    capacity: usize,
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
        Ok(Self { capacity })
    }
    pub fn capacity(self) -> usize {
        self.capacity
    }
    pub fn reserved(self) -> usize {
        FIXED_BYTES + self.capacity * ROW_BYTES
    }
}

pub struct Columns {
    version: u8,
    rows: usize,
    limit: usize,
    shop: Int64Builder,
    id: Int64Builder,
    file: UInt32Builder,
    pos: Int64Builder,
    index: UInt16Builder,
    op: UInt8Builder,
    day: Int32Builder,
    source_schema: UInt8Builder,
    narrow: Int32Builder,
    wide: Int64Builder,
    status: StringBuilder,
    currency: StringBuilder,
    note: StringBuilder,
}

impl Columns {
    pub fn new(version: u8, n: usize) -> Result<Self> {
        ensure!(
            matches!(version, 1 | 2) && n > 0 && n <= 1_000_000,
            "invalid column builder dimensions"
        );
        Ok(Self {
            version,
            rows: 0,
            limit: n,
            shop: Int64Builder::with_capacity(n),
            id: Int64Builder::with_capacity(n),
            file: UInt32Builder::with_capacity(n),
            pos: Int64Builder::with_capacity(n),
            index: UInt16Builder::with_capacity(n),
            op: UInt8Builder::with_capacity(n),
            day: Int32Builder::with_capacity(n),
            source_schema: UInt8Builder::with_capacity(n),
            narrow: Int32Builder::with_capacity(if version == 1 { n } else { 0 }),
            wide: Int64Builder::with_capacity(if version == 2 { n } else { 0 }),
            status: StringBuilder::with_capacity(n, n * 32),
            currency: StringBuilder::with_capacity(n, n * 8),
            note: StringBuilder::with_capacity(
                if version == 2 { n } else { 0 },
                if version == 2 { n * 256 } else { 0 },
            ),
        })
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn push(&mut self, e: &Event) -> Result<()> {
        e.validate()?;
        ensure!(
            self.rows < self.limit && e.version <= self.version,
            "flush required before append"
        );
        self.shop.append_value(e.shop_id);
        self.id.append_value(e.id);
        self.file.append_value(e.seq.file);
        self.pos.append_value(e.seq.pos);
        self.index.append_value(e.seq.index);
        self.op.append_value(match e.op {
            Op::Insert => 0,
            Op::Update => 1,
            Op::Delete => 2,
        });
        self.day.append_value(e.day);
        self.source_schema.append_value(e.version);
        if self.version == 1 {
            self.narrow.append_value(e.amount as i32);
        } else {
            self.wide.append_value(e.amount);
            self.note.append_option(e.note.as_deref());
        }
        self.status.append_value(&e.status);
        self.currency.append_value(&e.currency);
        self.rows += 1;
        Ok(())
    }

    pub fn finish(mut self) -> Result<RecordBatch> {
        let amount: ArrayRef = if self.version == 1 {
            Arc::new(self.narrow.finish())
        } else {
            Arc::new(self.wide.finish())
        };
        let mut cols: Vec<ArrayRef> = vec![
            Arc::new(self.shop.finish()),
            Arc::new(self.id.finish()),
            Arc::new(self.file.finish()),
            Arc::new(self.pos.finish()),
            Arc::new(self.index.finish()),
            Arc::new(self.op.finish()),
            Arc::new(self.day.finish()),
            Arc::new(self.source_schema.finish()),
            amount,
            Arc::new(self.status.finish()),
            Arc::new(self.currency.finish()),
        ];
        if self.version == 2 {
            cols.push(Arc::new(self.note.finish()));
        }
        Ok(RecordBatch::try_new(schema(self.version), cols)?)
    }
}
