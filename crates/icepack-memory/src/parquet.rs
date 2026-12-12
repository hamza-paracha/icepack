use anyhow::{Context, Result, bail, ensure};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{Field, Schema as ArrowSchema};
use icepack_state::{Event, Kind, Op, Schema, Seq};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

pub fn encode(rows: &[Event], schema: &Schema, deletes: bool) -> Result<RecordBatch> {
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    let mut push = |id: i32, name: &str, nullable, array: ArrayRef| {
        fields.push(
            Field::new(name, array.data_type().clone(), nullable)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), id.to_string())])),
        );
        arrays.push(array);
    };
    for (id, col) in schema.fields() {
        let key = schema.keys.contains(&col.name);
        if deletes && !key {
            continue;
        }
        let values = rows
            .iter()
            .map(|e| e.row.get(&col.name).unwrap_or(&Value::Null));
        let array: ArrayRef = match col.kind {
            Kind::Boolean => Arc::new(values.map(Value::as_bool).collect::<BooleanArray>()),
            Kind::Long => Arc::new(values.map(Value::as_i64).collect::<Int64Array>()),
            Kind::Double => Arc::new(values.map(Value::as_f64).collect::<Float64Array>()),
            Kind::String => Arc::new(values.map(Value::as_str).collect::<StringArray>()),
            Kind::Json => Arc::new(
                values
                    .map(|v| (!v.is_null()).then(|| v.to_string()))
                    .collect::<StringArray>(),
            ),
            Kind::Unknown => unreachable!("unresolved columns are not physical fields"),
        };
        push(id, &col.physical(), !key, array);
    }
    if !deletes {
        push(
            1,
            "log_file",
            false,
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|e| i64::from(e.seq.file)),
            )),
        );
        push(
            2,
            "log_pos",
            false,
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|e| e.seq.pos))),
        );
        push(
            3,
            "event_index",
            false,
            Arc::new(Int32Array::from_iter_values(
                rows.iter().map(|e| i32::from(e.seq.index)),
            )),
        );
        push(
            4,
            "op",
            false,
            Arc::new(Int32Array::from_iter_values(
                rows.iter().map(|e| e.op as i32),
            )),
        );
        push(
            5,
            "schema_version",
            false,
            Arc::new(Int32Array::from_iter_values(
                rows.iter().map(|e| i32::from(e.version)),
            )),
        );
        push(
            6,
            "_icepack_day",
            false,
            Arc::new(Int32Array::from_iter_values(rows.iter().map(Event::day))),
        );
    }
    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(fields)),
        arrays,
    )?)
}

fn typed<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|a| a.as_any().downcast_ref())
        .with_context(|| format!("missing or invalid column {name:?}"))
}

enum Reader<'a> {
    Null,
    Boolean(&'a BooleanArray),
    Long(&'a Int64Array),
    Double(&'a Float64Array),
    String(&'a StringArray),
    Json(&'a StringArray),
}

impl Reader<'_> {
    fn value(&self, i: usize) -> Result<Value> {
        Ok(match self {
            Self::Boolean(a) if a.is_valid(i) => a.value(i).into(),
            Self::Long(a) if a.is_valid(i) => a.value(i).into(),
            Self::Double(a) if a.is_valid(i) => a.value(i).into(),
            Self::String(a) if a.is_valid(i) => a.value(i).into(),
            Self::Json(a) if a.is_valid(i) => serde_json::from_str(a.value(i))?,
            _ => Value::Null,
        })
    }
}

/// Both DuckDB's stream and the native Parquet reader project older files
/// onto the snapshot schema. Absent nullable columns read as null.
pub fn visit(
    batch: &RecordBatch,
    schema: &Schema,
    deletes: bool,
    mut f: impl FnMut(Event) -> Result<()>,
) -> Result<()> {
    let mut columns = Vec::with_capacity(schema.columns.len());
    for col in &schema.columns {
        let key = schema.keys.contains(&col.name);
        if deletes && !key {
            continue;
        }
        let name = col.physical();
        let array = batch.column_by_name(&name);
        ensure!(
            !key || array.is_some_and(|a| a.null_count() == 0),
            "missing or null key {name}"
        );
        let reader = match (array, col.kind) {
            (None, _) => Reader::Null,
            (_, Kind::Boolean) => Reader::Boolean(typed(batch, &name)?),
            (_, Kind::Long) => Reader::Long(typed(batch, &name)?),
            (_, Kind::Double) => Reader::Double(typed(batch, &name)?),
            (_, Kind::String) => Reader::String(typed(batch, &name)?),
            (_, Kind::Json) => Reader::Json(typed(batch, &name)?),
            (_, Kind::Unknown) => bail!("unexpected value for unresolved column {name}"),
        };
        columns.push((&col.name, reader));
    }
    let metadata = if deletes {
        None
    } else {
        Some((
            typed::<Int64Array>(batch, "log_file")?,
            typed::<Int64Array>(batch, "log_pos")?,
            typed::<Int32Array>(batch, "event_index")?,
            typed::<Int32Array>(batch, "op")?,
            typed::<Int32Array>(batch, "schema_version")?,
        ))
    };
    for i in 0..batch.num_rows() {
        let mut row = BTreeMap::new();
        for &(name, ref reader) in &columns {
            row.insert(name.clone(), reader.value(i)?);
        }
        let (seq, op, version) = if let Some((file, pos, index, op, version)) = metadata {
            let seq = Seq {
                file: file.value(i).try_into()?,
                pos: pos.value(i),
                index: index.value(i).try_into()?,
            };
            let op = Op::try_from(u8::try_from(op.value(i))?)?;
            ensure!(op != Op::Delete, "invalid data operation");
            (seq, op, version.value(i).try_into()?)
        } else {
            (
                Seq {
                    file: 0,
                    pos: 0,
                    index: 0,
                },
                Op::Delete,
                1,
            )
        };
        f(Event {
            seq,
            op,
            version,
            keys: schema.keys.clone(),
            row,
        })?;
    }
    Ok(())
}
