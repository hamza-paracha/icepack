//! Publishes an icepack warehouse as an Apache Iceberg v2 table.
//!
//! The Parquet files are left where they are. Only Iceberg metadata is
//! written, under `<warehouse>/metadata/`, so any Iceberg reader (DuckDB,
//! Amazon Athena) can query the same snapshots icepack committed.

mod avro;

use anyhow::{Context, Result, ensure};
use avro::Value;
use icepack_commit::{Catalog, Manifest, Snapshot};
use icepack_compact::{Bound, Content, DataFile};
use icepack_state::{Kind, Schema};
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde::Serialize;
use serde_json::{Value as Json, json};
use std::{collections::BTreeSet, fs, path::Path, time::UNIX_EPOCH};

const DAY: i32 = 6;
const PARTITION_FIELD: i32 = 1000;

#[derive(Debug, Serialize)]
pub struct Export {
    pub format_version: u8,
    pub location: String,
    pub metadata_location: String,
    pub snapshots: usize,
    pub current_snapshot_id: i64,
    pub data_files: usize,
    pub delete_files: usize,
}

/// Writes Iceberg metadata for every committed snapshot. `location` is the
/// URI readers will see the warehouse at; it defaults to the local path.
pub fn export(root: &Path, location: Option<&str>) -> Result<Export> {
    let location = match location {
        Some(uri) => uri.trim_end_matches('/').to_owned(),
        None => {
            let path = root.canonicalize()?;
            format!(
                "file://{}",
                path.to_str().context("non-UTF-8 warehouse path")?
            )
        }
    };
    let catalog = Catalog::open(root)?;
    let head = catalog.snapshot(None)?.context("no committed snapshot")?;
    let dir = root.join("metadata");
    fs::create_dir_all(&dir)?;

    let mut schemas = Vec::new();
    let spec = json!([{"name":"_icepack_day","transform":"identity","source-id":DAY,"field-id":PARTITION_FIELD}]);
    let mut snapshots = Vec::new();
    let mut log = Vec::new();
    let mut uuid = String::new();
    let mut clock = 0;
    let mut checked = BTreeSet::new();
    let (mut data_files, mut delete_files) = (0, 0);
    for version in 1..=head.version {
        let snapshot = catalog
            .snapshot(Some(version))?
            .context("unknown snapshot")?;
        let fields = Fields::new(&snapshot.schema);
        let schema_id = snapshot.schema_version - 1;
        let schema = fields.schema(schema_id);
        if schemas.last() != Some(&schema) {
            schemas.push(schema.clone());
        }
        if version == 1 {
            // The first object generation never changes, so the table keeps
            // its identity across repeated exports.
            uuid = snapshot
                .manifest_list
                .split('/')
                .nth(1)
                .unwrap_or_default()
                .to_owned();
        }
        clock = clock.max(committed_ms(root, &snapshot)?);
        let manifests = catalog.manifests(&snapshot)?;
        // One writer produces every file of a generation, so one footer per
        // generation shows whether its files carry field ids.
        for m in manifests.iter().filter(|m| m.version == version) {
            if let Some(file) = m.files.first().filter(|_| checked.insert(m.version)) {
                ensure!(
                    has_field_ids(&root.join(&file.path))?,
                    "snapshot {version} has Parquet files without Iceberg field ids; \
                     re-ingest the stream into a new warehouse"
                );
            }
        }
        (data_files, delete_files) = (0, 0);
        let mut list = Vec::new();
        for (content, name) in [
            (Content::Data, "data"),
            (Content::EqualityDelete, "deletes"),
        ] {
            let entries: Vec<_> = manifests
                .iter()
                .flat_map(|m| m.files.iter().map(move |f| (m, f)))
                .filter(|(_, f)| f.content == content)
                .collect();
            if entries.is_empty() {
                continue;
            }
            match content {
                Content::Data => data_files = entries.len(),
                Content::EqualityDelete => delete_files = entries.len(),
            }
            let file = format!("manifest-{version}-{name}.avro");
            let bytes = avro::container(
                &entry_schema(),
                &[
                    ("schema", schema.to_string()),
                    ("schema-id", schema_id.to_string()),
                    ("partition-spec", spec.to_string()),
                    ("partition-spec-id", "0".into()),
                    ("format-version", "2".into()),
                    ("content", name.into()),
                ],
                &entries
                    .iter()
                    .map(|(m, f)| entry(&location, version, m, f, &fields))
                    .collect::<Result<Vec<_>>>()?,
            );
            fs::write(dir.join(&file), &bytes)?;
            let added: Vec<_> = entries
                .iter()
                .filter(|(m, _)| m.version == version)
                .collect();
            let rows = |added: bool| {
                entries
                    .iter()
                    .filter(|(m, _)| (m.version == version) == added)
                    .map(|(_, f)| f.records as i64)
                    .sum()
            };
            list.push(Value::Record(vec![
                Value::Text(format!("{location}/metadata/{file}")),
                Value::Int(bytes.len() as i64),
                Value::Int(0),
                Value::Int((content == Content::EqualityDelete).into()),
                Value::Int(version),
                Value::Int(
                    entries
                        .iter()
                        .map(|(m, _)| m.version)
                        .min()
                        .unwrap_or(version),
                ),
                Value::Int(version),
                Value::Int(added.len() as i64),
                Value::Int((entries.len() - added.len()) as i64),
                Value::Int(0),
                Value::Int(rows(true)),
                Value::Int(rows(false)),
                Value::Int(0),
            ]));
        }
        let file = format!("snap-{version}.avro");
        fs::write(
            dir.join(&file),
            avro::container(
                &list_schema(),
                &[
                    ("format-version", "2".into()),
                    ("snapshot-id", version.to_string()),
                    ("sequence-number", version.to_string()),
                ],
                &list,
            ),
        )?;
        let mut entry = json!({
            "snapshot-id": version,
            "sequence-number": version,
            "timestamp-ms": clock,
            "manifest-list": format!("{location}/metadata/{file}"),
            "summary": {
                "operation": "overwrite",
                "icepack.stream": snapshot.stream,
                "icepack.offset": snapshot.offset.get().to_string(),
            },
            "schema-id": schema_id,
        });
        if let Some(parent) = snapshot.parent {
            entry["parent-snapshot-id"] = parent.into();
        }
        snapshots.push(entry);
        log.push(json!({"timestamp-ms": clock, "snapshot-id": version}));
    }
    ensure!(
        uuid::Uuid::parse_str(&uuid).is_ok(),
        "invalid object path in snapshot 1"
    );

    let name = format!("v{}.metadata.json", head.version);
    let metadata = json!({
        "format-version": 2,
        "table-uuid": uuid,
        "location": location,
        "last-sequence-number": head.version,
        "last-updated-ms": clock,
        "last-column-id": 6 + head.schema.columns.len(),
        "current-schema-id": head.schema_version - 1,
        "schemas": schemas,
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": spec}],
        "last-partition-id": PARTITION_FIELD,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"write.format.default": "parquet"},
        "current-snapshot-id": head.version,
        "refs": {"main": {"snapshot-id": head.version, "type": "branch"}},
        "snapshots": snapshots,
        "snapshot-log": log,
        "metadata-log": [],
    });
    fs::write(dir.join(&name), serde_json::to_vec_pretty(&metadata)?)?;
    // Readers that are given the table directory follow this pointer, so it
    // moves last and atomically.
    let hint = dir.join("version-hint.text");
    fs::write(hint.with_extension("tmp"), head.version.to_string())?;
    fs::rename(hint.with_extension("tmp"), hint)?;
    Ok(Export {
        format_version: 2,
        metadata_location: format!("{location}/metadata/{name}"),
        location,
        snapshots: head.version as usize,
        current_snapshot_id: head.version,
        data_files,
        delete_files,
    })
}

fn has_field_ids(path: &Path) -> Result<bool> {
    let reader = SerializedFileReader::new(fs::File::open(path)?)?;
    let schema = reader.metadata().file_metadata().schema_descr();
    Ok(schema.column(0).self_type().get_basic_info().has_id())
}

fn committed_ms(root: &Path, snapshot: &Snapshot) -> Result<i64> {
    let object = Path::new(&snapshot.manifest_list).with_file_name("snapshot.json");
    let modified = fs::metadata(root.join(object))?.modified()?;
    Ok(modified.duration_since(UNIX_EPOCH)?.as_millis() as i64)
}

struct Fields {
    columns: Vec<(i32, String, &'static str)>,
    keys: Vec<i32>,
}

impl Fields {
    fn new(schema: &Schema) -> Self {
        let mut columns = vec![
            (1, "log_file".into(), "long"),
            (2, "log_pos".into(), "long"),
            (3, "event_index".into(), "int"),
            (4, "op".into(), "int"),
            (5, "schema_version".into(), "int"),
            (DAY, "_icepack_day".into(), "int"),
        ];
        let mut keys = Vec::new();
        for (id, col) in schema.fields() {
            let ty = match col.kind {
                Kind::Boolean => "boolean",
                Kind::Long => "long",
                Kind::Double => "double",
                Kind::String | Kind::Json => "string",
                Kind::Unknown => continue,
            };
            if schema.keys.contains(&col.name) {
                keys.push(id);
            }
            columns.push((id, col.physical(), ty));
        }
        Self { columns, keys }
    }

    fn schema(&self, schema_id: u64) -> Json {
        let fields: Vec<_> = self.columns.iter().map(|(id, name, ty)| {
            json!({"id":id,"name":name,"required": *id <= DAY || self.keys.contains(id),"type":ty})
        }).collect();
        json!({"type":"struct","schema-id":schema_id,"identifier-field-ids":self.keys,"fields":fields})
    }
}

fn entry(
    location: &str,
    version: i64,
    manifest: &Manifest,
    file: &DataFile,
    fields: &Fields,
) -> Result<Value> {
    let (mut nulls, mut lower, mut upper) = (Vec::new(), Vec::new(), Vec::new());
    for &(id, ref name, ty) in &fields.columns {
        let Some(bounds) = file.columns.get(name) else {
            continue;
        };
        let pair = |v: Value| Value::Record(vec![Value::Int(id.into()), v]);
        nulls.push(pair(Value::Int(bounds.nulls as i64)));
        for (bound, out) in [(&bounds.min, &mut lower), (&bounds.max, &mut upper)] {
            out.extend(
                match bound {
                    Some(Bound::Integer(n)) if ty == "int" => Some(
                        i32::try_from(*n)
                            .context("bound exceeds int")?
                            .to_le_bytes()
                            .to_vec(),
                    ),
                    Some(Bound::Integer(n)) => Some(n.to_le_bytes().to_vec()),
                    Some(Bound::Text(s)) => Some(s.clone().into_bytes()),
                    None => None,
                }
                .map(|b| pair(Value::Bytes(b))),
            );
        }
    }
    let deletes = file.content == Content::EqualityDelete;
    Ok(Value::Record(vec![
        // 1 = added by this snapshot, 0 = carried over from an older one.
        Value::Int((manifest.version == version).into()),
        Value::Int(manifest.version).some(),
        // Equality deletes apply to data files with a lower sequence number,
        // which is exactly icepack's "deletes affect strictly older files".
        Value::Int(manifest.version).some(),
        Value::Int(manifest.version).some(),
        Value::Record(vec![
            Value::Int(if deletes { 2 } else { 0 }),
            Value::Text(format!("{location}/{}", file.path)),
            Value::Text("PARQUET".into()),
            Value::Record(vec![Value::Int(manifest.partition.day().into()).some()]),
            Value::Int(file.records as i64),
            Value::Int(file.bytes as i64),
            Value::Array(nulls).some(),
            Value::Array(lower).some(),
            Value::Array(upper).some(),
            Value::optional(deletes.then(|| {
                Value::Array(
                    fields
                        .keys
                        .iter()
                        .map(|id| Value::Int((*id).into()))
                        .collect(),
                )
            })),
        ]),
    ]))
}

fn field(id: i32, name: &str, ty: Json) -> Json {
    json!({"name":name,"type":ty,"field-id":id})
}

fn optional(id: i32, name: &str, ty: Json) -> Json {
    json!({"name":name,"type":["null",ty],"default":null,"field-id":id})
}

fn int_map(name: &str, key: i32, value: i32, ty: &str) -> Json {
    json!({"type":"array","logicalType":"map","items":{
        "type":"record","name":name,
        "fields":[field(key, "key", "int".into()), field(value, "value", ty.into())],
    }})
}

fn entry_schema() -> Json {
    let partition = json!({"type":"record","name":"r102","fields":[
        optional(PARTITION_FIELD, "_icepack_day", "int".into()),
    ]});
    let data_file = json!({"type":"record","name":"r2","fields":[
        field(134, "content", "int".into()),
        field(100, "file_path", "string".into()),
        field(101, "file_format", "string".into()),
        field(102, "partition", partition),
        field(103, "record_count", "long".into()),
        field(104, "file_size_in_bytes", "long".into()),
        optional(110, "null_value_counts", int_map("k121_v122", 121, 122, "long")),
        optional(125, "lower_bounds", int_map("k126_v127", 126, 127, "bytes")),
        optional(128, "upper_bounds", int_map("k129_v130", 129, 130, "bytes")),
        optional(135, "equality_ids", json!({"type":"array","items":"int","element-id":136})),
    ]});
    json!({"type":"record","name":"manifest_entry","fields":[
        field(0, "status", "int".into()),
        optional(1, "snapshot_id", "long".into()),
        optional(3, "sequence_number", "long".into()),
        optional(4, "file_sequence_number", "long".into()),
        field(2, "data_file", data_file),
    ]})
}

fn list_schema() -> Json {
    let fields = [
        (500, "manifest_path", "string"),
        (501, "manifest_length", "long"),
        (502, "partition_spec_id", "int"),
        (517, "content", "int"),
        (515, "sequence_number", "long"),
        (516, "min_sequence_number", "long"),
        (503, "added_snapshot_id", "long"),
        (504, "added_files_count", "int"),
        (505, "existing_files_count", "int"),
        (506, "deleted_files_count", "int"),
        (512, "added_rows_count", "long"),
        (513, "existing_rows_count", "long"),
        (514, "deleted_rows_count", "long"),
    ];
    json!({"type":"record","name":"manifest_file","fields":
        fields.iter().map(|(id, name, ty)| field(*id, name, (*ty).into())).collect::<Vec<_>>()})
}
