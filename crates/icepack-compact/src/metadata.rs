use anyhow::{Result, bail};
use parquet::file::{metadata::ParquetMetaData, statistics::Statistics};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Bound {
    Integer(i64),
    Text(String),
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct Bounds {
    pub min: Option<Bound>,
    pub max: Option<Bound>,
    pub nulls: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Content {
    Data,
    EqualityDelete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataFile {
    pub path: String,
    pub content: Content,
    pub records: u64,
    pub bytes: u64,
    pub row_groups: usize,
    pub columns: BTreeMap<String, Bounds>,
}

pub fn bounds(meta: &ParquetMetaData) -> Result<BTreeMap<String, Bounds>> {
    let mut result = BTreeMap::<String, Bounds>::new();
    for rg in meta.row_groups() {
        for col in rg.columns() {
            let name = col.column_descr().name();
            let b = result.entry(name.to_owned()).or_default();
            let Some(s) = col.statistics() else {
                bail!("missing footer statistics for {name}");
            };
            b.nulls += s.null_count_opt().unwrap_or_default();
            let (lo, hi) = match s {
                Statistics::Int32(x) => {
                    let cast = |&v: &i32| {
                        Bound::Integer(if name == "log_file" {
                            i64::from(v as u32)
                        } else {
                            i64::from(v)
                        })
                    };
                    (x.min_opt().map(cast), x.max_opt().map(cast))
                }
                Statistics::Int64(x) => (
                    x.min_opt().copied().map(Bound::Integer),
                    x.max_opt().copied().map(Bound::Integer),
                ),
                Statistics::ByteArray(x) => {
                    let cast = |v: &parquet::data_type::ByteArray| -> Result<Bound> {
                        Ok(Bound::Text(std::str::from_utf8(v.data())?.into()))
                    };
                    (
                        x.min_opt().map(cast).transpose()?,
                        x.max_opt().map(cast).transpose()?,
                    )
                }
                _ => bail!("unexpected physical type for {name}"),
            };
            if lo.is_some() && (b.min.is_none() || lo < b.min) {
                b.min = lo;
            }
            if hi > b.max {
                b.max = hi;
            }
        }
    }
    Ok(result)
}
