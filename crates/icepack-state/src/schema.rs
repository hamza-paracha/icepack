use crate::Event;
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Unknown,
    Boolean,
    Long,
    Double,
    String,
    Json,
}

impl Kind {
    fn infer(value: &Value) -> Result<Self> {
        Ok(match value {
            Value::Null => Self::Unknown,
            Value::Bool(_) => Self::Boolean,
            Value::Number(n) if n.is_i64() => Self::Long,
            Value::Number(n) if n.is_f64() => Self::Double,
            Value::Number(_) => bail!("integer outside signed 64-bit range"),
            Value::String(_) => Self::String,
            Value::Array(_) | Value::Object(_) => Self::Json,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
}

impl Column {
    pub fn physical(&self) -> String {
        let lower = self.name.to_ascii_lowercase();
        if lower.starts_with("_icepack_")
            || matches!(
                lower.as_str(),
                "log_file" | "log_pos" | "event_index" | "op" | "schema_version"
            )
        {
            format!("_icepack_{}", self.name)
        } else {
            self.name.clone()
        }
    }
}

/// Append order is persistent: a column's position determines its Parquet field id.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub keys: Vec<String>,
    pub columns: Vec<Column>,
}

impl Schema {
    fn accept_keys(&mut self, keys: &[String]) -> Result<()> {
        if self.keys.is_empty() {
            ensure!(!keys.is_empty(), "missing primary key");
            for (i, name) in keys.iter().enumerate() {
                ensure!(!keys[..i].contains(name), "duplicate key column {name:?}");
            }
            self.keys = keys.to_vec();
        }
        ensure!(
            self.keys == keys,
            "primary key changed: expected {:?}",
            self.keys
        );
        Ok(())
    }

    fn add(&mut self, name: &str, kind: Kind) -> Result<()> {
        if let Some(old) = self.columns.iter_mut().find(|c| c.name == name) {
            if old.kind == Kind::Unknown {
                old.kind = kind;
            } else {
                ensure!(
                    kind == Kind::Unknown || kind == old.kind,
                    "incompatible type for {name:?}: {:?} -> {kind:?}",
                    old.kind
                );
            }
        } else {
            ensure!(
                !name.is_empty() && !name.contains('\0'),
                "invalid column name"
            );
            ensure!(
                !self
                    .columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(name)),
                "ambiguous column name {name:?}"
            );
            self.columns.push(Column {
                name: name.into(),
                kind,
            });
        }
        Ok(())
    }

    pub fn observe(&mut self, event: &Event) -> Result<()> {
        self.accept_keys(&event.keys)?;
        for (name, value) in &event.row {
            self.add(name, Kind::infer(value)?)?;
        }
        Ok(())
    }

    pub fn extend(&mut self, incoming: &Self) -> Result<()> {
        self.accept_keys(&incoming.keys)?;
        for column in &incoming.columns {
            self.add(&column.name, column.kind)?;
        }
        Ok(())
    }

    pub fn fields(&self) -> impl Iterator<Item = (i32, &Column)> {
        (7..)
            .zip(&self.columns)
            .filter(|(_, c)| c.kind != Kind::Unknown)
    }
}
