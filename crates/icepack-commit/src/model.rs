use anyhow::{Context, Result, ensure};
use icepack_compact::DataFile;
use icepack_state::Partition;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::File,
    io::{BufReader, BufWriter, Write},
    num::NonZeroU16,
    path::{Component, Path, PathBuf},
};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum Mode {
    CopyOnWrite,
    MergeOnRead,
}

impl Mode {
    pub fn label(self) -> &'static str {
        match self {
            Self::CopyOnWrite => "copy-on-write",
            Self::MergeOnRead => "merge-on-read",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Eq, PartialEq)]
pub struct Spec {
    pub buckets: NonZeroU16,
    pub mode: Mode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub partition: Partition,
    pub version: i64,
    pub files: Vec<DataFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestRef {
    pub partition: Partition,
    pub version: i64,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub format: String,
    pub version: i64,
    pub parent: Option<i64>,
    pub schema_version: u8,
    pub spec: Spec,
    pub manifest_list: String,
    pub stream: String,
    pub offset: i64,
    pub applied_keys: u64,
}

pub fn object_path(root: &Path, relative: &str) -> Result<PathBuf> {
    let path = Path::new(relative);
    ensure!(
        path.starts_with("objects") && path.components().all(|c| matches!(c, Component::Normal(_))),
        "invalid catalog object path"
    );
    Ok(root.join(path))
}

pub fn load<T: DeserializeOwned>(root: &Path, relative: &str) -> Result<T> {
    let path = object_path(root, relative)?;
    serde_json::from_reader(BufReader::new(
        File::open(&path).with_context(|| path.display().to_string())?,
    ))
    .with_context(|| format!("invalid metadata: {}", path.display()))
}

pub fn store<T: Serialize>(root: &Path, relative: &str, value: &T) -> Result<()> {
    let file = File::create_new(object_path(root, relative)?)?;
    let mut w = BufWriter::new(file);
    serde_json::to_writer(&mut w, value)?;
    w.flush()?;
    w.get_ref().sync_all()?;
    Ok(())
}
