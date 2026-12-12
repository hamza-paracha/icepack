use anyhow::{Context, Result, ensure};
use icepack_compact::DataFile;
use icepack_state::{Offset, Partition, Schema};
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
    pub(super) fn label(self) -> &'static str {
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
pub(super) struct ManifestRef {
    pub partition: Partition,
    pub version: i64,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Metadata {
    pub format: String,
    pub version: i64,
    pub parent: Option<i64>,
    pub schema_version: u64,
    pub schema: Schema,
    pub spec: Spec,
    pub manifest_list: String,
    pub stream: String,
    pub offset: Offset,
    pub applied_keys: u64,
}

/// Obtained only by following a committed head or history entry.
#[derive(Debug, Serialize)]
#[serde(transparent)]
pub struct Snapshot(Metadata);

impl std::ops::Deref for Snapshot {
    type Target = Metadata;

    fn deref(&self) -> &Metadata {
        &self.0
    }
}

impl Snapshot {
    pub(super) fn load(root: &Path, path: &str, version: i64) -> Result<Self> {
        let metadata: Metadata = load(root, path)?;
        ensure!(
            metadata.format == "icepack-local-v2",
            "unsupported snapshot format"
        );
        ensure!(
            metadata.version == version && metadata.schema_version > 0,
            "invalid snapshot identity"
        );
        Ok(Self(metadata))
    }

    pub(super) fn references(&self, root: &Path) -> Result<Vec<ManifestRef>> {
        let refs: Vec<ManifestRef> = load(root, &self.manifest_list)?;
        for reference in &refs {
            ensure!(
                reference.partition.bucket() < self.spec.buckets.get()
                    && (1..=self.version).contains(&reference.version),
                "invalid manifest reference"
            );
        }
        Ok(refs)
    }
}

impl ManifestRef {
    pub(super) fn open(&self, root: &Path) -> Result<Manifest> {
        let manifest: Manifest = load(root, &self.path)?;
        ensure!(
            manifest.version == self.version && manifest.partition == self.partition,
            "manifest identity mismatch"
        );
        Ok(manifest)
    }
}

pub(super) fn object_path(root: &Path, relative: &str) -> Result<PathBuf> {
    let path = Path::new(relative);
    ensure!(
        path.starts_with("objects") && path.components().all(|c| matches!(c, Component::Normal(_))),
        "invalid catalog object path"
    );
    Ok(root.join(path))
}

fn load<T: DeserializeOwned>(root: &Path, relative: &str) -> Result<T> {
    let path = object_path(root, relative)?;
    serde_json::from_reader(BufReader::new(
        File::open(&path).with_context(|| path.display().to_string())?,
    ))
    .with_context(|| format!("invalid metadata: {}", path.display()))
}

pub(super) fn store<T: Serialize>(root: &Path, relative: &str, value: &T) -> Result<()> {
    let file = File::create_new(object_path(root, relative)?)?;
    let mut w = BufWriter::new(file);
    serde_json::to_writer(&mut w, value)?;
    w.flush()?;
    w.get_ref().sync_all()?;
    Ok(())
}
