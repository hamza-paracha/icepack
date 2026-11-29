use anyhow::{Context, Result};
use fs2::FileExt;
use std::{collections::BTreeSet, fs, path::Path};

use crate::{Catalog, lease};

pub fn orphans(root: &Path, apply: bool) -> Result<Vec<String>> {
    let catalog = Catalog::open(root)?;
    let guard = lease(root)?;
    FileExt::try_lock_exclusive(&guard)
        .context("garbage collection requires all writers to be idle")?;
    let known = catalog
        .db
        .prepare("SELECT object FROM history")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<BTreeSet<String>, _>>()?;
    let mut found = Vec::new();
    for entry in fs::read_dir(root.join("objects"))? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.file_type()?.is_dir()
            && uuid::Uuid::parse_str(&name)
                .is_ok_and(|u| u.get_version_num() == 4 && u.to_string() == name)
            && !known.contains(&name)
        {
            found.push(name);
        }
    }
    found.sort();
    if apply {
        for id in &found {
            fs::remove_dir_all(root.join("objects").join(id))?;
        }
        fs::File::open(root.join("objects"))?.sync_all()?;
    }
    Ok(found)
}
