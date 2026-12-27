use std::fs::File;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use anyhow::{Context, Result, ensure};

pub(crate) fn open_private(path: &Path) -> Result<File> {
    let file =
        File::open(path).with_context(|| format!("Cannot open key file {}", path.display()))?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file(),
        "Expected a regular key file at {}",
        path.display()
    );
    ensure!(
        metadata.permissions().mode() & 0o077 == 0,
        "Restrict key file access to its owner with chmod 600 {}",
        path.display()
    );
    Ok(file)
}
