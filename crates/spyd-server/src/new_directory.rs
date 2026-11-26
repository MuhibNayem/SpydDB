//! Exclusive ownership of an unpublished directory. Failed operations only
//! clean up a directory they successfully created, never a pre-existing entry.
use std::path::{Path, PathBuf};
pub(crate) struct NewDirectory {
    path: PathBuf,
    keep: bool,
}
impl NewDirectory {
    pub(crate) fn create(path: &Path) -> std::io::Result<Self> {
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(path)?;
        Ok(Self {
            path: path.to_owned(),
            keep: false,
        })
    }
    pub(crate) fn remove(mut self) -> std::io::Result<()> {
        std::fs::remove_dir(&self.path)?;
        self.keep = true;
        Ok(())
    }

    pub(crate) fn keep(mut self) {
        self.keep = true;
    }
}
impl Drop for NewDirectory {
    fn drop(&mut self) {
        if !self.keep {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}
