use crate::error::{LoomError, LoomResult};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(windows)]
use std::os::windows::fs::FileExt;

#[cfg(unix)]
use std::os::unix::fs::FileExt;

/// Pre-allocated single-file positional writer backed by `<output>.tlpart`.
/// Writes chunks directly to their final offsets, verifies size + SHA-256 on `.tlpart`
/// BEFORE publishing, and replaces `output_path` atomically with `fs::rename`.
pub struct ManagedOffsetWriter {
    file: Option<Arc<File>>,
    part_path: PathBuf,
    output_path: PathBuf,
    expected_size: u64,
    finalized: bool,
    keep_on_drop: bool,
}

impl ManagedOffsetWriter {
    /// Opens an existing `<output>.tlpart` file when safely resuming an interrupted download.
    pub fn open_existing(
        output_path: impl AsRef<Path>,
        expected_size: u64,
        keep_on_drop: bool,
    ) -> LoomResult<Self> {
        let output_path = output_path.as_ref().to_path_buf();
        let part_path = crate::storage::resume::part_path_for(&output_path);
        let file = OpenOptions::new().read(true).write(true).open(&part_path)?;
        let len = file.metadata()?.len();
        if len != expected_size {
            return Err(LoomError::Integrity(format!(
                "Cannot resume: partial file length {len} != expected {expected_size}"
            )));
        }
        Ok(Self {
            file: Some(Arc::new(file)),
            part_path,
            output_path,
            expected_size,
            finalized: false,
            keep_on_drop,
        })
    }

    pub fn create(
        output_path: impl AsRef<Path>,
        expected_size: u64,
        keep_on_drop: bool,
    ) -> LoomResult<Self> {
        let output_path = output_path.as_ref().to_path_buf();
        if let Some(parent) = output_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let part_name = match output_path.file_name() {
            Some(name) => format!("{}.tlpart", name.to_string_lossy()),
            None => "download.tlpart".to_string(),
        };
        let part_path = output_path.with_file_name(part_name);

        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&part_path)?;
        file.set_len(expected_size)?;

        Ok(Self {
            file: Some(Arc::new(file)),
            part_path,
            output_path,
            expected_size,
            finalized: false,
            keep_on_drop,
        })
    }

    pub fn handle(&self) -> FileWriteHandle {
        FileWriteHandle {
            file: Arc::clone(self.file.as_ref().expect("writer already finalized")),
        }
    }

    pub fn part_path(&self) -> &Path {
        &self.part_path
    }

    pub fn verify_sha256_before_finalize(&self, compute_hash: bool) -> LoomResult<Option<String>> {
        let file = self.file.as_ref().expect("writer already finalized");
        file.sync_all()?;
        let actual_len = file.metadata()?.len();
        if actual_len != self.expected_size {
            return Err(LoomError::Integrity(format!(
                "Size mismatch before finalize: expected {}, got {}",
                self.expected_size, actual_len
            )));
        }
        if !compute_hash {
            return Ok(None);
        }
        let (hashed_size, hex) = compute_sha256(&self.part_path)?;
        if hashed_size != self.expected_size {
            return Err(LoomError::Integrity(format!(
                "Hashed size mismatch before finalize: expected {}, got {hashed_size}",
                self.expected_size
            )));
        }
        Ok(Some(hex))
    }

    pub fn finalize(mut self) -> LoomResult<u64> {
        let file = self.file.take().expect("writer already finalized");
        file.sync_all()?;
        let actual_len = file.metadata()?.len();
        drop(file);

        if actual_len != self.expected_size {
            return Err(LoomError::Integrity(format!(
                "Size mismatch before finalize: expected {}, got {}",
                self.expected_size, actual_len
            )));
        }

        // Atomic replace without deleting an existing destination first.
        fs::rename(&self.part_path, &self.output_path)?;
        self.finalized = true;
        Ok(actual_len)
    }

    pub fn cleanup(mut self) {
        self.file.take();
        if !self.finalized {
            let _ = fs::remove_file(&self.part_path);
        }
        self.finalized = true;
    }
}

impl Drop for ManagedOffsetWriter {
    fn drop(&mut self) {
        self.file.take();
        if !self.finalized && !self.keep_on_drop {
            let _ = fs::remove_file(&self.part_path);
        }
    }
}

#[derive(Clone)]
pub struct FileWriteHandle {
    file: Arc<File>,
}

impl FileWriteHandle {
    pub fn write_all_at(&self, mut offset: u64, mut buf: &[u8]) -> std::io::Result<()> {
        while !buf.is_empty() {
            #[cfg(windows)]
            let written = self.file.seek_write(buf, offset)?;

            #[cfg(unix)]
            let written = self.file.write_at(buf, offset)?;

            #[cfg(not(any(windows, unix)))]
            let written = {
                let _ = (offset, buf);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "Positional writes not supported on this platform",
                ));
            };

            if written == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "Failed to write bytes at offset",
                ));
            }
            offset += written as u64;
            buf = &buf[written..];
        }
        Ok(())
    }
}

pub fn compute_sha256(path: impl AsRef<Path>) -> LoomResult<(u64, String)> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 256 * 1024];
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        total += n as u64;
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok((total, hex))
}
