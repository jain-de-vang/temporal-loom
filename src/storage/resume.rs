//! Safe cross-session resume metadata (`<output>.tlmeta`).
//!
//! Resume is ONLY permitted when:
//! 1. The remote server supplies a strong validator (`ETag` without `W/` prefix, or `Last-Modified`),
//! 2. The re-probed `total_size`, `download_size`, `etag`, and `last_modified` match EXACTLY,
//! 3. The existing `<output>.tlpart` file matches `download_size`.
//!
//! After all remaining chunks finish, Temporal Loom still runs full contiguous coverage and
//! full SHA-256 verification before renaming `.tlpart` to the final path.

use crate::error::{LoomError, LoomResult};
use crate::http::RemoteFileInfo;
use crate::settings::{json_esc, json_unesc};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeManifest {
    pub url: String,
    pub total_size: u64,
    pub download_size: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub chunk_size: u64,
    pub completed_ranges: Vec<(u64, u64)>,
}

pub fn meta_path_for(output_path: impl AsRef<Path>) -> PathBuf {
    let p = output_path.as_ref();
    let name = match p.file_name() {
        Some(n) => format!("{}.tlmeta", n.to_string_lossy()),
        None => "download.tlmeta".to_string(),
    };
    p.with_file_name(name)
}

pub fn part_path_for(output_path: impl AsRef<Path>) -> PathBuf {
    let p = output_path.as_ref();
    let name = match p.file_name() {
        Some(n) => format!("{}.tlpart", n.to_string_lossy()),
        None => "download.tlpart".to_string(),
    };
    p.with_file_name(name)
}

impl ResumeManifest {
    pub fn can_safely_resume(
        &self,
        remote: &RemoteFileInfo,
        expected_part_len: u64,
    ) -> Result<(), String> {
        let has_validator = self
            .etag
            .as_deref()
            .map(|e| !e.is_empty() && !e.starts_with("W/") && !e.starts_with("w/"))
            .unwrap_or(false)
            || self.last_modified.is_some();
        if !has_validator {
            return Err("Server does not provide a strong ETag or Last-Modified validator.".into());
        }
        if self.total_size != remote.total_size {
            return Err(format!(
                "Remote total size changed ({} -> {}).",
                self.total_size, remote.total_size
            ));
        }
        if self.download_size != remote.size || expected_part_len != remote.size {
            return Err("Local partial file size does not match requested download size.".into());
        }
        if self.etag != remote.etag {
            return Err("Remote ETag changed since partial download was saved.".into());
        }
        if self.last_modified != remote.last_modified {
            return Err("Remote Last-Modified changed since partial download was saved.".into());
        }
        Ok(())
    }

    pub fn save(&self, output_path: impl AsRef<Path>) -> LoomResult<()> {
        let path = meta_path_for(output_path);
        let etag_s = self
            .etag
            .as_deref()
            .map(|s| format!("\"{}\"", json_esc(s)))
            .unwrap_or_else(|| "null".into());
        let lm_s = self
            .last_modified
            .as_deref()
            .map(|s| format!("\"{}\"", json_esc(s)))
            .unwrap_or_else(|| "null".into());
        let ranges: Vec<String> = self
            .completed_ranges
            .iter()
            .map(|(s, e)| format!("\"{s}-{e}\""))
            .collect();
        let json = format!(
            "{{\n  \"url\": \"{}\",\n  \"total_size\": {},\n  \"download_size\": {},\n  \"etag\": {etag_s},\n  \"last_modified\": {lm_s},\n  \"chunk_size\": {},\n  \"completed_ranges\": [{}]\n}}\n",
            json_esc(&self.url),
            self.total_size,
            self.download_size,
            self.chunk_size,
            ranges.join(", ")
        );
        fs::write(path, json).map_err(LoomError::Io)
    }

    pub fn load(output_path: impl AsRef<Path>) -> Option<Self> {
        let path = meta_path_for(output_path);
        let text = fs::read_to_string(path).ok()?;
        let url = find_str(&text, "url")?;
        let total_size = find_u64(&text, "total_size")?;
        let download_size = find_u64(&text, "download_size")?;
        let chunk_size = find_u64(&text, "chunk_size")?;
        let etag = find_str(&text, "etag");
        let last_modified = find_str(&text, "last_modified");
        let mut completed_ranges = Vec::new();
        if let Some(arr) = find_bracket(&text, "completed_ranges") {
            for item in arr.split(',') {
                let cleaned = item.trim().trim_matches('"');
                if let Some((s, e)) = cleaned.split_once('-') {
                    if let (Ok(start), Ok(end)) = (s.trim().parse::<u64>(), e.trim().parse::<u64>())
                    {
                        if start <= end {
                            completed_ranges.push((start, end));
                        }
                    }
                }
            }
        }
        Some(Self {
            url,
            total_size,
            download_size,
            etag,
            last_modified,
            chunk_size,
            completed_ranges,
        })
    }

    pub fn remove(output_path: impl AsRef<Path>) {
        let _ = fs::remove_file(meta_path_for(output_path));
    }
}

fn find_val<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("\"{key}\"");
    let pos = text.find(&needle)? + needle.len();
    Some(text[pos..].trim_start().strip_prefix(':')?.trim_start())
}

fn find_u64(text: &str, key: &str) -> Option<u64> {
    let v = find_val(text, key)?;
    let digits: String = v.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse::<u64>().ok()
}

fn find_str(text: &str, key: &str) -> Option<String> {
    let v = find_val(text, key)?;
    if v.starts_with("null") {
        return None;
    }
    let inner = v.strip_prefix('"')?;
    let mut out = String::new();
    let mut esc = false;
    for ch in inner.chars() {
        if esc {
            out.push('\\');
            out.push(ch);
            esc = false;
        } else if ch == '\\' {
            esc = true;
        } else if ch == '"' {
            return Some(json_unesc(&out));
        } else {
            out.push(ch);
        }
    }
    None
}

fn find_bracket<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let v = find_val(text, key)?.strip_prefix('[')?;
    let end = v.find(']')?;
    Some(&v[..end])
}
