use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_LOG_ENTRIES: usize = 300;

#[derive(Debug, Clone)]
pub struct LogEntry {
    pub timestamp_secs: u64,
    pub level: &'static str,
    pub source: &'static str,
    pub message: String,
}

#[derive(Clone, Default)]
pub struct LogBuffer {
    entries: Arc<Mutex<VecDeque<LogEntry>>>,
}

impl LogBuffer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&self, level: &'static str, source: &'static str, message: impl Into<String>) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        if let Ok(mut q) = self.entries.lock() {
            if q.len() >= MAX_LOG_ENTRIES {
                q.pop_front();
            }
            q.push_back(LogEntry {
                timestamp_secs: ts,
                level,
                source,
                message: message.into(),
            });
        }
    }

    pub fn info(&self, source: &'static str, message: impl Into<String>) {
        self.push("INFO", source, message);
    }

    pub fn warn(&self, source: &'static str, message: impl Into<String>) {
        self.push("WARN", source, message);
    }

    pub fn error(&self, source: &'static str, message: impl Into<String>) {
        self.push("ERROR", source, message);
    }

    pub fn snapshot(&self) -> Vec<LogEntry> {
        self.entries
            .lock()
            .map(|q| q.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn clear(&self) {
        if let Ok(mut q) = self.entries.lock() {
            q.clear();
        }
    }
}
