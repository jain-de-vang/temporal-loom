use std::fmt;

#[derive(Debug)]
pub enum LoomError {
    Config(String),
    NoAdapters(String),
    Network(String),
    Http(String),
    RateLimited {
        message: String,
        retry_after_ms: Option<u64>,
    },
    RangeNotSupported(String),
    ValidatorMismatch(String),
    Integrity(String),
    QuotaExceeded(String),
    Io(std::io::Error),
    Cancelled,
    AllAttemptsFailed(String),
}

impl LoomError {
    /// Returns true for errors that must terminate the entire download immediately
    /// (unless a peer cancellation is already handled safely).
    pub fn is_fatal_for_download(&self) -> bool {
        matches!(
            self,
            LoomError::ValidatorMismatch(_)
                | LoomError::RangeNotSupported(_)
                | LoomError::Integrity(_)
                | LoomError::QuotaExceeded(_)
                | LoomError::Cancelled
                | LoomError::Io(_)
        )
    }

    /// Errors that must never be swallowed even when racing with peer cancellation.
    pub fn is_hard_fatal(&self) -> bool {
        matches!(
            self,
            LoomError::ValidatorMismatch(_)
                | LoomError::RangeNotSupported(_)
                | LoomError::Integrity(_)
                | LoomError::Io(_)
        )
    }

    pub fn clone_preserving_variant(&self) -> Self {
        match self {
            LoomError::Config(m) => LoomError::Config(m.clone()),
            LoomError::NoAdapters(m) => LoomError::NoAdapters(m.clone()),
            LoomError::Network(m) => LoomError::Network(m.clone()),
            LoomError::Http(m) => LoomError::Http(m.clone()),
            LoomError::RateLimited {
                message,
                retry_after_ms,
            } => LoomError::RateLimited {
                message: message.clone(),
                retry_after_ms: *retry_after_ms,
            },
            LoomError::RangeNotSupported(m) => LoomError::RangeNotSupported(m.clone()),
            LoomError::ValidatorMismatch(m) => LoomError::ValidatorMismatch(m.clone()),
            LoomError::Integrity(m) => LoomError::Integrity(m.clone()),
            LoomError::QuotaExceeded(m) => LoomError::QuotaExceeded(m.clone()),
            LoomError::Io(e) => LoomError::Io(std::io::Error::new(e.kind(), e.to_string())),
            LoomError::Cancelled => LoomError::Cancelled,
            LoomError::AllAttemptsFailed(m) => LoomError::AllAttemptsFailed(m.clone()),
        }
    }
}

impl fmt::Display for LoomError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LoomError::Config(msg) => write!(f, "Configuration error: {msg}"),
            LoomError::NoAdapters(msg) => write!(f, "No usable network adapters: {msg}"),
            LoomError::Network(msg) => write!(f, "Network error: {msg}"),
            LoomError::Http(msg) => write!(f, "HTTP error: {msg}"),
            LoomError::RateLimited { message, .. } => write!(f, "Rate limited: {message}"),
            LoomError::RangeNotSupported(msg) => {
                write!(f, "Server does not support HTTP byte ranges: {msg}")
            }
            LoomError::ValidatorMismatch(msg) => {
                write!(
                    f,
                    "Remote file changed during download (aborting for integrity): {msg}"
                )
            }
            LoomError::Integrity(msg) => write!(f, "File integrity error: {msg}"),
            LoomError::QuotaExceeded(msg) => write!(f, "Data quota exceeded: {msg}"),
            LoomError::Io(err) => write!(f, "I/O error: {err}"),
            LoomError::Cancelled => write!(f, "Download cancelled."),
            LoomError::AllAttemptsFailed(msg) => write!(f, "Download failed: {msg}"),
        }
    }
}

impl std::error::Error for LoomError {}

impl From<std::io::Error> for LoomError {
    fn from(value: std::io::Error) -> Self {
        LoomError::Io(value)
    }
}

pub type LoomResult<T> = Result<T, LoomError>;
