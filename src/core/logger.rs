use std::fmt;

/// Minimum severity level for [`Logger`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum LogLevel {
    /// Detailed diagnostic messages.
    Debug,
    /// Informational lifecycle events.
    Info,
    /// Recoverable issues and unexpected conditions.
    #[default]
    Warn,
    /// Errors requiring attention.
    Error,
}

/// Prefixed logger that filters by [`LogLevel`] and forwards to `tracing`.
#[derive(Clone, Debug)]
pub struct Logger {
    /// Prefix prepended to emitted messages.
    pub prefix: String,
    /// Minimum level to emit; lower levels are dropped.
    pub level: LogLevel,
}

impl Logger {
    /// Creates a new logger with the given prefix and minimum level.
    pub fn new(prefix: impl Into<String>, level: LogLevel) -> Self {
        Self {
            prefix: prefix.into(),
            level,
        }
    }

    /// Emits a debug record if `self.level <= LogLevel::Debug`.
    pub fn debug(&self, message: impl fmt::Display) {
        if self.level <= LogLevel::Debug {
            tracing::debug!("{}: {message}", self.prefix);
        }
    }

    /// Emits an info record if `self.level <= LogLevel::Info`.
    pub fn info(&self, message: impl fmt::Display) {
        if self.level <= LogLevel::Info {
            tracing::info!("{}: {message}", self.prefix);
        }
    }

    /// Emits a warning record if `self.level <= LogLevel::Warn`.
    pub fn warn(&self, message: impl fmt::Display) {
        if self.level <= LogLevel::Warn {
            tracing::warn!("{}: {message}", self.prefix);
        }
    }

    /// Emits an error record if `self.level <= LogLevel::Error`.
    pub fn error(&self, message: impl fmt::Display) {
        if self.level <= LogLevel::Error {
            tracing::error!("{}: {message}", self.prefix);
        }
    }
}

/// Strips credentials (`user[:pass]@`), query (`?...`), and fragment (`#...`) from a URL for safe logging.
pub fn loggable_url(url: &str) -> String {
    let cut = url.find(['?', '#']).unwrap_or(url.len());
    let base = &url[..cut];

    let Some(scheme_end) = base.find("://") else {
        return base.to_owned();
    };
    let after_scheme = scheme_end + 3;
    let authority_end = base[after_scheme..]
        .find('/')
        .map_or(base.len(), |i| after_scheme + i);
    let authority = &base[after_scheme..authority_end];

    if let Some(at) = authority.rfind('@') {
        format!(
            "{}{}",
            &base[..after_scheme],
            &base[after_scheme + at + 1..]
        )
    } else {
        base.to_owned()
    }
}
