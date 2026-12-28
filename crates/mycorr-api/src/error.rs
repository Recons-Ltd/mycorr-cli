use serde::Serialize;

/// The kind of failure, which decides the process exit code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorClass {
    Other,
    Usage,
    Auth,
    Permission,
    NotFound,
    Conflict,
    Limit,
    Retry,
    Upgrade,
}

impl ErrorClass {
    /// The exit code scripts rely on. These never change.
    #[must_use]
    pub const fn exit_code(self) -> u8 {
        match self {
            Self::Other => 1,
            Self::Usage => 2,
            Self::Auth => 3,
            Self::Permission => 4,
            Self::NotFound => 5,
            Self::Conflict => 6,
            Self::Limit => 7,
            Self::Retry => 8,
            Self::Upgrade => 9,
        }
    }
}

/// A failure as the person or script running the CLI sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    /// The HTTP status, when a server answered.
    pub status: Option<u16>,
    /// The server's `error` string when it sent one, otherwise the CLI's own.
    pub code: String,
    pub message: String,
    pub hint: Option<String>,
    pub class: ErrorClass,
}

impl ApiError {
    /// Whether the message is the server's own words, not made from its code.
    #[must_use]
    pub fn is_explained(&self) -> bool {
        self.status
            .is_some_and(|status| self.message != bare_message(status, &self.code))
    }
}

/// What to say when the server gives a code or a status and no words.
pub(crate) fn bare_message(status: u16, code: &str) -> String {
    if code == format!("http_{status}") {
        return format!("the server answered with status {status}");
    }
    format!("the server refused: {code}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_are_frozen() {
        let codes = [
            (ErrorClass::Other, 1),
            (ErrorClass::Usage, 2),
            (ErrorClass::Auth, 3),
            (ErrorClass::Permission, 4),
            (ErrorClass::NotFound, 5),
            (ErrorClass::Conflict, 6),
            (ErrorClass::Limit, 7),
            (ErrorClass::Retry, 8),
            (ErrorClass::Upgrade, 9),
        ];
        for (class, code) in codes {
            assert_eq!(class.exit_code(), code, "{class:?}");
        }
    }
}
