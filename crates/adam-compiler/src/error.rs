//! The compiler's failure type. eve throws plain `Error`s with stable message text; adam carries
//! the same messages so diagnostics and tests line up.

/// A hard compile failure with eve's message text.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct CompileError(pub String);

impl CompileError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
    pub fn message(&self) -> &str {
        &self.0
    }
}

impl From<String> for CompileError {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for CompileError {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

impl From<adam_discover::DiscoverError> for CompileError {
    fn from(value: adam_discover::DiscoverError) -> Self {
        Self(value.message())
    }
}

pub type CompileResult<T> = Result<T, CompileError>;

/// `err!("...")` builds a [`CompileError`] with `format!` arguments.
#[macro_export]
macro_rules! compile_err {
    ($($arg:tt)*) => { $crate::error::CompileError(format!($($arg)*)) };
}
