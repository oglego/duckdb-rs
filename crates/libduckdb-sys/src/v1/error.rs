use super::{
    duckdb_error_type, duckdb_error_type_DUCKDB_ERROR_CONSTRAINT, duckdb_error_type_DUCKDB_ERROR_HTTP, duckdb_state,
};
use std::{error, fmt};

/// Error Codes
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorCode {
    /// Internal logic error in SQLite
    InternalMalfunction,
    /// Access permission denied
    PermissionDenied,
    /// Callback routine requested an abort
    OperationAborted,
    /// The database file is locked
    DatabaseBusy,
    /// A table in the database is locked
    DatabaseLocked,
    /// A malloc() failed
    OutOfMemory,
    /// Attempt to write a readonly database
    ReadOnly,
    /// Operation terminated by sqlite3_interrupt()
    OperationInterrupted,
    /// Some kind of disk I/O error occurred
    SystemIoFailure,
    /// The database disk image is malformed
    DatabaseCorrupt,
    /// Unknown opcode in sqlite3_file_control()
    NotFound,
    /// Insertion failed because database is full
    DiskFull,
    /// Unable to open the database file
    CannotOpen,
    /// Database lock protocol error
    FileLockingProtocolFailed,
    /// The database schema changed
    SchemaChanged,
    /// String or BLOB exceeds size limit
    TooBig,
    /// Abort due to constraint violation
    ConstraintViolation,
    /// Data type mismatch
    TypeMismatch,
    /// Library used incorrectly
    ApiMisuse,
    /// Uses OS features not supported on host
    NoLargeFileSupport,
    /// Authorization denied
    AuthorizationForStatementDenied,
    /// 2nd parameter to sqlite3_bind out of range
    ParameterOutOfRange,
    /// File opened that is not a database file
    NotADatabase,
    /// HTTP request failed
    Http,
    /// SQL error or missing database
    Unknown,
}

impl ErrorCode {
    pub fn from_duckdb_error_type(error_type: duckdb_error_type) -> Self {
        match error_type {
            duckdb_error_type_DUCKDB_ERROR_HTTP => Self::Http,
            duckdb_error_type_DUCKDB_ERROR_CONSTRAINT => Self::ConstraintViolation,
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    pub code: ErrorCode,
    pub extended_code: duckdb_state,
}

impl Error {
    pub fn new(result_code: duckdb_state) -> Self {
        Self {
            code: ErrorCode::Unknown,
            extended_code: result_code,
        }
    }

    pub fn with_error_type(result_code: duckdb_state, error_type: duckdb_error_type) -> Self {
        Self {
            code: ErrorCode::from_duckdb_error_type(error_type),
            extended_code: result_code,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Error code {}: {}",
            self.extended_code,
            code_to_str(self.extended_code)
        )
    }
}

impl error::Error for Error {
    fn description(&self) -> &str {
        code_to_str(self.extended_code)
    }
}

pub fn code_to_str(_: duckdb_state) -> &'static str {
    "Unknown error code"
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v1::{duckdb_error_type_DUCKDB_ERROR_CATALOG, duckdb_error_type_DUCKDB_ERROR_INVALID};

    #[test]
    fn maps_duckdb_error_types() {
        assert_eq!(
            ErrorCode::from_duckdb_error_type(duckdb_error_type_DUCKDB_ERROR_HTTP),
            ErrorCode::Http
        );
        assert_eq!(
            ErrorCode::from_duckdb_error_type(duckdb_error_type_DUCKDB_ERROR_CONSTRAINT),
            ErrorCode::ConstraintViolation
        );
        assert_eq!(
            ErrorCode::from_duckdb_error_type(duckdb_error_type_DUCKDB_ERROR_CATALOG),
            ErrorCode::Unknown
        );
        assert_eq!(
            ErrorCode::from_duckdb_error_type(duckdb_error_type_DUCKDB_ERROR_INVALID),
            ErrorCode::Unknown
        );
    }

    #[test]
    fn with_error_type_keeps_result_code() {
        let err = Error::with_error_type(1, duckdb_error_type_DUCKDB_ERROR_HTTP);
        assert_eq!(err.code, ErrorCode::Http);
        assert_eq!(err.extended_code, 1);
    }
}
