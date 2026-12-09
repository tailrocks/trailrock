//! Identifier newtypes.

use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};
use uuid::{Uuid, Variant, Version};

/// Error from parsing an identifier.
#[derive(Debug, thiserror::Error)]
pub enum IdError {
    /// The text is not a UUID.
    #[error("not a uuid: {0}")]
    Parse(#[from] uuid::Error),
    /// The UUID is not an RFC 4122 version 7 UUID.
    #[error("uuid is not a version 7 uuid")]
    NotV7,
}

/// A UUIDv7 operation id, minted server-side.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "Uuid", into = "Uuid")]
pub struct OperationId(Uuid);

impl OperationId {
    /// Mints a new time-ordered id.
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// The underlying UUID.
    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl Default for OperationId {
    fn default() -> Self {
        Self::new()
    }
}

impl TryFrom<Uuid> for OperationId {
    type Error = IdError;

    fn try_from(value: Uuid) -> Result<Self, IdError> {
        if value.get_version() == Some(Version::SortRand) && value.get_variant() == Variant::RFC4122
        {
            Ok(Self(value))
        } else {
            Err(IdError::NotV7)
        }
    }
}

impl From<OperationId> for Uuid {
    fn from(value: OperationId) -> Self {
        value.0
    }
}

impl FromStr for OperationId {
    type Err = IdError;

    fn from_str(s: &str) -> Result<Self, IdError> {
        Self::try_from(Uuid::parse_str(s)?)
    }
}

impl fmt::Display for OperationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

macro_rules! uuid_newtype {
    ($($(#[$doc:meta])* $name:ident),+) => {$(
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub Uuid);
    )+};
}

macro_rules! string_newtype {
    ($($(#[$doc:meta])* $name:ident),+) => {$(
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);
    )+};
}

uuid_newtype!(
    /// A user id.
    UserId,
    /// A user session id.
    SessionId,
    /// A tenant id.
    TenantId
);

string_newtype!(
    /// A service name.
    ServiceName,
    /// A job name.
    JobName,
    /// The kind of an operation, for example `graphql_request`.
    OperationKind
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_id_is_v7() {
        let id = OperationId::new();
        assert_eq!(id.as_uuid().get_version(), Some(Version::SortRand));
        assert_eq!(id.to_string().parse::<OperationId>().unwrap(), id);

        let v4 = uuid::Builder::from_random_bytes([7; 16]).into_uuid();
        assert!(matches!(OperationId::try_from(v4), Err(IdError::NotV7)));
        assert!(v4.to_string().parse::<OperationId>().is_err());
        assert!(Uuid::nil().to_string().parse::<OperationId>().is_err());
        assert!(serde_json::from_value::<OperationId>(serde_json::json!(v4.to_string())).is_err());
        assert!("not-a-uuid".parse::<OperationId>().is_err());
    }
}
