//! The permissions granted to an API key.

use std::str::FromStr;

use crate::ApiKeyError;

/// A single, independent capability that can be granted to an API Key.
///
/// Permissions are granular and non-hierarchical: they are combined explicitly
/// in a [`Permissions`] set (e.g. `read|write`) and no capability implies
/// another.
/// - **Read**: grants only read access to data
/// - **Write**: grants only write access to data
/// - **Delete**: grants only delete access to data.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum Permission {
    Read = 0b0000_0001,
    Write = 0b0000_0010,
    Delete = 0b0000_0100,
}

/// A set of granted [`Permission`]s, stored as an independent bitmask.
///
/// A valid set always grants at least one capability.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Permissions(u8);

impl Permissions {
    const ALL: u8 = Permission::Read as u8 | Permission::Write as u8 | Permission::Delete as u8;

    /// Returns a set granting every capability.
    pub fn all() -> Self {
        Permissions(Self::ALL)
    }

    pub fn can_read(&self) -> bool {
        (self.0 & Permission::Read as u8) != 0
    }

    pub fn can_write(&self) -> bool {
        (self.0 & Permission::Write as u8) != 0
    }

    pub fn can_delete(&self) -> bool {
        (self.0 & Permission::Delete as u8) != 0
    }

    pub fn bits(&self) -> u8 {
        self.0
    }
}

impl From<Permission> for Permissions {
    fn from(value: Permission) -> Self {
        Permissions(value as u8)
    }
}

impl std::fmt::Display for Permissions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut p = Vec::new();
        if self.can_read() {
            p.push("read");
        }
        if self.can_write() {
            p.push("write");
        }
        if self.can_delete() {
            p.push("delete");
        }
        write!(f, "{}", p.join("|"))
    }
}

impl FromStr for Permissions {
    type Err = ApiKeyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut perms: u8 = 0;

        for p in value.split('|') {
            perms |= match p {
                "read" => Permission::Read as u8,
                "write" => Permission::Write as u8,
                "delete" => Permission::Delete as u8,
                _ => return Err(ApiKeyError::InvalidStringToPermissionCast),
            }
        }

        // Every valid token sets a bit, so a non-empty, all-valid input can
        // never be empty here; the guard in `TryFrom` still enforces the
        // invariant for any other construction path.
        Self::try_from(perms)
    }
}

impl TryFrom<u8> for Permissions {
    type Error = ApiKeyError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        if value & !Self::ALL != 0 {
            return Err(ApiKeyError::InvalidIntToPermissionCast);
        }
        if value == 0 {
            return Err(ApiKeyError::MissingPermissions);
        }
        Ok(Permissions(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_permissions() {
        let perm = Permissions(Permission::Read as u8);
        assert!(perm.can_read());
        assert!(!perm.can_write());
        assert!(!perm.can_delete());

        let perm = Permissions(Permission::Write as u8);
        assert!(!perm.can_read());
        assert!(perm.can_write());
        assert!(!perm.can_delete());

        let perm = Permissions(Permission::Delete as u8);
        assert!(!perm.can_read());
        assert!(!perm.can_write());
        assert!(perm.can_delete());

        // Check string-to-permission conversion.
        assert_eq!(
            "".parse::<Permissions>().unwrap_err(),
            ApiKeyError::InvalidStringToPermissionCast
        );
        assert_eq!(
            "read".parse::<Permissions>().unwrap(),
            Permissions(Permission::Read as u8)
        );
        assert_eq!(
            "write".parse::<Permissions>().unwrap(),
            Permissions(Permission::Write as u8)
        );
        assert_eq!(
            "delete".parse::<Permissions>().unwrap(),
            Permissions(Permission::Delete as u8)
        );
        assert_eq!(
            "wrong_string".parse::<Permissions>().unwrap_err(),
            ApiKeyError::InvalidStringToPermissionCast
        );

        // Combined permissions round-trip through Display/FromStr.
        let combined = "read|write".parse::<Permissions>().unwrap();
        assert!(combined.can_read() && combined.can_write() && !combined.can_delete());
        assert_eq!(combined.to_string(), "read|write");
        assert_eq!(Permissions::all().to_string(), "read|write|delete");

        // The empty set is rejected on every construction path.
        assert_eq!(
            Permissions::try_from(0).unwrap_err(),
            ApiKeyError::MissingPermissions
        );
        assert_eq!(
            Permissions::try_from(0b1000_0000).unwrap_err(),
            ApiKeyError::InvalidIntToPermissionCast
        );
    }
}
