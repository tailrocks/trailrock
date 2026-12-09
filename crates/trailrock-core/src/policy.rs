//! Column policy engine (plan 10, section 9): turns a row change into the stored image.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Sha256;

/// A row: column name to value.
pub type Row = BTreeMap<String, Value>;

/// Capture class of a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Class {
    /// Values are stored as the column policies say.
    Evidence,
    /// No value is stored, only the key and the names of changed columns.
    Personal,
}

/// The id of a hash key held in the audit service secrets.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HashKeyId(pub String);

impl fmt::Display for HashKeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What is stored for a column of an `Evidence` table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnPolicy {
    /// The value.
    Keep,
    /// A keyed hash: `<key_id>:<hex HMAC-SHA-256>`.
    Hash {
        /// The key that signs the hash.
        key_id: HashKeyId,
    },
    /// Nothing: not in the image and not in the changed columns.
    Omit,
}

/// Error from applying a policy.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PolicyError {
    /// Both the before and the after row are missing.
    #[error("a row change needs a before or an after row")]
    NoRow,
    /// A key column is missing from the row.
    #[error("key column {0} is missing from the row")]
    MissingKeyColumn(String),
    /// A column names a hash key that is not configured.
    #[error("hash key {0} is not configured")]
    UnknownHashKey(HashKeyId),
    /// A configured hash key is unusable.
    #[error("hash key {0} is unusable")]
    InvalidHashKey(HashKeyId),
}

/// The hash keys by id.
#[derive(Clone, Default)]
pub struct HashKeys(BTreeMap<HashKeyId, Vec<u8>>);

impl fmt::Debug for HashKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.0.keys()).finish()
    }
}

impl HashKeys {
    /// An empty key set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a key.
    pub fn insert(&mut self, id: HashKeyId, key: impl Into<Vec<u8>>) {
        self.0.insert(id, key.into());
    }

    fn hash(&self, id: &HashKeyId, value: &Value) -> Result<String, PolicyError> {
        let key = self
            .0
            .get(id)
            .ok_or_else(|| PolicyError::UnknownHashKey(id.clone()))?;
        let digest = hmac_hex(key, value.to_string().as_bytes())
            .ok_or_else(|| PolicyError::InvalidHashKey(id.clone()))?;
        Ok(format!("{id}:{digest}"))
    }
}

fn hmac_hex(key: &[u8], data: &[u8]) -> Option<String> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut mac = Hmac::<Sha256>::new_from_slice(key).ok()?;
    mac.update(data);
    let mut out = String::with_capacity(64);
    for byte in mac.finalize().into_bytes().iter().copied() {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    Some(out)
}

/// The capture policy of one table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablePolicy {
    /// The table class.
    pub class: Class,
    /// The columns that identify a row. Their values are always stored.
    pub key_columns: Vec<String>,
    /// The policy of each column. A column with no entry is omitted.
    pub columns: BTreeMap<String, ColumnPolicy>,
}

/// What is stored for one row change.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowRecord {
    /// The values of the key columns.
    pub key: Row,
    /// The before image. Always `None` for a `Personal` table.
    pub before: Option<Row>,
    /// The after image. Always `None` for a `Personal` table.
    pub after: Option<Row>,
    /// The stored columns whose value changed, sorted.
    pub changed_columns: Vec<String>,
    /// Columns seen with no policy, omitted. The caller counts them in a metric.
    pub unclassified_columns: Vec<String>,
}

impl TablePolicy {
    fn is_stored(&self, column: &str) -> bool {
        matches!(
            self.columns.get(column),
            Some(ColumnPolicy::Keep | ColumnPolicy::Hash { .. })
        )
    }

    fn image(&self, keys: &HashKeys, row: &Row) -> Result<Row, PolicyError> {
        let mut image = Row::new();
        for (column, value) in row {
            match self.columns.get(column) {
                Some(ColumnPolicy::Keep) => {
                    image.insert(column.clone(), value.clone());
                }
                Some(ColumnPolicy::Hash { key_id }) => {
                    image.insert(column.clone(), Value::String(keys.hash(key_id, value)?));
                }
                Some(ColumnPolicy::Omit) | None => {}
            }
        }
        Ok(image)
    }

    /// Applies the policy to a row change. An insert has no `before`, a delete no `after`.
    pub fn capture(
        &self,
        keys: &HashKeys,
        before: Option<&Row>,
        after: Option<&Row>,
    ) -> Result<RowRecord, PolicyError> {
        let identity = after.or(before).ok_or(PolicyError::NoRow)?;
        let key = self
            .key_columns
            .iter()
            .map(|column| match identity.get(column) {
                Some(value) => Ok((column.clone(), value.clone())),
                None => Err(PolicyError::MissingKeyColumn(column.clone())),
            })
            .collect::<Result<Row, _>>()?;

        let changed: BTreeSet<&String> = match (before, after) {
            (Some(b), Some(a)) => b
                .keys()
                .chain(a.keys())
                .filter(|column| b.get(*column) != a.get(*column))
                .collect(),
            _ => identity.keys().collect(),
        };
        let changed_columns = changed
            .into_iter()
            .filter(|column| self.is_stored(column))
            .cloned()
            .collect();
        let unclassified_columns = before
            .into_iter()
            .chain(after)
            .flat_map(Row::keys)
            .filter(|column| !self.columns.contains_key(*column))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .cloned()
            .collect();

        let (before, after) = match self.class {
            Class::Personal => (None, None),
            Class::Evidence => (
                before.map(|row| self.image(keys, row)).transpose()?,
                after.map(|row| self.image(keys, row)).transpose()?,
            ),
        };
        Ok(RowRecord {
            key,
            before,
            after,
            changed_columns,
            unclassified_columns,
        })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    fn keys() -> HashKeys {
        let mut keys = HashKeys::new();
        keys.insert(HashKeyId("k1".into()), b"secret-one".to_vec());
        keys.insert(HashKeyId("k2".into()), b"secret-two".to_vec());
        keys
    }

    fn row(pairs: &[(&str, Value)]) -> Row {
        pairs
            .iter()
            .map(|(column, value)| ((*column).to_owned(), value.clone()))
            .collect()
    }

    fn table(class: Class, columns: &[(&str, ColumnPolicy)]) -> TablePolicy {
        TablePolicy {
            class,
            key_columns: vec!["id".into()],
            columns: columns
                .iter()
                .map(|(column, policy)| ((*column).to_owned(), policy.clone()))
                .collect(),
        }
    }

    fn hash(key_id: &str) -> ColumnPolicy {
        ColumnPolicy::Hash {
            key_id: HashKeyId(key_id.into()),
        }
    }

    #[test]
    fn personal_never_stores_values() {
        let policy = table(
            Class::Personal,
            &[
                ("id", ColumnPolicy::Keep),
                ("name", ColumnPolicy::Keep),
                ("email", hash("k1")),
                ("note", ColumnPolicy::Omit),
            ],
        );
        let before = row(&[
            ("id", json!(7)),
            ("name", json!("Alice Example")),
            ("email", json!("alice@example.com")),
            ("note", json!("hidden")),
        ]);
        let mut after = before.clone();
        after.insert("name".into(), json!("Alicia Example"));
        after.insert("note".into(), json!("still hidden"));

        let record = policy
            .capture(&keys(), Some(&before), Some(&after))
            .unwrap();
        assert_eq!(record.key, row(&[("id", json!(7))]));
        assert_eq!(record.before, None);
        assert_eq!(record.after, None);
        assert_eq!(record.changed_columns, ["name"]);

        let insert = policy.capture(&keys(), None, Some(&after)).unwrap();
        assert_eq!(insert.changed_columns, ["email", "id", "name"]);
        let stored = serde_json::to_string(&(&record, &insert)).unwrap();
        for secret in ["Alice", "Alicia", "alice@", "hidden", "k1:"] {
            assert!(!stored.contains(secret), "{secret}");
        }
    }

    #[test]
    fn omit_leaves_nothing() {
        let policy = table(
            Class::Evidence,
            &[
                ("id", ColumnPolicy::Keep),
                ("token_hash", ColumnPolicy::Omit),
                ("title", ColumnPolicy::Keep),
            ],
        );
        let before = row(&[
            ("id", json!(1)),
            ("token_hash", json!("tok-before")),
            ("title", json!("a")),
            ("surprise", json!("sur-before")),
        ]);
        let after = row(&[
            ("id", json!(1)),
            ("token_hash", json!("tok-after")),
            ("title", json!("b")),
            ("surprise", json!("sur-after")),
        ]);

        let record = policy
            .capture(&keys(), Some(&before), Some(&after))
            .unwrap();
        assert_eq!(record.changed_columns, ["title"]);
        assert_eq!(record.unclassified_columns, ["surprise"]);
        assert_eq!(
            record.after,
            Some(row(&[("id", json!(1)), ("title", json!("b"))]))
        );
        let stored = serde_json::to_string(&record).unwrap();
        for secret in ["tok-", "sur-", "token_hash"] {
            assert!(!stored.contains(secret), "{secret}");
        }

        let only_omitted = row(&[("id", json!(1)), ("token_hash", json!("tok-new"))]);
        let record = policy
            .capture(
                &keys(),
                Some(&only_omitted),
                Some(&row(&[("id", json!(1))])),
            )
            .unwrap();
        assert!(record.changed_columns.is_empty());
    }

    #[test]
    fn hash_is_keyed_and_stable() {
        assert_eq!(
            hmac_hex(b"Jefe", b"what do ya want for nothing?").as_deref(),
            Some("5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843")
        );

        let stored = |key_id: &str, email: &str| {
            let policy = table(
                Class::Evidence,
                &[("id", ColumnPolicy::Keep), ("email", hash(key_id))],
            );
            let after = row(&[("id", json!(1)), ("email", json!(email))]);
            let record = policy.capture(&keys(), None, Some(&after)).unwrap();
            record.after.unwrap()["email"].as_str().unwrap().to_owned()
        };
        let first = stored("k1", "a@example.com");
        assert_eq!(first, stored("k1", "a@example.com"));
        assert_ne!(first, stored("k1", "b@example.com"));
        let other = stored("k2", "a@example.com");
        assert_ne!(
            first.split_once(':').unwrap().1,
            other.split_once(':').unwrap().1
        );
        let (prefix, hex) = first.split_once(':').unwrap();
        assert_eq!(prefix, "k1");
        assert!(hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(!first.contains("example"));

        let policy = table(
            Class::Evidence,
            &[("id", ColumnPolicy::Keep), ("email", hash("k9"))],
        );
        let after = row(&[("id", json!(1)), ("email", json!("a@example.com"))]);
        assert_eq!(
            policy.capture(&keys(), None, Some(&after)),
            Err(PolicyError::UnknownHashKey(HashKeyId("k9".into())))
        );
    }

    fn secret() -> impl Strategy<Value = String> {
        "[a-z]{12,24}"
    }

    fn value() -> impl Strategy<Value = Value> {
        secret()
            .prop_map(Value::String)
            .prop_recursive(2, 8, 3, |inner| {
                prop_oneof![
                    prop::collection::vec(inner.clone(), 0..3).prop_map(Value::Array),
                    prop::collection::btree_map(secret(), inner, 0..3)
                        .prop_map(|map| Value::Object(map.into_iter().collect())),
                ]
            })
    }

    fn random_row() -> impl Strategy<Value = Row> {
        prop::collection::btree_map(
            prop::sample::select(vec!["c0", "c1", "c2", "c3", "c4", "c5"]).prop_map(String::from),
            value(),
            0..6,
        )
        .prop_map(|mut row| {
            row.insert("id".into(), json!(7));
            row
        })
    }

    fn collect_secrets(value: &Value, out: &mut Vec<String>) {
        match value {
            Value::String(s) => out.push(s.clone()),
            Value::Array(items) => items.iter().for_each(|v| collect_secrets(v, out)),
            Value::Object(map) => map.iter().for_each(|(k, v)| {
                out.push(k.clone());
                collect_secrets(v, out);
            }),
            _ => {}
        }
    }

    proptest! {
        #[test]
        fn personal_never_leaks_a_value(
            first in random_row(),
            second in random_row(),
            shape in 0u8..3,
            picks in prop::collection::vec(0u8..4, 6),
        ) {
            let mut columns = vec![("id".to_owned(), ColumnPolicy::Keep)];
            for (i, pick) in picks.iter().enumerate() {
                let policy = match *pick {
                    0 => ColumnPolicy::Keep,
                    1 => hash("k1"),
                    2 => ColumnPolicy::Omit,
                    _ => continue,
                };
                columns.push((format!("c{i}"), policy));
            }
            let policy = TablePolicy {
                class: Class::Personal,
                key_columns: vec!["id".into()],
                columns: columns.into_iter().collect(),
            };
            let (before, after) = match shape {
                0 => (None, Some(&second)),
                1 => (Some(&first), None),
                _ => (Some(&first), Some(&second)),
            };
            let record = policy.capture(&keys(), before, after).unwrap();
            let stored = serde_json::to_string(&record).unwrap();

            let mut secrets = Vec::new();
            for row in before.into_iter().chain(after) {
                for (column, value) in row {
                    if column != "id" {
                        collect_secrets(value, &mut secrets);
                    }
                }
            }
            for secret in secrets {
                prop_assert!(!stored.contains(&secret), "leaked {}", secret);
            }
            prop_assert!(record.before.is_none() && record.after.is_none());
        }
    }
}
