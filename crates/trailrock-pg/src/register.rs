//! The `audited_table!` declaration and the SQL that registers a table with the capture schema.

use tokio_postgres::Client;
pub use trailrock_core::policy::Class;

/// The name of the one publication of a product database.
pub(crate) const PUBLICATION: &str = "trailrock_pub";
/// The statement trigger that stamps the transaction.
pub(crate) const STAMP_TRIGGER: &str = "trailrock_stamp";
/// The trigger that refuses `TRUNCATE`.
pub(crate) const TRUNCATE_TRIGGER: &str = "trailrock_reject_truncate";

/// What the capture stores for a column (plan 10, section 9). The key of a `hash` column is the
/// audit service's business, so the registry holds only the kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// The value.
    Keep,
    /// A keyed hash.
    Hash,
    /// Nothing.
    Omit,
}

impl Policy {
    /// The value of the `trailrock.column_policy` enum.
    pub const fn as_sql(self) -> &'static str {
        match self {
            Self::Keep => "keep",
            Self::Hash => "hash",
            Self::Omit => "omit",
        }
    }
}

/// One audited table, as declared in the service's code. Build it with [`audited_table!`](crate::audited_table!), which
/// refuses at compile time a table without a class or without a `tenant_id` column (rule K5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuditedTable {
    /// Schema of the table.
    pub schema: &'static str,
    /// Name of the table.
    pub table: &'static str,
    /// Capture class.
    pub class: Class,
    /// The primary key columns.
    pub key_columns: &'static [&'static str],
    /// Every column of the table with its policy.
    pub columns: &'static [(&'static str, Policy)],
}

const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

const fn declares(columns: &[(&str, Policy)], name: &str) -> bool {
    let mut i = 0;
    while i < columns.len() {
        if same(columns[i].0, name) {
            return true;
        }
        i += 1;
    }
    false
}

impl AuditedTable {
    /// Fails to compile when evaluated in a `const` context and the declaration is unsound:
    /// no `tenant_id` column, or a key column that is not a declared column.
    pub const fn validate(&self) {
        assert!(
            declares(self.columns, "tenant_id"),
            "an audited table needs a `tenant_id` column (rule K5)"
        );
        let mut i = 0;
        while i < self.key_columns.len() {
            assert!(
                declares(self.columns, self.key_columns[i]),
                "every key column must be one of the declared columns"
            );
            i += 1;
        }
    }

    /// The SQL that registers this table: `REPLICA IDENTITY FULL`, the truncate rejection, the
    /// stamp trigger, the registry rows and publication membership. Every statement converges, so
    /// a migration may run it again after the declaration changed (a removed column loses its row).
    pub fn registration_sql(&self) -> String {
        let (schema, table) = (literal(self.schema), literal(self.table));
        let target = format!("{}.{}", ident(self.schema), ident(self.table));
        let keys = names(self.key_columns.iter().copied());
        let columns = names(self.columns.iter().map(|(name, _)| *name));
        let class = match self.class {
            Class::Evidence => "evidence",
            Class::Personal => "personal",
        };
        let rows: Vec<String> = self
            .columns
            .iter()
            .map(|(name, policy)| {
                format!(
                    "({schema}, {table}, {}, '{}')",
                    literal(name),
                    policy.as_sql()
                )
            })
            .collect();
        let rows = rows.join(",\n    ");
        format!(
            "ALTER TABLE {target} REPLICA IDENTITY FULL;
CREATE OR REPLACE TRIGGER {TRUNCATE_TRIGGER} BEFORE TRUNCATE ON {target}
    FOR EACH STATEMENT EXECUTE FUNCTION trailrock.reject_truncate();
CREATE OR REPLACE TRIGGER {STAMP_TRIGGER} BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON {target}
    FOR EACH STATEMENT EXECUTE FUNCTION trailrock.stamp();
INSERT INTO trailrock.audited_table (schema_name, table_name, capture_class, key_columns)
    VALUES ({schema}, {table}, '{class}', {keys})
    ON CONFLICT (schema_name, table_name) DO UPDATE
        SET capture_class = EXCLUDED.capture_class, key_columns = EXCLUDED.key_columns;
DELETE FROM trailrock.audited_column
    WHERE schema_name = {schema} AND table_name = {table} AND column_name <> ALL ({columns});
INSERT INTO trailrock.audited_column (schema_name, table_name, column_name, policy) VALUES
    {rows}
    ON CONFLICT (schema_name, table_name, column_name) DO UPDATE SET policy = EXCLUDED.policy;
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication_tables
                    WHERE pubname = '{PUBLICATION}' AND schemaname = {schema} AND tablename = {table}) THEN
        ALTER PUBLICATION {PUBLICATION} ADD TABLE {target};
    END IF;
END $$;
"
        )
    }
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn names<'a>(names: impl Iterator<Item = &'a str>) -> String {
    let list: Vec<String> = names.map(literal).collect();
    format!("ARRAY[{}]::name[]", list.join(", "))
}

/// Registers `table`: runs [`AuditedTable::registration_sql`] as one transaction. The session
/// must own the table and the publication. Safe to repeat.
pub async fn register(client: &Client, table: &AuditedTable) -> Result<(), tokio_postgres::Error> {
    client.batch_execute(&table.registration_sql()).await
}

/// Declares an audited table (plan 10, rule K5):
///
/// ```
/// trailrock_pg::audited_table! {
///     pub WIDGET {
///         schema: "public",
///         table: "widget",
///         class: evidence,
///         key: [tenant_id, id],
///         columns: { tenant_id: keep, id: keep, name: hash, secret: omit },
///     }
/// }
/// assert_eq!(WIDGET.table, "widget");
/// ```
///
/// The result is a `const` [`AuditedTable`]. It does not compile without a `class` (`evidence` or
/// `personal`), without a `tenant_id` column, or with a column whose policy is not `keep`, `hash`
/// or `omit`. A column name must not be a raw identifier. `trailrock-pg check` compares the
/// declaration with the live table, so a column that exists but is not declared fails CI.
#[macro_export]
macro_rules! audited_table {
    (
        $(#[$meta:meta])*
        $vis:vis $name:ident {
            schema: $schema:literal,
            table: $table:literal,
            class: $class:ident,
            key: [$($key:ident),+ $(,)?],
            columns: { $($column:ident : $policy:ident),+ $(,)? } $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis const $name: $crate::AuditedTable = $crate::AuditedTable {
            schema: $schema,
            table: $table,
            class: $crate::__class!($class),
            key_columns: &[$(::core::stringify!($key)),+],
            columns: &[$((::core::stringify!($column), $crate::__policy!($policy))),+],
        };
        const _: () = $name.validate();
    };
    ($($other:tt)*) => {
        ::core::compile_error!(
            "audited_table! needs `schema`, `table`, `class` (evidence or personal), `key` and `columns`, in that order; every column takes keep, hash or omit and `tenant_id` must be one of them"
        );
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __class {
    (evidence) => {
        $crate::Class::Evidence
    };
    (personal) => {
        $crate::Class::Personal
    };
    ($other:ident) => {
        ::core::compile_error!(::core::concat!(
            "unknown class `",
            ::core::stringify!($other),
            "`: use evidence or personal"
        ))
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __policy {
    (keep) => {
        $crate::Policy::Keep
    };
    (hash) => {
        $crate::Policy::Hash
    };
    (omit) => {
        $crate::Policy::Omit
    };
    ($other:ident) => {
        ::core::compile_error!(::core::concat!(
            "unknown column policy `",
            ::core::stringify!($other),
            "`: use keep, hash or omit"
        ))
    };
}
