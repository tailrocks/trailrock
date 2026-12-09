//! `trailrock-pg check`: compares the catalog with the registry (rules K5 and K6).

use std::fmt;

use tokio_postgres::Client;

use crate::register::{AuditedTable, PUBLICATION, STAMP_TRIGGER, TRUNCATE_TRIGGER};

/// One way in which a database differs from what the capture needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Finding {
    /// The code declares the table, but `trailrock.audited_table` has no row for it.
    NotRegistered { table: String },
    /// The registry names a table that does not exist.
    MissingTable { table: String },
    /// A column of an audited table has no row in `trailrock.audited_column`.
    ColumnWithoutPolicy { table: String, column: String },
    /// A trigger of the capture is missing, or disabled for sessions that are not replicas.
    MissingTrigger {
        table: String,
        trigger: &'static str,
    },
    /// The table is not in the publication, so it never streams.
    NotInPublication { table: String },
    /// An unlogged table writes no WAL, so it never streams.
    Unlogged { table: String },
    /// The before image of an update or delete is not complete.
    ReplicaIdentityNotFull { table: String },
    /// The deferred trigger that refuses a commit without an operation (K2) is missing, disabled
    /// or no longer deferred.
    EnforcementOff,
}

impl fmt::Display for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotRegistered { table } => {
                write!(f, "{table}: declared but not in trailrock.audited_table")
            }
            Self::MissingTable { table } => write!(f, "{table}: registered but does not exist"),
            Self::ColumnWithoutPolicy { table, column } => {
                write!(f, "{table}.{column}: column has no policy")
            }
            Self::MissingTrigger { table, trigger } => {
                write!(f, "{table}: trigger {trigger} is missing or disabled")
            }
            Self::NotInPublication { table } => {
                write!(f, "{table}: not in publication {PUBLICATION}")
            }
            Self::Unlogged { table } => write!(f, "{table}: table is UNLOGGED"),
            Self::ReplicaIdentityNotFull { table } => {
                write!(f, "{table}: REPLICA IDENTITY is not FULL")
            }
            Self::EnforcementOff => write!(
                f,
                "trailrock.tx_context: trigger require_operation is missing, disabled or not deferred"
            ),
        }
    }
}

/// What the catalog says about one table.
struct Inspection {
    exists: bool,
    persistence: String,
    replica_identity: String,
    triggers: Vec<String>,
    published: bool,
    columns_without_policy: Vec<String>,
}

const INSPECT: &str = "
    SELECT c.oid IS NOT NULL,
           COALESCE(c.relpersistence::text, ''),
           COALESCE(c.relreplident::text, ''),
           ARRAY(SELECT t.tgname::text FROM pg_trigger t
                  WHERE t.tgrelid = c.oid AND NOT t.tgisinternal AND t.tgenabled IN ('O', 'A')),
           EXISTS (SELECT 1 FROM pg_publication_tables p
                    WHERE p.pubname = $3::text AND p.schemaname::text = $1::text AND p.tablename::text = $2::text),
           ARRAY(SELECT a.attname::text FROM pg_attribute a
                  WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                    AND NOT EXISTS (SELECT 1 FROM trailrock.audited_column k
                                     WHERE k.schema_name::text = $1::text AND k.table_name::text = $2::text
                                       AND k.column_name = a.attname)
                  ORDER BY a.attnum)
      FROM (SELECT to_regclass(format('%I.%I', $1::text, $2::text))::oid AS oid) r
      LEFT JOIN pg_class c ON c.oid = r.oid";

async fn inspect(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<Inspection, tokio_postgres::Error> {
    let row = client
        .query_one(INSPECT, &[&schema, &table, &PUBLICATION])
        .await?;
    Ok(Inspection {
        exists: row.get(0),
        persistence: row.get(1),
        replica_identity: row.get(2),
        triggers: row.get(3),
        published: row.get(4),
        columns_without_policy: row.get(5),
    })
}

/// Whether the commit-time enforcement trigger (K2) is in place: a constraint trigger, deferred,
/// enabled for ordinary sessions.
const ENFORCEMENT: &str = "
    SELECT EXISTS (SELECT 1 FROM pg_trigger
                    WHERE tgrelid = 'trailrock.tx_context'::regclass AND tgname = 'require_operation'
                      AND tgconstraint <> 0 AND tgdeferrable AND tginitdeferred
                      AND tgenabled IN ('O', 'A'))";

/// What a table must have. A kit table needs only its publication; an audited table needs more.
struct Expect {
    triggers: &'static [&'static str],
    policy_for_every_column: bool,
    full_replica_identity: bool,
}

const AUDITED: Expect = Expect {
    triggers: &[STAMP_TRIGGER, TRUNCATE_TRIGGER],
    policy_for_every_column: true,
    full_replica_identity: true,
};
const OUTBOX: Expect = Expect {
    triggers: &[STAMP_TRIGGER],
    policy_for_every_column: false,
    full_replica_identity: false,
};
const STAMPS: Expect = Expect {
    triggers: &[],
    policy_for_every_column: false,
    full_replica_identity: false,
};

fn judge(table: &str, seen: Inspection, expect: &Expect, out: &mut Vec<Finding>) {
    let table = table.to_owned();
    if !seen.exists {
        out.push(Finding::MissingTable { table });
        return;
    }
    for trigger in expect.triggers {
        if !seen.triggers.iter().any(|name| name == trigger) {
            out.push(Finding::MissingTrigger {
                table: table.clone(),
                trigger,
            });
        }
    }
    if !seen.published {
        out.push(Finding::NotInPublication {
            table: table.clone(),
        });
    }
    if seen.persistence != "p" {
        out.push(Finding::Unlogged {
            table: table.clone(),
        });
    }
    if expect.full_replica_identity && seen.replica_identity != "f" {
        out.push(Finding::ReplicaIdentityNotFull {
            table: table.clone(),
        });
    }
    if expect.policy_for_every_column {
        for column in seen.columns_without_policy {
            out.push(Finding::ColumnWithoutPolicy {
                table: table.clone(),
                column,
            });
        }
    }
}

/// Compares the catalog with `trailrock.audited_table` and with the tables the code `declared`.
/// An empty result means the database is as the capture needs it. A session that can read the
/// catalog and `trailrock.audited_table` may run it.
pub async fn check(
    client: &Client,
    declared: &[AuditedTable],
) -> Result<Vec<Finding>, tokio_postgres::Error> {
    let registered: Vec<(String, String)> = client
        .query(
            "SELECT schema_name::text, table_name::text FROM trailrock.audited_table ORDER BY 1, 2",
            &[],
        )
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();

    let mut findings = Vec::new();
    for table in declared {
        let known = registered
            .iter()
            .any(|(schema, name)| schema == table.schema && name == table.table);
        if !known {
            findings.push(Finding::NotRegistered {
                table: format!("{}.{}", table.schema, table.table),
            });
        }
    }
    let kit = [("tx_context", &STAMPS), ("event_outbox", &OUTBOX)]
        .map(|(table, expect)| ("trailrock".to_owned(), table.to_owned(), expect));
    let audited = registered
        .iter()
        .map(|(schema, table)| (schema.clone(), table.clone(), &AUDITED));
    for (schema, table, expect) in kit.into_iter().chain(audited) {
        let seen = inspect(client, &schema, &table).await?;
        judge(&format!("{schema}.{table}"), seen, expect, &mut findings);
    }
    if !client.query_one(ENFORCEMENT, &[]).await?.get::<_, bool>(0) {
        findings.push(Finding::EnforcementOff);
    }
    Ok(findings)
}
