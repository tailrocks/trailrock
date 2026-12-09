use tokio_postgres::Client;

/// Version of [`CAPTURE_DDL`]. The DDL records the same number in `trailrock.schema_version`.
pub const SCHEMA_VERSION: i32 = 1;

/// The capture schema, byte for byte: the file a product's first migration ships as
/// `V4__kit_audit_capture.sql` (plan 10, section 5.2). Every statement is idempotent.
///
/// It holds no grants, because role names belong to the product database. [`install`] grants
/// the app role; a migration adds its own `GRANT` lines after this text.
pub const CAPTURE_DDL: &str = include_str!("../sql/capture_v1.sql");

/// [`CAPTURE_DDL`] as a function, for a caller that embeds the text in a migration.
pub fn capture_sql() -> &'static str {
    CAPTURE_DDL
}

/// Key of the advisory lock that serialises concurrent installers.
const INSTALL_LOCK: &str = "trailrock.install";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallOutcome {
    /// The DDL ran: the database had no capture schema of this version.
    Installed,
    /// `trailrock.schema_version` already named this version, so the DDL did not run.
    AlreadyCurrent,
}

#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    #[error("capture schema install failed")]
    Postgres(#[from] tokio_postgres::Error),
    #[error(
        "the database has capture schema version {found}, newer than the version {supported} of this build"
    )]
    NewerSchema { found: i32, supported: i32 },
}

pub type Result<T> = std::result::Result<T, InstallError>;

/// Installs the capture schema and grants `app_role` the two rights it needs: `USAGE` on the schema
/// and `INSERT` on `event_outbox`. It gets nothing on `tx_context`; the `SECURITY DEFINER`
/// stamp function writes there.
///
/// Safe to repeat and to run concurrently. The DDL (when it runs) and the grants go to the server
/// as one multi-statement message, which Postgres runs as one transaction, so a failure leaves the
/// database as it was, and a caller that drops this future cannot leave a transaction open.
/// The grants run on every call, so a second call with another role converges too.
///
/// The session needs the right to create the schema, and `CREATEROLE` when the cluster has no
/// `trailrock_bypass` role yet. It must be a member of that role, or a superuser, to write to an
/// audited table afterwards without an operation id.
pub async fn install(client: &Client, app_role: &str) -> Result<InstallOutcome> {
    let outcome = match installed_version(client).await? {
        Some(found) if found > SCHEMA_VERSION => {
            return Err(InstallError::NewerSchema {
                found,
                supported: SCHEMA_VERSION,
            });
        }
        Some(SCHEMA_VERSION) => InstallOutcome::AlreadyCurrent,
        _ => InstallOutcome::Installed,
    };
    let role: String = client
        .query_one("SELECT quote_ident($1::text)", &[&app_role])
        .await?
        .get(0);

    let mut script = format!("SELECT pg_advisory_xact_lock(hashtext('{INSTALL_LOCK}'));\n");
    if outcome == InstallOutcome::Installed {
        script.push_str(CAPTURE_DDL);
    }
    script.push_str(&format!(
        "\nGRANT USAGE ON SCHEMA trailrock TO {role};\
         \nGRANT INSERT ON trailrock.event_outbox TO {role};\
         \nREVOKE ALL ON trailrock.tx_context FROM {role};\n"
    ));
    client.batch_execute(&script).await?;
    Ok(outcome)
}

/// Newest version in `trailrock.schema_version`, or `None` when the table does not exist yet.
async fn installed_version(client: &Client) -> Result<Option<i32>> {
    let has_table: bool = client
        .query_one(
            "SELECT to_regclass('trailrock.schema_version') IS NOT NULL",
            &[],
        )
        .await?
        .get(0);
    if !has_table {
        return Ok(None);
    }
    Ok(client
        .query_one("SELECT max(version) FROM trailrock.schema_version", &[])
        .await?
        .get(0))
}
