//! Shared by the integration tests: a `postgres:19` container with the capture schema installed.
//!
//! Without Docker a test prints a note and passes, unless `TRAILROCK_REQUIRE_DOCKER=1`
//! (CI sets it on the x86-64 leg), where a missing container is a failure.

#![allow(dead_code, reason = "each test binary uses a part of these helpers")]

use std::time::Duration;

use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tokio_postgres::{Client, NoTls};
use trailrock_pg::{InstallOutcome, install};

pub const IMAGE_TAG: &str = "19";
pub const APP_ROLE: &str = "demo_app";

pub struct Db {
    _container: ContainerAsync<Postgres>,
    pub host: String,
    pub port: u16,
}

impl Db {
    /// A connection URL for the `trailrock-pg` binary.
    pub fn url(&self, user: &str, password: &str) -> String {
        format!(
            "postgresql://{user}:{password}@{}:{}/postgres",
            self.host, self.port
        )
    }
}

/// `None` when there is no Docker and CI does not insist on it.
pub async fn start() -> Option<Db> {
    start_with(&[]).await
}

/// A server that a replication pipeline can read.
pub async fn start_logical() -> Option<Db> {
    start_with(&["postgres", "-c", "wal_level=logical"]).await
}

async fn start_with(command: &[&str]) -> Option<Db> {
    let image = Postgres::default().with_tag(IMAGE_TAG);
    let started = if command.is_empty() {
        image.start().await
    } else {
        image.with_cmd(command.iter().copied()).start().await
    };
    let container = match started {
        Ok(container) => container,
        Err(error) if std::env::var("TRAILROCK_REQUIRE_DOCKER").as_deref() != Ok("1") => {
            eprintln!("skipped: cannot start postgres:{IMAGE_TAG}: {error}");
            return None;
        }
        Err(error) => panic!("cannot start postgres:{IMAGE_TAG}: {error}"),
    };
    let host = container.get_host().await.unwrap().to_string();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    Some(Db {
        _container: container,
        host,
        port,
    })
}

/// The image opens its TCP port a moment after the first "ready" line, so retry.
pub async fn connect(db: &Db, user: &str, password: &str) -> Client {
    let mut config = tokio_postgres::Config::new();
    config
        .host(&db.host)
        .port(db.port)
        .user(user)
        .password(password)
        .dbname("postgres");
    let mut attempts = 0;
    loop {
        match config.connect(NoTls).await {
            Ok((client, connection)) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                return client;
            }
            Err(error) if attempts >= 50 => panic!("cannot connect as {user}: {error}"),
            Err(_) => {
                attempts += 1;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// A database with the schema installed, an admin session (superuser) and the app role.
pub async fn installed() -> Option<(Db, Client)> {
    let db = start().await?;
    let admin = connect(&db, "postgres", "postgres").await;
    admin
        .batch_execute(&format!(
            "CREATE ROLE {APP_ROLE} LOGIN PASSWORD '{APP_ROLE}'"
        ))
        .await
        .unwrap();
    assert_eq!(
        install(&admin, APP_ROLE).await.unwrap(),
        InstallOutcome::Installed
    );
    Some((db, admin))
}

/// The first column of every row of `sql`, as text.
pub async fn column(admin: &Client, sql: &str) -> Vec<String> {
    admin
        .query(sql, &[])
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

trailrock_pg::audited_table! {
    pub WIDGET {
        schema: "public",
        table: "widget",
        class: evidence,
        key: [tenant_id, id],
        columns: { tenant_id: keep, id: keep, name: omit },
    }
}

/// Inserts one widget row; the app role may run it.
pub const INSERT_WIDGET: &str =
    "INSERT INTO public.widget (tenant_id, id) VALUES (uuidv7(), uuidv7())";

/// A database with the schema installed and `public.widget` registered as an audited table.
/// The app role may write and truncate it, so only the capture can refuse.
pub async fn with_widget() -> Option<(Db, Client)> {
    let (db, admin) = installed().await?;
    admin
        .batch_execute(&format!(
            "CREATE TABLE public.widget (
                 tenant_id uuid NOT NULL, id uuid NOT NULL, name text, PRIMARY KEY (tenant_id, id));
             GRANT INSERT, UPDATE, DELETE, TRUNCATE ON public.widget TO {APP_ROLE};"
        ))
        .await
        .unwrap();
    trailrock_pg::register(&admin, &WIDGET).await.unwrap();
    Some((db, admin))
}

/// A login role that is a member of `trailrock_bypass`, like a migration or admin session.
pub async fn bypass_role(admin: &Client, name: &str) {
    admin
        .batch_execute(&format!(
            "CREATE ROLE {name} LOGIN PASSWORD '{name}' IN ROLE trailrock_bypass;
             GRANT INSERT, UPDATE, DELETE, TRUNCATE ON public.widget TO {name};"
        ))
        .await
        .unwrap();
}

/// The SQLSTATE-free message of a failed statement.
pub fn message(error: &tokio_postgres::Error) -> String {
    error
        .as_db_error()
        .map(|e| e.message().to_owned())
        .unwrap_or_else(|| format!("{error:?}"))
}
