//! Installs the capture schema into a real `postgres:19` (testcontainers).
//!
//! Without Docker a test prints a note and passes, unless `TRAILROCK_REQUIRE_DOCKER=1`
//! (CI sets it on the x86-64 leg), where a missing container is a failure.

mod install {
    use std::time::Duration;

    use testcontainers_modules::postgres::Postgres;
    use testcontainers_modules::testcontainers::runners::AsyncRunner;
    use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
    use tokio_postgres::error::SqlState;
    use tokio_postgres::{Client, NoTls};
    use trailrock_pg::{CAPTURE_DDL, InstallOutcome, SCHEMA_VERSION, capture_sql, install};
    use uuid::Uuid;

    const IMAGE_TAG: &str = "19";
    const APP_ROLE: &str = "demo_app";

    struct Db {
        _container: ContainerAsync<Postgres>,
        host: String,
        port: u16,
    }

    /// `None` when there is no Docker and CI does not insist on it.
    async fn start() -> Option<Db> {
        let started = Postgres::default().with_tag(IMAGE_TAG).start().await;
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
    async fn connect(db: &Db, user: &str, password: &str) -> Client {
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
    async fn installed() -> Option<(Db, Client)> {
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

    async fn column(admin: &Client, sql: &str) -> Vec<String> {
        admin
            .query(sql, &[])
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// Oids and version rows of everything in schema `trailrock`: a re-created object changes them.
    const SNAPSHOT: &str = "
        SELECT concat_ws(' | ',
            (SELECT string_agg(oid::text, ',' ORDER BY oid) FROM pg_class WHERE relnamespace = 'trailrock'::regnamespace),
            (SELECT string_agg(oid::text, ',' ORDER BY oid) FROM pg_proc WHERE pronamespace = 'trailrock'::regnamespace),
            (SELECT string_agg(oid::text, ',' ORDER BY oid) FROM pg_type WHERE typnamespace = 'trailrock'::regnamespace),
            (SELECT string_agg(oid::text, ',' ORDER BY oid) FROM pg_trigger
              WHERE tgrelid IN (SELECT oid FROM pg_class WHERE relnamespace = 'trailrock'::regnamespace)),
            (SELECT string_agg(oid::text, ',' ORDER BY oid) FROM pg_constraint WHERE connamespace = 'trailrock'::regnamespace),
            (SELECT string_agg(version || '@' || applied_date, ',') FROM trailrock.schema_version))";

    #[tokio::test]
    async fn fresh_install_creates_the_capture_tables() {
        let Some((_db, admin)) = installed().await else {
            return;
        };
        let tables = column(
            &admin,
            "SELECT relname::text FROM pg_class
              WHERE relnamespace = 'trailrock'::regnamespace AND relkind = 'r' ORDER BY 1",
        )
        .await;
        assert_eq!(
            tables,
            [
                "audited_column",
                "audited_table",
                "event_outbox",
                "schema_version",
                "tx_context"
            ]
        );
        let version: i32 = admin
            .query_one("SELECT max(version) FROM trailrock.schema_version", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(version, SCHEMA_VERSION);
        assert_eq!(capture_sql(), CAPTURE_DDL);
    }

    #[tokio::test]
    async fn reinstall_changes_nothing() {
        let Some((_db, admin)) = installed().await else {
            return;
        };
        let before = column(&admin, SNAPSHOT).await;

        assert_eq!(
            install(&admin, APP_ROLE).await.unwrap(),
            InstallOutcome::AlreadyCurrent
        );
        assert_eq!(column(&admin, SNAPSHOT).await, before);

        // The text is idempotent on its own too: a migration tool may run it on a database that
        // the installer never saw.
        admin.batch_execute(CAPTURE_DDL).await.unwrap();
        assert_eq!(column(&admin, SNAPSHOT).await, before);
    }

    #[tokio::test]
    async fn every_object_has_a_comment() {
        let Some((_db, admin)) = installed().await else {
            return;
        };
        let uncommented = column(
            &admin,
            "SELECT 'schema trailrock' FROM pg_namespace n
              WHERE n.nspname = 'trailrock' AND obj_description(n.oid, 'pg_namespace') IS NULL
             UNION ALL
             SELECT 'relation ' || c.relname FROM pg_class c
              WHERE c.relnamespace = 'trailrock'::regnamespace AND c.relkind IN ('r', 'i')
                AND obj_description(c.oid, 'pg_class') IS NULL
                AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = c.oid)
             UNION ALL
             SELECT 'column ' || c.relname || '.' || a.attname FROM pg_attribute a
               JOIN pg_class c ON c.oid = a.attrelid
              WHERE c.relnamespace = 'trailrock'::regnamespace AND c.relkind = 'r'
                AND a.attnum > 0 AND NOT a.attisdropped AND col_description(c.oid, a.attnum) IS NULL
             UNION ALL
             SELECT 'function ' || p.proname FROM pg_proc p
              WHERE p.pronamespace = 'trailrock'::regnamespace AND obj_description(p.oid, 'pg_proc') IS NULL
             UNION ALL
             SELECT 'type ' || t.typname FROM pg_type t
              WHERE t.typnamespace = 'trailrock'::regnamespace AND t.typtype = 'e'
                AND obj_description(t.oid, 'pg_type') IS NULL
             UNION ALL
             SELECT 'trigger ' || g.tgname FROM pg_trigger g
               JOIN pg_class c ON c.oid = g.tgrelid
              WHERE c.relnamespace = 'trailrock'::regnamespace AND NOT g.tgisinternal
                AND obj_description(g.oid, 'pg_trigger') IS NULL",
        )
        .await;
        assert!(
            uncommented.is_empty(),
            "objects without a COMMENT: {uncommented:?}"
        );
    }

    #[tokio::test]
    async fn app_role_is_denied_on_tx_context() {
        let Some((db, _admin)) = installed().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        for sql in [
            "SELECT 1 FROM trailrock.tx_context",
            "INSERT INTO trailrock.tx_context (actor_kind, service) VALUES ('system', 'forged')",
        ] {
            let error = app.query(sql, &[]).await.unwrap_err();
            let db_error = error.as_db_error().unwrap();
            assert_eq!(db_error.code(), &SqlState::INSUFFICIENT_PRIVILEGE, "{sql}");
            assert!(
                db_error.message().contains("tx_context"),
                "{sql}: {db_error}"
            );
        }
    }

    /// An audited-style table: the per-table registration (T2.2) is the trigger below.
    async fn create_widget(admin: &Client) {
        admin
            .batch_execute(&format!(
                "CREATE TABLE public.widget (id int);
                 GRANT INSERT ON public.widget TO {APP_ROLE};
                 CREATE TRIGGER trailrock_stamp BEFORE INSERT OR UPDATE OR DELETE ON public.widget
                     FOR EACH STATEMENT EXECUTE FUNCTION trailrock.stamp();"
            ))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn commit_without_operation_is_refused() {
        let Some((db, admin)) = installed().await else {
            return;
        };
        create_widget(&admin).await;
        let app = connect(&db, APP_ROLE, APP_ROLE).await;

        app.batch_execute("BEGIN").await.unwrap();
        app.execute("INSERT INTO public.widget VALUES (1)", &[])
            .await
            .unwrap();
        let error = app.batch_execute("COMMIT").await.unwrap_err();
        let message = error.as_db_error().map(|e| e.message()).unwrap_or_default();
        assert!(
            message.contains("has no operation"),
            "unexpected error: {error:?}"
        );

        let widgets = column(&admin, "SELECT id::text FROM public.widget").await;
        assert!(widgets.is_empty(), "the refused commit left {widgets:?}");
    }

    #[tokio::test]
    async fn commit_with_operation_is_stamped() {
        let Some((db, admin)) = installed().await else {
            return;
        };
        create_widget(&admin).await;
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let operation = Uuid::now_v7();

        app.batch_execute("BEGIN").await.unwrap();
        app.execute(
            "SELECT set_config('trailrock.operation_id', $1, true),
                    set_config('trailrock.ctx', $2, true),
                    set_config('ca.redaction_request_id', 'redaction-1', true)",
            &[
                &operation.to_string(),
                &r#"{"actor_kind": "service_account", "service": "demo"}"#,
            ],
        )
        .await
        .unwrap();
        app.execute("INSERT INTO public.widget VALUES (1)", &[])
            .await
            .unwrap();
        app.execute("INSERT INTO public.widget VALUES (2)", &[])
            .await
            .unwrap();
        // The app role may insert an outbox event; its trigger finds the stamp that exists.
        app.execute(
            "INSERT INTO trailrock.event_outbox
                 (tenant_id, action_type, target_type, target_id, target_descriptor, actor_name,
                  actor_organization, actor_role_at_action, severity, payload_text)
             VALUES (uuidv7(), 'widget.created', 'widget', '1', 'widget 1', 'n', 'o', 'r', 'info', '{}')",
            &[],
        )
        .await
        .unwrap();
        app.batch_execute("COMMIT").await.unwrap();

        let stamps = admin
            .query(
                "SELECT operation_id, actor_kind::text, service, db_role::text, redaction_request_id,
                        flags::text
                   FROM trailrock.tx_context",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(stamps.len(), 1, "one stamp for three statements");
        let stamp = &stamps[0];
        assert_eq!(stamp.get::<_, Option<Uuid>>(0), Some(operation));
        assert_eq!(stamp.get::<_, String>(1), "service_account");
        assert_eq!(stamp.get::<_, String>(2), "demo");
        assert_eq!(stamp.get::<_, String>(3), APP_ROLE);
        assert_eq!(
            stamp.get::<_, Option<String>>(4).as_deref(),
            Some("redaction-1")
        );
        assert_eq!(stamp.get::<_, String>(5), "{}");
        assert_eq!(
            column(&admin, "SELECT id::text FROM public.widget ORDER BY id")
                .await
                .len(),
            2
        );
        assert_eq!(
            column(&admin, "SELECT action_type FROM trailrock.event_outbox").await,
            ["widget.created"]
        );
    }
}
