//! The stamp trigger (`trailrock.stamp()`) against a real `postgres:19`.
//!
//! Without Docker a test prints a note and passes, unless `TRAILROCK_REQUIRE_DOCKER=1`.

mod common;

mod stamp {
    use tokio_postgres::Client;
    use tokio_postgres::error::SqlState;
    use uuid::Uuid;

    use crate::common::{
        APP_ROLE, INSERT_WIDGET, bypass_role, column, connect, message, with_widget,
    };

    const SET_CONTEXT: &str = "SELECT set_config('trailrock.operation_id', $1, true),
                                      set_config('trailrock.ctx', $2, true)";
    const SERVICE_CTX: &str = r#"{"actor_kind": "service_account", "service": "demo"}"#;

    /// Opens a transaction on `app` that carries `operation` and `ctx`.
    async fn begin(app: &Client, operation: Uuid, ctx: &str) {
        app.batch_execute("BEGIN").await.unwrap();
        app.query(SET_CONTEXT, &[&operation.to_string(), &ctx])
            .await
            .unwrap();
    }

    async fn stamps(admin: &Client) -> Vec<String> {
        column(
            admin,
            "SELECT coalesce(operation_id::text, 'none') || ' ' || actor_kind::text || ' '
                    || service || ' ' || flags::text || ' ' || db_role
               FROM trailrock.tx_context ORDER BY stamp_date",
        )
        .await
    }

    #[tokio::test]
    async fn one_tx_context_per_transaction() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let operation = Uuid::now_v7();

        begin(&app, operation, SERVICE_CTX).await;
        for _ in 0..3 {
            app.batch_execute(INSERT_WIDGET).await.unwrap();
        }
        app.batch_execute("UPDATE public.widget SET name = 'x'; DELETE FROM public.widget")
            .await
            .unwrap();
        app.batch_execute("COMMIT").await.unwrap();

        assert_eq!(
            stamps(&admin).await,
            [format!("{operation} service_account demo {{}} {APP_ROLE}")]
        );
    }

    #[tokio::test]
    async fn unset_context_gives_null_operation_and_unattributed() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        bypass_role(&admin, "demo_migrator").await;
        let migrator = connect(&db, "demo_migrator", "demo_migrator").await;

        migrator.batch_execute(INSERT_WIDGET).await.unwrap();

        assert_eq!(
            stamps(&admin).await,
            ["none system unknown {unattributed} demo_migrator"]
        );
    }

    #[tokio::test]
    async fn session_cannot_suppress_stamp() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let operation = Uuid::now_v7();

        // Whatever a session sets by hand, the guard is the stamp row and not a setting.
        app.batch_execute(
            "SET trailrock.stamped = 'on';
             SET trailrock.stamp = 'off';
             SET trailrock.tx_context = 'done';
             SET trailrock.operation_id = '';",
        )
        .await
        .unwrap();
        begin(&app, operation, SERVICE_CTX).await;
        app.query("SELECT set_config('trailrock.stamped', 'on', true)", &[])
            .await
            .unwrap();
        app.batch_execute(INSERT_WIDGET).await.unwrap();
        app.batch_execute("COMMIT").await.unwrap();

        assert_eq!(
            stamps(&admin).await,
            [format!("{operation} service_account demo {{}} {APP_ROLE}")]
        );
    }

    #[tokio::test]
    async fn db_role_and_client_addr_are_filled_by_the_server() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let forged = r#"{"actor_kind": "system", "service": "demo",
                         "db_role": "postgres", "client_addr": "203.0.113.9"}"#;

        begin(&app, Uuid::now_v7(), forged).await;
        app.batch_execute(INSERT_WIDGET).await.unwrap();
        app.batch_execute("COMMIT").await.unwrap();

        let row = admin
            .query_one(
                "SELECT db_role::text, host(client_addr) FROM trailrock.tx_context",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, String>(0), APP_ROLE);
        let addr: Option<String> = row.get(1);
        let addr = addr.expect("the connection came over TCP, so the server knows the address");
        assert_ne!(addr, "203.0.113.9");
    }

    #[tokio::test]
    async fn truncate_is_refused_for_app_and_stamped_for_bypass() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        bypass_role(&admin, "demo_migrator").await;
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let migrator = connect(&db, "demo_migrator", "demo_migrator").await;

        let error = app
            .batch_execute("TRUNCATE public.widget")
            .await
            .unwrap_err();
        assert!(message(&error).contains("TRUNCATE is refused"), "{error:?}");
        assert!(stamps(&admin).await.is_empty(), "the refusal left a stamp");

        migrator
            .batch_execute("TRUNCATE public.widget")
            .await
            .unwrap();
        assert_eq!(
            stamps(&admin).await,
            ["none system unknown {unattributed} demo_migrator"]
        );
    }

    #[tokio::test]
    async fn rolled_back_savepoint_that_was_the_first_touch_still_yields_one_stamp() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let operation = Uuid::now_v7();

        begin(&app, operation, SERVICE_CTX).await;
        app.batch_execute("SAVEPOINT first_touch").await.unwrap();
        app.batch_execute(INSERT_WIDGET).await.unwrap();
        app.batch_execute("ROLLBACK TO first_touch").await.unwrap();
        app.batch_execute(INSERT_WIDGET).await.unwrap();
        app.batch_execute("COMMIT").await.unwrap();

        assert_eq!(
            stamps(&admin).await,
            [format!("{operation} service_account demo {{}} {APP_ROLE}")]
        );
        assert_eq!(
            column(&admin, "SELECT id::text FROM public.widget")
                .await
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn app_role_cannot_read_or_write_tx_context() {
        let Some((db, _admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        for sql in [
            "SELECT 1 FROM trailrock.tx_context",
            "INSERT INTO trailrock.tx_context (actor_kind, service) VALUES ('system', 'forged')",
            "DELETE FROM trailrock.tx_context",
        ] {
            let error = app.query(sql, &[]).await.unwrap_err();
            assert_eq!(
                error.as_db_error().map(|e| e.code().clone()),
                Some(SqlState::INSUFFICIENT_PRIVILEGE),
                "{sql}: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn update_of_outbox_and_stamp_is_refused() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let operation = Uuid::now_v7();

        begin(&app, operation, SERVICE_CTX).await;
        app.batch_execute(
            "INSERT INTO trailrock.event_outbox
                 (tenant_id, action_type, target_type, target_id, target_descriptor, actor_name,
                  actor_organization, actor_role_at_action, severity, payload_text)
             VALUES (uuidv7(), 'widget.viewed', 'widget', '1', 'widget 1', 'n', 'o', 'r', 'info', '{}')",
        )
        .await
        .unwrap();
        app.batch_execute("COMMIT").await.unwrap();

        // The table owner, not the app role: the app has no UPDATE grant, so its error would
        // pass even with the trigger gone.
        for sql in [
            "UPDATE trailrock.event_outbox SET actor_name = 'changed'",
            "UPDATE trailrock.tx_context SET service = 'changed'",
        ] {
            let error = admin.batch_execute(sql).await.unwrap_err();
            assert!(message(&error).contains("append-only"), "{sql}: {error:?}");
        }
        assert_eq!(
            column(&admin, "SELECT actor_name FROM trailrock.event_outbox").await,
            ["n"]
        );
        assert_eq!(
            column(&admin, "SELECT service FROM trailrock.tx_context").await,
            ["demo"]
        );
    }

    #[tokio::test]
    async fn a_transaction_that_only_audits_is_stamped() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let operation = Uuid::now_v7();

        begin(&app, operation, SERVICE_CTX).await;
        app.batch_execute(
            "INSERT INTO trailrock.event_outbox
                 (tenant_id, action_type, target_type, target_id, target_descriptor, actor_name,
                  actor_organization, actor_role_at_action, severity, payload_text)
             VALUES (uuidv7(), 'widget.viewed', 'widget', '1', 'widget 1', 'n', 'o', 'r', 'info', '{}')",
        )
        .await
        .unwrap();
        app.batch_execute("COMMIT").await.unwrap();

        assert_eq!(
            stamps(&admin).await,
            [format!("{operation} service_account demo {{}} {APP_ROLE}")]
        );
        assert!(
            column(&admin, "SELECT id::text FROM public.widget")
                .await
                .is_empty()
        );
    }
}
