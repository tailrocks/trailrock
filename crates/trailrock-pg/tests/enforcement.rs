//! The deferred enforcement trigger of `trailrock.tx_context` (rules K2 and K12) against a real
//! `postgres:19`.
//!
//! Without Docker a test prints a note and passes, unless `TRAILROCK_REQUIRE_DOCKER=1`.

mod common;

mod enforcement {
    use trailrock_pg::{Finding, check};
    use uuid::Uuid;

    use crate::common::{
        APP_ROLE, INSERT_WIDGET, WIDGET, bypass_role, column, connect, message, with_widget,
    };

    const SET_OPERATION: &str = "SELECT set_config('trailrock.operation_id', $1, true)";

    async fn widgets(admin: &tokio_postgres::Client) -> Vec<String> {
        column(admin, "SELECT id::text FROM public.widget").await
    }

    #[tokio::test]
    async fn commit_without_operation_is_rejected() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;

        app.batch_execute("BEGIN").await.unwrap();
        app.batch_execute(INSERT_WIDGET).await.unwrap();
        let error = app.batch_execute("COMMIT").await.unwrap_err();
        assert!(message(&error).contains("has no operation"), "{error:?}");

        assert!(
            widgets(&admin).await.is_empty(),
            "the refused commit kept a row"
        );
        assert!(
            column(&admin, "SELECT id::text FROM trailrock.tx_context")
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn changed_operation_id_is_rejected() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        let (first, second) = (Uuid::now_v7().to_string(), Uuid::now_v7().to_string());

        // Setting the same operation again is harmless.
        app.batch_execute("BEGIN").await.unwrap();
        app.query(SET_OPERATION, &[&first]).await.unwrap();
        app.batch_execute(INSERT_WIDGET).await.unwrap();
        app.query(SET_OPERATION, &[&first]).await.unwrap();
        app.batch_execute("COMMIT").await.unwrap();
        assert_eq!(widgets(&admin).await.len(), 1);

        // Another operation after the first write fails the commit, and so does clearing it.
        for later in [second.as_str(), ""] {
            app.batch_execute("BEGIN").await.unwrap();
            app.query(SET_OPERATION, &[&first]).await.unwrap();
            app.batch_execute(INSERT_WIDGET).await.unwrap();
            app.query(SET_OPERATION, &[&later]).await.unwrap();
            let error = app.batch_execute("COMMIT").await.unwrap_err();
            assert!(
                message(&error).contains("changed its operation id"),
                "{later:?}: {error:?}"
            );
        }
        assert_eq!(
            widgets(&admin).await.len(),
            1,
            "a refused commit kept a row"
        );
    }

    #[tokio::test]
    async fn bypass_member_may_commit_unattributed() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        bypass_role(&admin, "demo_migrator").await;
        let migrator = connect(&db, "demo_migrator", "demo_migrator").await;

        migrator.batch_execute("BEGIN").await.unwrap();
        migrator.batch_execute(INSERT_WIDGET).await.unwrap();
        migrator.batch_execute("COMMIT").await.unwrap();

        assert_eq!(widgets(&admin).await.len(), 1);
        assert_eq!(
            column(
                &admin,
                "SELECT coalesce(operation_id::text, 'none') || ' ' || flags::text || ' ' || db_role
                   FROM trailrock.tx_context"
            )
            .await,
            ["none {unattributed} demo_migrator"]
        );
    }

    #[tokio::test]
    async fn catalog_check_reports_dropped_enforcement() {
        let Some((db, admin)) = with_widget().await else {
            return;
        };
        let clean = check(&admin, &[WIDGET]).await.unwrap();
        assert!(clean.is_empty(), "{clean:?}");

        admin
            .batch_execute("DROP TRIGGER require_operation ON trailrock.tx_context")
            .await
            .unwrap();
        assert_eq!(
            check(&admin, &[WIDGET]).await.unwrap(),
            [Finding::EnforcementOff]
        );

        // What the trigger guards: with it gone, an unattributed commit goes through.
        let app = connect(&db, APP_ROLE, APP_ROLE).await;
        app.batch_execute("BEGIN").await.unwrap();
        app.batch_execute(INSERT_WIDGET).await.unwrap();
        app.batch_execute("COMMIT").await.unwrap();
    }
}
