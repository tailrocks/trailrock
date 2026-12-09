//! `AuditedTransaction` on a pooled connection against a real `postgres:19`.
//!
//! Without Docker a test prints a note and passes, unless `TRAILROCK_REQUIRE_DOCKER=1`.
#![cfg(feature = "deadpool")]

mod common;

mod audited_tx {
    use deadpool_postgres::{GenericClient, Manager, ManagerConfig, Pool, RecyclingMethod};
    use serde::Serialize;
    use tokio_postgres::NoTls;
    use trailrock_core::{
        ActorKind, AuditEvent, OperationId, OperationKind, ServiceName, StampContext, TenantId,
        Transactional,
    };
    use trailrock_pg::{AuditedTransaction, EventFields, Severity};
    use uuid::Uuid;

    use crate::common::{APP_ROLE, Db, column, installed};

    #[derive(Serialize)]
    struct WidgetCreated {
        widget: u32,
    }

    impl AuditEvent for WidgetCreated {
        const ACTION: &'static str = "widget.created";
        type Mode = Transactional;
    }

    /// One connection, so the next checkout is the same session.
    fn pool(db: &Db) -> Pool {
        let mut config = tokio_postgres::Config::new();
        config
            .host(&db.host)
            .port(db.port)
            .user(APP_ROLE)
            .password(APP_ROLE)
            .dbname("postgres");
        let manager = Manager::from_config(
            config,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        Pool::builder(manager).max_size(1).build().unwrap()
    }

    fn ctx() -> StampContext {
        StampContext {
            parent_operation_id: None,
            operation_kind: OperationKind("test".into()),
            actor_kind: ActorKind::System,
            actor_user_id: None,
            actor_session_id: None,
            actor_label: None,
            service: ServiceName("demo".into()),
            flags: vec![],
        }
    }

    fn fields() -> EventFields<'static> {
        EventFields {
            tenant_id: TenantId(Uuid::now_v7()),
            investigation_id: None,
            target_type: "widget",
            target_id: "1",
            target_descriptor: "widget 1",
            actor_user_id: None,
            actor_name: "n",
            actor_organization: "o",
            actor_jurisdiction: None,
            actor_role_at_action: "r",
            session_id: None,
            tenant_admin_override: false,
            reason: None,
            severity: Severity::Info,
        }
    }

    async fn setting(client: &impl GenericClient, name: &str) -> String {
        client
            .query_one("SELECT COALESCE(current_setting($1, true), '')", &[&name])
            .await
            .unwrap()
            .get(0)
    }

    async fn pid(client: &impl GenericClient) -> i32 {
        client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0)
    }

    #[tokio::test]
    async fn guc_does_not_leak_to_next_checkout() {
        let Some((db, _admin)) = installed().await else {
            return;
        };
        let pool = pool(&db);
        for commit in [true, false] {
            let operation = OperationId::new();
            let mut client = pool.get().await.unwrap();
            let session = pid(&client).await;
            let tx = AuditedTransaction::begin(&mut client, operation, &ctx())
                .await
                .unwrap();
            assert_eq!(
                setting(&*tx, "trailrock.operation_id").await,
                operation.as_uuid().to_string()
            );
            assert!(setting(&*tx, "trailrock.ctx").await.contains("\"demo\""));
            if commit {
                tx.commit().await.unwrap();
            } else {
                tx.rollback().await.unwrap();
            }
            drop(client);

            let next = pool.get().await.unwrap();
            assert_eq!(pid(&next).await, session, "the pool gave another session");
            assert_eq!(setting(&next, "trailrock.operation_id").await, "");
            assert_eq!(setting(&next, "trailrock.ctx").await, "");
        }
    }

    #[tokio::test]
    async fn rolled_back_transaction_leaves_no_event() {
        let Some((db, admin)) = installed().await else {
            return;
        };
        let pool = pool(&db);
        let mut client = pool.get().await.unwrap();
        let tx = AuditedTransaction::begin(&mut client, OperationId::new(), &ctx())
            .await
            .unwrap();
        tx.event(&WidgetCreated { widget: 1 }, &fields())
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        assert!(
            column(&admin, "SELECT id::text FROM trailrock.event_outbox")
                .await
                .is_empty()
        );
        assert!(
            column(&admin, "SELECT id::text FROM trailrock.tx_context")
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn committed_event_is_in_the_outbox_under_the_operation() {
        let Some((db, admin)) = installed().await else {
            return;
        };
        let pool = pool(&db);
        let operation = OperationId::new();
        let mut client = pool.get().await.unwrap();
        let tx = AuditedTransaction::begin(&mut client, operation, &ctx())
            .await
            .unwrap();
        tx.event(&WidgetCreated { widget: 7 }, &fields())
            .await
            .unwrap();
        tx.commit().await.unwrap();

        assert_eq!(
            column(
                &admin,
                "SELECT action_type || ' ' || severity::text || ' ' || payload_text
                   FROM trailrock.event_outbox"
            )
            .await,
            [r#"widget.created info {"widget":7}"#]
        );
        assert_eq!(
            column(
                &admin,
                "SELECT operation_id::text FROM trailrock.tx_context"
            )
            .await,
            [operation.as_uuid().to_string()]
        );
    }

    #[test]
    fn best_effort_event_is_a_compile_error_in_a_transaction() {
        let cases = trybuild::TestCases::new();
        cases.pass("tests/ui/audited_tx/transactional_event.rs");
        cases.compile_fail("tests/ui/audited_tx/no_*.rs");
    }
}
