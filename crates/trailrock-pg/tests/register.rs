//! `audited_table!`, the registration SQL and `trailrock-pg check` against a real `postgres:19`.
//!
//! Without Docker a test prints a note and passes, unless `TRAILROCK_REQUIRE_DOCKER=1`.

mod common;

mod register {
    use std::process::Command;

    use tokio_postgres::Client;
    use trailrock_pg::{Finding, audited_table, check, register};

    use crate::common::{Db, column, installed};

    audited_table! {
        WIDGET {
            schema: "public",
            table: "widget",
            class: evidence,
            key: [tenant_id, id],
            columns: { tenant_id: keep, id: keep, name: hash },
        }
    }

    audited_table! {
        WIDGET_NARROW {
            schema: "public",
            table: "widget",
            class: personal,
            key: [tenant_id, id],
            columns: { tenant_id: keep, id: keep },
        }
    }

    #[test]
    fn table_without_tenant_id_or_class_does_not_compile() {
        let cases = trybuild::TestCases::new();
        cases.pass("tests/ui/register/declared.rs");
        cases.compile_fail("tests/ui/register/no_class.rs");
        #[cfg(target_os = "macos")]
        cases.compile_fail("tests/ui/register/no_tenant_id_macos.rs");
        #[cfg(not(target_os = "macos"))]
        cases.compile_fail("tests/ui/register/no_tenant_id.rs");
    }

    async fn create_widget(admin: &Client) {
        admin
            .batch_execute(
                "CREATE TABLE public.widget (
                     tenant_id uuid NOT NULL, id uuid NOT NULL, name text,
                     PRIMARY KEY (tenant_id, id))",
            )
            .await
            .unwrap();
    }

    /// A database with `public.widget` created and registered.
    async fn registered() -> Option<(Db, Client)> {
        let (db, admin) = installed().await?;
        create_widget(&admin).await;
        register(&admin, &WIDGET).await.unwrap();
        Some((db, admin))
    }

    /// Runs `trailrock-pg check` as a user would: its exit code and stderr.
    fn run_check(db: &Db) -> (Option<i32>, String) {
        let output = Command::new(env!("CARGO_BIN_EXE_trailrock-pg"))
            .args(["check", "--url", &db.url("postgres", "postgres")])
            .output()
            .unwrap();
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    #[tokio::test]
    async fn registration_wires_the_table_and_is_repeatable() {
        let Some((db, admin)) = registered().await else {
            return;
        };
        register(&admin, &WIDGET).await.unwrap();

        assert_eq!(
            column(
                &admin,
                "SELECT relreplident::text FROM pg_class WHERE oid = 'public.widget'::regclass"
            )
            .await,
            ["f"]
        );
        assert_eq!(
            column(
                &admin,
                "SELECT tgname::text FROM pg_trigger
                  WHERE tgrelid = 'public.widget'::regclass AND NOT tgisinternal ORDER BY 1"
            )
            .await,
            ["trailrock_reject_truncate", "trailrock_stamp"]
        );
        assert_eq!(
            column(
                &admin,
                "SELECT capture_class::text || ' ' || key_columns::text FROM trailrock.audited_table"
            )
            .await,
            ["evidence {tenant_id,id}"]
        );
        let policies =
            "SELECT column_name || '=' || policy::text FROM trailrock.audited_column ORDER BY 1";
        assert_eq!(
            column(&admin, policies).await,
            ["id=keep", "name=hash", "tenant_id=keep"]
        );
        assert_eq!(
            column(
                &admin,
                "SELECT schemaname || '.' || tablename FROM pg_publication_tables
                  WHERE pubname = 'trailrock_pub' ORDER BY 1"
            )
            .await,
            [
                "public.widget",
                "trailrock.event_outbox",
                "trailrock.tx_context"
            ]
        );
        let findings = check(&admin, &[WIDGET]).await.unwrap();
        assert!(findings.is_empty(), "{findings:?}");
        assert_eq!(run_check(&db), (Some(0), String::new()));

        // A narrower declaration of the same table converges: the dropped column loses its row.
        register(&admin, &WIDGET_NARROW).await.unwrap();
        assert_eq!(
            column(&admin, policies).await,
            ["id=keep", "tenant_id=keep"]
        );
    }

    #[tokio::test]
    async fn declared_table_that_is_not_registered_is_a_finding() {
        let Some((_db, admin)) = installed().await else {
            return;
        };
        create_widget(&admin).await;
        assert_eq!(
            check(&admin, &[WIDGET]).await.unwrap(),
            [Finding::NotRegistered {
                table: "public.widget".into()
            }]
        );
    }

    /// Breaks a registered table with `sql`, then expects `trailrock-pg check` to exit 1 and
    /// name `expected` on stderr.
    async fn check_fails_after(sql: &str, expected: &str) {
        let Some((db, admin)) = registered().await else {
            return;
        };
        admin.batch_execute(sql).await.unwrap();
        let (code, stderr) = run_check(&db);
        assert_eq!(code, Some(1), "stderr: {stderr}");
        assert!(stderr.contains(expected), "stderr: {stderr}");
    }

    #[tokio::test]
    async fn check_exits_nonzero_on_a_column_with_no_policy() {
        check_fails_after(
            "ALTER TABLE public.widget ADD COLUMN extra text",
            "public.widget.extra: column has no policy",
        )
        .await;
    }

    #[tokio::test]
    async fn check_exits_nonzero_on_a_dropped_trigger() {
        check_fails_after(
            "DROP TRIGGER trailrock_stamp ON public.widget",
            "public.widget: trigger trailrock_stamp is missing or disabled",
        )
        .await;
    }

    #[tokio::test]
    async fn check_exits_nonzero_on_a_table_that_left_the_publication() {
        check_fails_after(
            "ALTER PUBLICATION trailrock_pub DROP TABLE public.widget",
            "public.widget: not in publication trailrock_pub",
        )
        .await;
    }

    #[tokio::test]
    async fn check_exits_nonzero_on_an_unlogged_audited_table() {
        // Postgres refuses UNLOGGED for a published table, so the table leaves the publication
        // first, as a careless migration would do it.
        check_fails_after(
            "ALTER PUBLICATION trailrock_pub DROP TABLE public.widget;
             ALTER TABLE public.widget SET UNLOGGED",
            "public.widget: table is UNLOGGED",
        )
        .await;
    }
}
