CREATE SCHEMA IF NOT EXISTS trailrock;
DO $$ BEGIN CREATE TYPE trailrock.actor_kind     AS ENUM ('user', 'service_account', 'job', 'system'); EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN CREATE TYPE trailrock.stamp_flag     AS ENUM ('unattributed', 'actor_mismatch', 'untrusted_context'); EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN CREATE TYPE trailrock.audit_severity AS ENUM ('info', 'notice', 'warning', 'critical'); EXCEPTION WHEN duplicate_object THEN NULL; END $$;   -- SPEC-010 names a severity column and no values; a proposal (00 F0.3)
DO $$ BEGIN CREATE TYPE trailrock.capture_class  AS ENUM ('evidence', 'personal'); EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN CREATE TYPE trailrock.column_policy  AS ENUM ('keep', 'hash', 'omit'); EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS trailrock.tx_context (          -- one row per transaction that touches an audited table
    id                  uuid        NOT NULL DEFAULT uuidv7(),
    xid                 xid8        NOT NULL DEFAULT pg_current_xact_id(),
    tenant_id           uuid,                            -- kit.tenant_id when the transaction set it
    operation_id        uuid,                            -- NULL: unattributed
    parent_operation_id uuid,
    operation_kind      text,
    actor_kind          trailrock.actor_kind NOT NULL,
    actor_user_id       uuid,
    actor_session_id    uuid,
    actor_label         text,
    service             text        NOT NULL,
    flags               trailrock.stamp_flag[] NOT NULL DEFAULT '{}',
    db_role             name        NOT NULL DEFAULT session_user,     -- set by the server, not by the session
    client_addr         inet        DEFAULT inet_client_addr(),        -- NULL on a local socket
    stamp_date          timestamptz NOT NULL DEFAULT clock_timestamp(),
    redaction_request_id text,                          -- set by stamp() from the transaction setting ca.redaction_request_id, which a product's redaction function sets (7.4, T4.9)
    CONSTRAINT tx_context_pkey PRIMARY KEY (id),
    CONSTRAINT tx_context_xid_key UNIQUE (xid),
    CONSTRAINT tx_context_unattributed CHECK ((operation_id IS NULL) = ('unattributed' = ANY (flags))),
    CONSTRAINT tx_context_actor_user CHECK ((actor_kind = 'user') = (actor_user_id IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS tx_context_age ON trailrock.tx_context (stamp_date);

CREATE TABLE IF NOT EXISTS trailrock.event_outbox (        -- semantic events; one row per TenantTx::audit call
    id                    uuid        NOT NULL DEFAULT uuidv7(),
    tenant_id             uuid        NOT NULL,
    investigation_id      uuid,                          -- the one service column that SPEC-010 lists on every row
    action_type           text        NOT NULL,
    target_type           text        NOT NULL,
    target_id             text        NOT NULL,
    target_descriptor     text        NOT NULL,
    actor_user_id         uuid,
    actor_name            text        NOT NULL,
    actor_organization    text        NOT NULL,
    actor_jurisdiction    text,
    actor_role_at_action  text        NOT NULL,
    session_id            uuid,
    tenant_admin_override boolean     NOT NULL DEFAULT false,
    reason                text,
    severity              trailrock.audit_severity NOT NULL,
    payload_text          text        NOT NULL,          -- the exact text that the audit store keeps
    occurred_date         timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT event_outbox_pkey PRIMARY KEY (id),
    CONSTRAINT event_outbox_action_type CHECK (char_length(action_type) <= 100 AND action_type ~ '^[a-z_]+(\.[a-z_]+)+$'),
    CONSTRAINT event_outbox_payload_size CHECK (octet_length(payload_text) <= 65536)
);
CREATE INDEX IF NOT EXISTS event_outbox_age ON trailrock.event_outbox (occurred_date);

CREATE TABLE IF NOT EXISTS trailrock.audited_table (       -- the capture policy, versioned with the schema; the sink reads it
    schema_name   name NOT NULL,
    table_name    name NOT NULL,
    capture_class trailrock.capture_class NOT NULL,
    key_columns   name[] NOT NULL,
    CONSTRAINT audited_table_pkey PRIMARY KEY (schema_name, table_name),
    CONSTRAINT audited_table_key CHECK (cardinality(key_columns) >= 1)
);
CREATE TABLE IF NOT EXISTS trailrock.audited_column (
    schema_name name NOT NULL,
    table_name  name NOT NULL,
    column_name name NOT NULL,
    policy      trailrock.column_policy NOT NULL,
    CONSTRAINT audited_column_pkey PRIMARY KEY (schema_name, table_name, column_name),
    CONSTRAINT audited_column_table_fkey FOREIGN KEY (schema_name, table_name) REFERENCES trailrock.audited_table
);

-- One publication per database: an etl pipeline names exactly one. It carries the stamps and the outbox from the start;
-- the registration of each audited table adds that table (trailrock_pg::AuditedTable::registration_sql).
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'trailrock_pub') THEN
        CREATE PUBLICATION trailrock_pub FOR TABLE trailrock.tx_context, trailrock.event_outbox;
    END IF;
END $$;
COMMENT ON PUBLICATION trailrock_pub IS 'The one logical-replication publication of the audit kit: the stamps, the outbox and every audited table. The sink names it. Tables join it through the registration SQL of audited_table!.';

-- The version of this file. The installer skips a database whose newest row equals its SCHEMA_VERSION.
CREATE TABLE IF NOT EXISTS trailrock.schema_version (
    version      integer     NOT NULL,
    applied_date timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT schema_version_pkey PRIMARY KEY (version)
);

CREATE OR REPLACE FUNCTION trailrock.stamp() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = trailrock, pg_temp AS $$
DECLARE
    ctx   jsonb := NULLIF(current_setting('trailrock.ctx', true), '')::jsonb;
    op    uuid  := NULLIF(current_setting('trailrock.operation_id', true), '')::uuid;
    flags trailrock.stamp_flag[];
BEGIN
    IF EXISTS (SELECT 1 FROM trailrock.tx_context WHERE xid = pg_current_xact_id()) THEN
        RETURN NULL;                                     -- this transaction is already stamped (the guard is the row, not a setting)
    END IF;
    flags := ARRAY(SELECT jsonb_array_elements_text(COALESCE(ctx -> 'flags', '[]'::jsonb)))::trailrock.stamp_flag[];
    IF op IS NULL AND NOT 'unattributed' = ANY (flags) THEN
        flags := flags || 'unattributed'::trailrock.stamp_flag;
    END IF;
    INSERT INTO trailrock.tx_context (tenant_id, operation_id, parent_operation_id, operation_kind, actor_kind,
                                      actor_user_id, actor_session_id, actor_label, service, flags, redaction_request_id)
    VALUES (NULLIF(current_setting('kit.tenant_id', true), '')::uuid, op, (ctx ->> 'parent_operation_id')::uuid,
            ctx ->> 'operation_kind', COALESCE((ctx ->> 'actor_kind')::trailrock.actor_kind, 'system'),
            (ctx ->> 'actor_user_id')::uuid, (ctx ->> 'actor_session_id')::uuid, ctx ->> 'actor_label',
            COALESCE(ctx ->> 'service', 'unknown'), flags,
            NULLIF(current_setting('ca.redaction_request_id', true), ''));
    RETURN NULL;
END $$;

-- The role is cluster-wide. Create it when the cluster has none yet (Ansible creates it in production), because
-- pg_has_role() raises an error for a role that does not exist, and every commit would then fail.
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'trailrock_bypass') THEN
        CREATE ROLE trailrock_bypass NOLOGIN;
    END IF;
END $$;

-- Enforcement, on from the first migration: a commit without an operation id fails,
-- except for members of trailrock_bypass (migrations, admin sessions). The role is created with the other roles by Ansible (plan 07).
CREATE OR REPLACE FUNCTION trailrock.require_operation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF pg_has_role(session_user, 'trailrock_bypass', 'member') THEN
        RETURN NULL;
    END IF;
    IF NEW.operation_id IS NULL THEN
        RAISE EXCEPTION 'transaction % has no operation: trailrock.operation_id is unset', NEW.xid;
    END IF;
    IF NEW.operation_id IS DISTINCT FROM NULLIF(current_setting('trailrock.operation_id', true), '')::uuid THEN
        RAISE EXCEPTION 'transaction % changed its operation id after the first write', NEW.xid;
    END IF;
    RETURN NULL;
END $$;
-- A constraint trigger cannot be replaced, so it is created only when it is missing.
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'require_operation' AND tgrelid = 'trailrock.tx_context'::regclass) THEN
        CREATE CONSTRAINT TRIGGER require_operation AFTER INSERT ON trailrock.tx_context
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION trailrock.require_operation();
    END IF;
END $$;

-- TRUNCATE carries no before image, so an audited table refuses it unless the session is a member of trailrock_bypass.
CREATE OR REPLACE FUNCTION trailrock.reject_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT pg_has_role(session_user, 'trailrock_bypass', 'member') THEN
        RAISE EXCEPTION 'table % is audited: TRUNCATE is refused because it carries no before image', TG_TABLE_NAME;
    END IF;
    RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION trailrock.reject_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'table % is append-only for the application', TG_TABLE_NAME; END $$;
CREATE OR REPLACE TRIGGER reject_update BEFORE UPDATE ON trailrock.event_outbox FOR EACH STATEMENT EXECUTE FUNCTION trailrock.reject_update();
CREATE OR REPLACE TRIGGER reject_update BEFORE UPDATE ON trailrock.tx_context   FOR EACH STATEMENT EXECUTE FUNCTION trailrock.reject_update();
-- A transaction that only audits is stamped too.
CREATE OR REPLACE TRIGGER trailrock_stamp BEFORE INSERT ON trailrock.event_outbox
    FOR EACH STATEMENT EXECUTE FUNCTION trailrock.stamp();

COMMENT ON SCHEMA trailrock IS 'The capture schema of the audit kit (Trailrock): transaction stamps, the event outbox and the capture policy. Installed by trailrock-pg; the version is in schema_version.';
COMMENT ON TABLE trailrock.schema_version IS 'Versions of the capture schema that were installed, one row each. The installer reads the newest row and skips an install that is already current.';
COMMENT ON COLUMN trailrock.schema_version.version IS 'Version number of the capture DDL (SCHEMA_VERSION of trailrock-pg).';
COMMENT ON COLUMN trailrock.schema_version.applied_date IS 'Wall-clock time (clock_timestamp()) at which this version was first installed.';
COMMENT ON FUNCTION trailrock.stamp() IS 'Statement trigger of an audited table. Writes the one tx_context row of the transaction from the settings trailrock.operation_id and trailrock.ctx; later statements find the row and do nothing. SECURITY DEFINER, so the app role needs no grant on tx_context.';
COMMENT ON FUNCTION trailrock.require_operation() IS 'Deferred trigger function of tx_context. Fails the commit of a transaction that has no operation id, or whose operation id changed after the stamp, unless the session user is a member of trailrock_bypass (K2, K12).';
COMMENT ON FUNCTION trailrock.reject_truncate() IS 'Trigger function that an audited table attaches BEFORE TRUNCATE: refuses TRUNCATE unless the session user is a member of trailrock_bypass, because TRUNCATE carries no before image.';
COMMENT ON FUNCTION trailrock.reject_update() IS 'Trigger function that refuses every UPDATE of the append-only tables event_outbox and tx_context (K9).';
COMMENT ON TRIGGER require_operation ON trailrock.tx_context IS 'Fails the commit of a stamped transaction that has no operation id (K2, K12).';
COMMENT ON TRIGGER reject_update ON trailrock.tx_context IS 'Refuses every UPDATE: stamps are append-only (K9).';
COMMENT ON TRIGGER reject_update ON trailrock.event_outbox IS 'Refuses every UPDATE: outbox events are append-only (K9).';
COMMENT ON TRIGGER trailrock_stamp ON trailrock.event_outbox IS 'Stamps a transaction that only audits, so its events carry an operation (K1).';

COMMENT ON TABLE trailrock.tx_context IS 'Deletion class retention 30 days. One row per transaction that touched an audited table: the operation, the actor, the service, the database role and the client address. Written only by trailrock.stamp(); the app role has no grant on it.';
COMMENT ON COLUMN trailrock.tx_context.id IS 'Row id, a UUIDv7 made by the database. New in the audit kit (task T2.1).';
COMMENT ON COLUMN trailrock.tx_context.xid IS 'The Postgres transaction id (xid8) that this stamp belongs to. Unique, so a transaction has at most one stamp; the stamp function reads this column to know the transaction is already stamped.';
COMMENT ON COLUMN trailrock.tx_context.tenant_id IS 'The tenant from the transaction setting kit.tenant_id, when the transaction set it. A transaction that touches several tenants gets one stamp with this tenant (K12). No foreign key: the tenant row lives in another service''s database.';
COMMENT ON COLUMN trailrock.tx_context.operation_id IS 'The operation that the transaction belongs to, from the setting trailrock.operation_id. NULL means unattributed; the flag unattributed is then set (K1). No foreign key: operations are not rows of this database.';
COMMENT ON COLUMN trailrock.tx_context.parent_operation_id IS 'The operation that started this one, from the stamp context JSON. NULL for a root operation. No foreign key: operations are not rows of this database.';
COMMENT ON COLUMN trailrock.tx_context.operation_kind IS 'Kind of the operation, for example graphql.mutation, from the stamp context JSON. NULL when the session did not set it.';
COMMENT ON COLUMN trailrock.tx_context.actor_kind IS 'Who acted: user, service_account, job or system. A transaction with no context is stamped system (K1). A user stamp must carry actor_user_id.';
COMMENT ON COLUMN trailrock.tx_context.actor_user_id IS 'The acting user, from the stamp context JSON; set exactly when actor_kind is user. A claim of the session until the sink compares it with the gateway''s verified record (K15). No foreign key: the user lives in the identity database.';
COMMENT ON COLUMN trailrock.tx_context.actor_session_id IS 'The session of the acting user, from the stamp context JSON. NULL when there is none (a job, a service account). No foreign key: the session lives in the identity database.';
COMMENT ON COLUMN trailrock.tx_context.actor_label IS 'Free-text name of the actor for people reading the trail, from the stamp context JSON. NULL when none.';
COMMENT ON COLUMN trailrock.tx_context.service IS 'Name of the service that opened the transaction, from the stamp context JSON; unknown when the session sent none.';
COMMENT ON COLUMN trailrock.tx_context.flags IS 'Flags that the stamp already carries (unattributed, actor_mismatch, untrusted_context). An empty array means none. The stamp function adds unattributed when there is no operation id.';
COMMENT ON COLUMN trailrock.tx_context.db_role IS 'The database role that the session connected as (session_user). Set by the server, not by the session, so a session cannot choose it. The sink flags foreign_session when it is not the service''s app or system role (K10).';
COMMENT ON COLUMN trailrock.tx_context.client_addr IS 'Client network address of the session (inet_client_addr()). Set by the server. NULL on a local socket.';
COMMENT ON COLUMN trailrock.tx_context.stamp_date IS 'Wall-clock time (clock_timestamp()) at which the stamp was written. The janitor deletes stamps older than 30 days (K8).';
COMMENT ON COLUMN trailrock.tx_context.redaction_request_id IS 'Id of a legal redaction request, copied by stamp() from the transaction setting ca.redaction_request_id when a product''s redaction function set it (section 7.4, T4.9). NULL for every other transaction.';
COMMENT ON TABLE trailrock.event_outbox IS 'Semantic events of one product database. One row per TenantTx::audit call, inserted in the same transaction as the change, so a rolled-back change leaves no event and a committed one cannot lose its event (K3). The sink streams it to the audit store as audit_event. Insert-only for the app role; rows older than 30 days are deleted by the janitor (K8).';
COMMENT ON COLUMN trailrock.event_outbox.id IS 'Event id, a UUIDv7. It becomes audit_event.id.';
COMMENT ON COLUMN trailrock.event_outbox.tenant_id IS 'The tenant that the event belongs to. No foreign key: the tenant row lives in another service''s database.';
COMMENT ON COLUMN trailrock.event_outbox.investigation_id IS 'The investigation the event concerns, the one service column that SPEC-010 lists on every row. NULL when the event concerns no investigation. No foreign key: the investigation lives in the investigation database.';
COMMENT ON COLUMN trailrock.event_outbox.action_type IS 'Event name in the SPEC-010 taxonomy, lowercase words joined by dots, for example agent.turn_finished. At most 100 characters.';
COMMENT ON COLUMN trailrock.event_outbox.target_type IS 'Kind of object the action touched, for example panoptes_turn or mcp_tool.';
COMMENT ON COLUMN trailrock.event_outbox.target_id IS 'Identifier of the touched object as text, for example a tool name or a turn key.';
COMMENT ON COLUMN trailrock.event_outbox.target_descriptor IS 'Short human-readable name of the target. Never a thread title or other free text of a user (section 5.4).';
COMMENT ON COLUMN trailrock.event_outbox.actor_user_id IS 'The acting user. NULL when the actor is not a user. No foreign key: the user lives in the identity database.';
COMMENT ON COLUMN trailrock.event_outbox.actor_name IS 'Display name of the actor at the time of the action.';
COMMENT ON COLUMN trailrock.event_outbox.actor_organization IS 'Name of the actor''s organisation at the time of the action.';
COMMENT ON COLUMN trailrock.event_outbox.actor_jurisdiction IS 'Jurisdiction of the actor, when SPEC-010 requires it. NULL when none.';
COMMENT ON COLUMN trailrock.event_outbox.actor_role_at_action IS 'The role the actor held when the action happened. It decides which visibility tier may read the event.';
COMMENT ON COLUMN trailrock.event_outbox.session_id IS 'The session of the actor, or the grant id for an OAuth-token caller of MCP. NULL when none. No foreign key: sessions live in the identity database.';
COMMENT ON COLUMN trailrock.event_outbox.tenant_admin_override IS 'True when a tenant administrator acted through an override. Default false.';
COMMENT ON COLUMN trailrock.event_outbox.reason IS 'Reason text, for example the ErrorInfo.reason of a failed turn. NULL when there is none.';
COMMENT ON COLUMN trailrock.event_outbox.severity IS 'info, notice, warning or critical. The value list is a proposal (00 F0.3), because SPEC-010 names a severity column and no values.';
COMMENT ON COLUMN trailrock.event_outbox.payload_text IS 'The exact JSON text of the event payload, at most 64 KB (the audit store keeps it unchanged). Individual events cap it lower, for example 4 KB.';
COMMENT ON COLUMN trailrock.event_outbox.occurred_date IS 'When the event happened, by the clock of the product database. It is the partition key of audit_event.';
COMMENT ON TABLE trailrock.audited_table IS 'The capture policy of the kit: one row per table that is row-captured. Versioned with the schema; the sink reads it. Filled by the registration SQL that trailrock-pg generates from the audited_table! declaration.';
COMMENT ON COLUMN trailrock.audited_table.schema_name IS 'Schema of the audited table.';
COMMENT ON COLUMN trailrock.audited_table.table_name IS 'Name of the audited table.';
COMMENT ON COLUMN trailrock.audited_table.capture_class IS 'evidence stores before and after images under the column policy; personal stores the key and changed column names only (K7).';
COMMENT ON COLUMN trailrock.audited_table.key_columns IS 'Names of the primary key columns, at least one. The sink builds pk_key from them.';
COMMENT ON TABLE trailrock.audited_column IS 'The capture policy of the kit for columns: one row per column of an audited table. A column with no row is treated as omit at run time and counted in trailrock_unclassified_column_total (K5).';
COMMENT ON COLUMN trailrock.audited_column.schema_name IS 'Schema of the column''s table. With table_name it references audited_table.';
COMMENT ON COLUMN trailrock.audited_column.table_name IS 'Table of the column. With schema_name it references audited_table.';
COMMENT ON COLUMN trailrock.audited_column.column_name IS 'Name of the column that the policy covers.';
COMMENT ON COLUMN trailrock.audited_column.policy IS 'keep stores the value, hash stores a keyed hash, omit stores nothing (section 9).';
COMMENT ON INDEX trailrock.tx_context_age IS 'Lets the janitor find stamps older than 30 days by stamp_date (K8).';
COMMENT ON INDEX trailrock.event_outbox_age IS 'Lets the janitor and the reconciliation job read the 30-day outbox window by occurred_date (K8, section 8).';
COMMENT ON TYPE trailrock.stamp_flag IS 'Flags that the stamp can carry: unattributed, actor_mismatch, untrusted_context.';
COMMENT ON TYPE trailrock.column_policy IS 'What the capture stores for a column: keep (the value), hash (a keyed hash), omit (nothing).';
COMMENT ON TYPE trailrock.actor_kind IS 'Who acted, in the capture kit: user, service_account, job, system.';
COMMENT ON TYPE trailrock.audit_severity IS 'Severity of an outbox event: info, notice, warning, critical. Values are a proposal (00 F0.3).';
COMMENT ON TYPE trailrock.capture_class IS 'Capture class of an audited table in the kit: evidence (values stored under the column policy) or personal (key and changed column names only).';

INSERT INTO trailrock.schema_version (version) VALUES (1) ON CONFLICT DO NOTHING;
