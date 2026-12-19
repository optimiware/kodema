package postgres

import (
	"fmt"
	"slices"
	"strings"

	"github.com/optimiware/kodema/internal/control/store"
)

// Migration is one sequentially numbered schema change. SQL is applied exactly
// once by the migration ledger; an applied migration is never rewritten.
type Migration struct {
	Name string
	SQL  string
}

// eventPublishSequence is the durable ordering cursor the retrying event
// publisher reads. events.publish_sequence defaults to its next value so a
// committed publication intent always has a total order. The name is suffixed
// because the schema already names the publish_sequence uniqueness constraint
// events_publish_sequence, and that constraint's backing index would collide
// with a sequence of the same name in the schema namespace.
const eventPublishSequence = "events_publish_sequence_seq"

// migrationSet is rendered once from the schema declaration. Rendering is pure
// and deterministic, so Migrations() is stable across calls.
var migrationSet = buildMigrations()

// Migrations returns the migration set in application order. Each call returns
// a copy so a consumer cannot mutate the set.
func Migrations() []Migration {
	migrations := make([]Migration, len(migrationSet))
	copy(migrations, migrationSet)
	return migrations
}

// buildMigrations renders the baseline schema (0001..0006) plus incremental
// migrations appended after the baseline. Baseline migrations 0001..0006 are
// frozen at the v0.6.0 schema shape so existing databases never observe a
// rewritten migration checksum; post-baseline schema additions live in
// sequentially numbered migrations 0007+.
func buildMigrations() []Migration {
	design := baselineSchemaDesign()
	tables := migrationTableOrder(design.Tables)
	return []Migration{
		{Name: "0001_roles.sql", SQL: renderRolesMigration(design)},
		{Name: "0002_tables.sql", SQL: renderTablesMigration(design, tables)},
		{Name: "0003_constraints.sql", SQL: renderConstraintsMigration(tables)},
		{Name: "0004_indexes.sql", SQL: renderIndexesMigration(tables)},
		{Name: "0005_row_level_security.sql", SQL: renderSecurityMigration(design)},
		{Name: "0006_privileges.sql", SQL: renderPrivilegesMigration(design)},
		{Name: "0007_model_usage_action_id.sql", SQL: renderModelUsageActionIDMigration()},
		{Name: "0008_task_review_lifecycle.sql", SQL: renderTaskReviewLifecycleMigration()},
		{Name: "0009_approval_decisions.sql", SQL: renderApprovalDecisionsMigration()},
		{Name: "0010_kv_store.sql", SQL: renderKVStoreMigration()},
		{Name: "0011_thread_archive_refs.sql", SQL: renderThreadArchiveRefsMigration()},
		{Name: "0012_rename_tasks_to_threads.sql", SQL: renderRenameTasksToThreadsMigration()},
		{Name: "0013_turns_and_thread_deliveries.sql", SQL: renderTurnsAndDeliveriesMigration()},
		{Name: "0014_model_usage_turns_budgets_and_handoffs.sql", SQL: renderModelUsageBudgetsAndHandoffsMigration()},
		{Name: "0015_thread_writer_and_settlement_backfill.sql", SQL: renderThreadWriterAndSettlementBackfillMigration()},
		{Name: "0016_question_selection.sql", SQL: "ALTER TABLE threads ADD COLUMN question_selection JSONB;\n"},
		{Name: "0017_event_prefix.sql", SQL: eventPrefixMigration},
		{Name: "0018_trigger_pending.sql", SQL: triggerPendingMigration},
		{Name: "0019_budget_attribution.sql", SQL: "ALTER TABLE model_usage ADD COLUMN budget_charge JSONB;\nALTER TABLE budget_reservations ADD COLUMN budget_basis JSONB;\n"},
		{Name: "0020_verified_request.sql", SQL: "ALTER TABLE verifications ADD COLUMN matched_request_id TEXT;\n"},
		{Name: "0021_thread_continuity.sql", SQL: renderThreadContinuityMigration()},
		{Name: "0022_managed_receive.sql", SQL: `ALTER TABLE executions ADD COLUMN work_child_id TEXT;
ALTER TABLE verifications ADD COLUMN actor_kind TEXT;
ALTER TABLE verifications ADD COLUMN work_parent_id TEXT;
ALTER TABLE verifications ADD COLUMN work_push JSONB;
ALTER TABLE verifications ADD COLUMN work_source_id TEXT;
ALTER TABLE verifications ADD COLUMN work_event_id TEXT;
ALTER TABLE verifications ADD CONSTRAINT verifications_work_pair CHECK (
 (work_source_id IS NULL) = (work_event_id IS NULL)
 AND (work_parent_id IS NULL) = (work_push IS NULL)
 AND (work_source_id IS NULL OR work_parent_id IS NOT NULL)
 AND (work_push IS NULL OR (actor_kind IS NOT NULL AND actor_kind IN ('execution','service')
 AND work_parent_id IS NOT DISTINCT FROM (work_push #>> '{work_attempt,execution_id}'))));
CREATE INDEX verifications_work_parent ON verifications (tenant_id, project_id, work_parent_id) WHERE work_parent_id IS NOT NULL;
`},
	}
}

// Keep the additive inventory explicit in both directions. No historical
// renderer may see the new columns, checks or the reverse producer FKs.
func continuityColumn(table, name string) bool {
	switch table {
	case "projects":
		switch name {
		case "coding_defaults_version", "default_coding_pipeline_id", "default_repository_resource_id",
			"default_target_ref", "default_agent_service_id":
			return true
		}
	case "threads":
		switch name {
		case "repository_binding_id", "repository_binding_sha256", "repository_binding_version",
			"repository", "target_ref", "base_commit", "work_ref_unborn",
			"work_revision", "work_commit", "work_origin", "work_actor_kind", "work_actor_id", "work_at",
			"work_execution_id", "work_action_name":
			return true
		}
	}
	return false
}

func continuityCheck(check store.Check) bool {
	return check.Name == "projects_coding_defaults" || check.Name == "threads_coding_binding" || check.Name == "threads_coding_revision"
}

func renderThreadContinuityMigration() string {
	var b strings.Builder
	for _, table := range store.SchemaDesign().Tables {
		for _, col := range table.Columns {
			if continuityColumn(table.Name, col.Name) {
				fmt.Fprintf(&b, "ALTER TABLE %s ADD COLUMN %s;\n", table.Name, renderColumnDefinition(table, col))
			}
		}
		for _, check := range table.Checks {
			if continuityCheck(check) {
				fmt.Fprintf(&b, "ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s);\n", table.Name, check.Name, check.Expression)
			}
		}
	}
	b.WriteString(`ALTER TABLE executions ADD CONSTRAINT executions_scope_thread_id UNIQUE (tenant_id, project_id, thread_id, id);
ALTER TABLE threads ADD CONSTRAINT threads_work_execution FOREIGN KEY (tenant_id, project_id, id, work_execution_id) REFERENCES executions (tenant_id, project_id, thread_id, id);
ALTER TABLE threads ADD CONSTRAINT threads_work_action FOREIGN KEY (work_execution_id, work_action_name) REFERENCES actions (execution_id, name);
CREATE UNIQUE INDEX threads_managed_ref ON threads (tenant_id, project_id, repository_resource_id, work_ref) WHERE base_commit IS NOT NULL;
CREATE FUNCTION kodema_preserve_thread_binding() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
  IF OLD.base_commit IS NOT NULL AND
     (OLD.repository_resource_id, OLD.repository_binding_id, OLD.repository_binding_sha256,
      OLD.repository_binding_version, OLD.repository, OLD.target_ref, OLD.base_commit)
     IS DISTINCT FROM
     (NEW.repository_resource_id, NEW.repository_binding_id, NEW.repository_binding_sha256,
      NEW.repository_binding_version, NEW.repository, NEW.target_ref, NEW.base_commit) THEN
    RAISE EXCEPTION 'immutable coding binding' USING ERRCODE = '23514';
  END IF;
  IF OLD.base_commit IS NULL AND NEW.base_commit IS NOT NULL AND
     (OLD.topic_kind IS NOT NULL OR OLD.repository_resource_id IS NOT NULL OR OLD.work_ref IS NOT NULL OR OLD.summary_ref IS NOT NULL) THEN
    RAISE EXCEPTION 'legacy thread cannot be bound' USING ERRCODE = '23514';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER threads_preserve_binding BEFORE UPDATE OF repository_resource_id, repository_binding_id, repository_binding_sha256,
repository_binding_version, repository, target_ref, base_commit
ON threads FOR EACH ROW EXECUTE FUNCTION kodema_preserve_thread_binding();
`)
	return b.String()
}

const triggerPendingMigration = `ALTER TABLE events ADD COLUMN trigger_due BIGINT NOT NULL DEFAULT 0;
ALTER TABLE events ADD COLUMN trigger_blockers JSONB;
DO $$ BEGIN ALTER TABLE events NO FORCE ROW LEVEL SECURITY; ALTER TABLE event_consumptions NO FORCE ROW LEVEL SECURITY; UPDATE events e SET trigger_due=9223372036854775807, trigger_blockers='[]' FROM event_consumptions c WHERE e.id=c.id AND e.tenant_id=c.tenant_id AND e.project_id IS NOT DISTINCT FROM c.project_id AND e.publish_sequence=c.version AND c.consumer='trigger'; ALTER TABLE event_consumptions FORCE ROW LEVEL SECURITY; ALTER TABLE events FORCE ROW LEVEL SECURITY; END $$;
CREATE INDEX events_trigger_due ON events(trigger_due,publish_sequence,id) WHERE trigger_due < 9223372036854775807;
CREATE INDEX events_trigger_lane ON events(tenant_id,project_id,subject_id,publish_sequence) WHERE trigger_due < 9223372036854775807 AND report_type='git.ref.updated';
CREATE INDEX receipts_trigger_selection ON receipts(tenant_id,project_id,operation,caller_key);
CREATE INDEX receipts_unfinished_event ON receipts(tenant_id,project_id,split_part(caller_key,'/',2)) WHERE completed_at IS NULL AND operation='pipeline.start';
`

// A column default runs *before* a BEFORE INSERT trigger. Move allocation
// itself under the scope lock. Both controller and scoped inserts go through
// this boundary, including older writers during a rolling upgrade. Hash
// collisions only serialize unrelated scopes. Rollback leaves a harmless gap.
const eventPrefixMigration = `ALTER TABLE events ALTER COLUMN publish_sequence DROP DEFAULT;
ALTER SEQUENCE events_publish_sequence_seq CACHE 1;
CREATE FUNCTION kodema_assign_event_position() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(hashtext(NEW.tenant_id), hashtext(coalesce(NEW.project_id,''))); NEW.publish_sequence := nextval('events_publish_sequence_seq'); RETURN NEW; END $$;
CREATE TRIGGER kodema_event_prefix BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION kodema_assign_event_position();
`

// baselineSchemaDesign returns the frozen 0001..0006 baseline declaration
// prior to incremental migrations 0007+ so baseline checksums stay immutable.
func baselineSchemaDesign() store.Schema {
	design := store.SchemaDesign()
	tables := make([]store.Table, 0, len(design.Tables))
	for _, table := range design.Tables {
		switch table.Name {
		case store.ApprovalDecisionsTable, store.KVObjectsTable,
			store.TurnsTable, store.ThreadDeliveriesTable,
			store.BudgetReservationsTable, store.ThreadHandoffsTable:
			continue
		}
		tables = append(tables, table)
	}
	for index := range tables {
		table := &tables[index]
		table.Columns = slices.DeleteFunc(table.Columns, func(c store.Column) bool { return continuityColumn(table.Name, c.Name) })
		table.Checks = slices.DeleteFunc(table.Checks, continuityCheck)
		switch tables[index].Name {
		case "events":
			tables[index].Columns = tables[index].Columns[:len(tables[index].Columns)-2]
		case "services":
			cols := make([]store.Column, 0, len(tables[index].Columns))
			for _, col := range tables[index].Columns {
				if col.Name == "capabilities" {
					continue
				}
				cols = append(cols, col)
			}
			tables[index].Columns = cols
			checks := make([]store.Check, 0, len(tables[index].Checks))
			for _, chk := range tables[index].Checks {
				if chk.Name == "services_capabilities_array" {
					continue
				}
				checks = append(checks, chk)
			}
			tables[index].Checks = checks
		case store.ModelUsageTable:
			cols := make([]store.Column, 0, len(tables[index].Columns))
			for _, col := range tables[index].Columns {
				if col.Name == "action_id" || col.Name == "thread_id" || col.Name == "turn_id" || col.Name == "budget_charge" {
					continue
				}
				cols = append(cols, col)
			}
			fks := make([]store.ForeignKey, 0, len(tables[index].ForeignKeys))
			for _, fk := range tables[index].ForeignKeys {
				if fk.Name == "model_usage_action" {
					continue
				}
				fks = append(fks, fk)
			}
			checks := make([]store.Check, 0, len(tables[index].Checks))
			for _, chk := range tables[index].Checks {
				if chk.Name == "model_usage_attribution" {
					continue
				}
				checks = append(checks, chk)
			}
			idxs := make([]store.Index, 0, len(tables[index].Indexes))
			for _, idx := range tables[index].Indexes {
				if idx.Name == "model_usage_scope_thread_recorded" {
					continue
				}
				idxs = append(idxs, idx)
			}
			tables[index].Columns = cols
			tables[index].ForeignKeys = fks
			tables[index].Checks = checks
			tables[index].Indexes = idxs
		case "verifications":
			table.Indexes = nil
			cols := make([]store.Column, 0, len(tables[index].Columns))
			for _, col := range tables[index].Columns {
				if col.Name == "decision_id" || col.Name == "matched_request_id" || col.Name == "actor_kind" || strings.HasPrefix(col.Name, "work_") {
					continue
				}
				cols = append(cols, col)
			}
			tables[index].Columns = cols
		case "executions":
			table.Columns = slices.DeleteFunc(table.Columns, func(c store.Column) bool { return c.Name == "work_child_id" })
			table.Unique = slices.DeleteFunc(table.Unique, func(u store.UniqueConstraint) bool { return u.Name == "executions_scope_thread_id" })
			cols := make([]store.Column, len(tables[index].Columns))
			copy(cols, tables[index].Columns)
			for ci := range cols {
				if cols[ci].Name == "thread_id" {
					cols[ci].Name = "task_id"
				}
			}
			tables[index].Columns = cols
			fks := make([]store.ForeignKey, len(tables[index].ForeignKeys))
			copy(fks, tables[index].ForeignKeys)
			for fi := range fks {
				if fks[fi].Name == "executions_thread" {
					fks[fi].Name = "executions_task"
					fks[fi].References = "tasks"
					fks[fi].Columns = []string{"tenant_id", "project_id", "task_id"}
				}
			}
			tables[index].ForeignKeys = fks
			idxs := make([]store.Index, 0, len(tables[index].Indexes))
			for _, idx := range tables[index].Indexes {
				if idx.Name == "executions_scope_thread_created" {
					continue
				}
				idxs = append(idxs, idx)
			}
			tables[index].Indexes = idxs
		case "threads":
			tables[index].Name = "tasks"
			columns := make([]store.Column, 0, len(tables[index].Columns))
			for _, col := range tables[index].Columns {
				switch col.Name {
				case "parent_id", "thread_archive_refs",
					"last_activity_at", "next_admission_seq",
					"settled_at", "settled_reason", "purged_at",
					"topic_kind", "topic_key",
					"repository_resource_id", "work_ref",
					"plan_ref", "plan_revision", "summary_ref",
					"writer_execution_id", "question_selection":
					continue
				}
				columns = append(columns, col)
			}
			tables[index].Columns = columns
			fks := make([]store.ForeignKey, 0, len(tables[index].ForeignKeys))
			for _, fk := range tables[index].ForeignKeys {
				if fk.Name == "threads_parent" || fk.Name == "threads_work_execution" || fk.Name == "threads_work_action" {
					continue
				}
				switch fk.Name {
				case "threads_tenant":
					fk.Name = "tasks_tenant"
				case "threads_project":
					fk.Name = "tasks_project"
				}
				fks = append(fks, fk)
			}
			tables[index].ForeignKeys = fks
			uniques := make([]store.UniqueConstraint, len(tables[index].Unique))
			copy(uniques, tables[index].Unique)
			for ui := range uniques {
				if uniques[ui].Name == "threads_scope_id" {
					uniques[ui].Name = "tasks_scope_id"
				}
			}
			tables[index].Unique = uniques
			checks := make([]store.Check, 0, len(tables[index].Checks))
			for _, chk := range tables[index].Checks {
				if chk.Name == "threads_no_self_parent" || chk.Name == "threads_topic_pair" {
					continue
				}
				switch chk.Name {
				case "threads_state":
					chk.Name = "tasks_state"
					chk.Expression = "state IN ('open', 'waiting', 'done', 'cancelled')"
				case "threads_question_pair":
					chk.Name = "tasks_question_pair"
				}
				checks = append(checks, chk)
			}
			tables[index].Checks = checks
			indexes := make([]store.Index, 0, len(tables[index].Indexes))
			for _, idx := range tables[index].Indexes {
				if idx.Name == "threads_scope_parent" || idx.Name == "threads_open_topic" || idx.Name == "threads_managed_ref" {
					continue
				}
				if idx.Name == "threads_scope_state" {
					idx.Name = "tasks_scope_state"
				}
				indexes = append(indexes, idx)
			}
			tables[index].Indexes = indexes
		case "thread_messages":
			tables[index].Name = "task_messages"
			cols := make([]store.Column, len(tables[index].Columns))
			copy(cols, tables[index].Columns)
			for ci := range cols {
				if cols[ci].Name == "thread_id" {
					cols[ci].Name = "task_id"
				}
			}
			tables[index].Columns = cols
			fks := make([]store.ForeignKey, len(tables[index].ForeignKeys))
			copy(fks, tables[index].ForeignKeys)
			for fi := range fks {
				switch fks[fi].Name {
				case "thread_messages_tenant":
					fks[fi].Name = "task_messages_tenant"
				case "thread_messages_project":
					fks[fi].Name = "task_messages_project"
				case "thread_messages_thread":
					fks[fi].Name = "task_messages_task"
					fks[fi].References = "tasks"
					fks[fi].Columns = []string{"tenant_id", "project_id", "task_id"}
				}
			}
			tables[index].ForeignKeys = fks
		case "actions":
			checks := make([]store.Check, len(tables[index].Checks))
			copy(checks, tables[index].Checks)
			for ci := range checks {
				if checks[ci].Name == "actions_request_decision" {
					checks[ci].Expression = "request_decision IS NULL OR request_decision IN ('pass', 'fail')"
				}
			}
			tables[index].Checks = checks
		}
	}
	design.Tables = tables
	return design
}

// renderModelUsageActionIDMigration renders incremental migration 0007 adding
// nullable action_id attribution and its composite ownership foreign key to
// model_usage for per-action LLM budget accounting.
func renderModelUsageActionIDMigration() string {
	var builder strings.Builder
	builder.WriteString("-- Migration 0007: nullable action_id attribution column on model_usage.\n")
	builder.WriteString("ALTER TABLE model_usage ADD COLUMN action_id TEXT;\n")
	builder.WriteString("ALTER TABLE model_usage ADD CONSTRAINT model_usage_action FOREIGN KEY (tenant_id, project_id, action_id) REFERENCES actions (tenant_id, project_id, id);\n")
	return builder.String()
}

// renderTaskReviewLifecycleMigration renders incremental migration 0008 adding
// optional task parent hierarchy (scoped composite FK + non-self check + index)
// and extending request decisions to support the 3-way pass|revise|fail vocabulary.
func renderTaskReviewLifecycleMigration() string {
	return "-- Migration 0008: task parent hierarchy and 3-way request decisions.\n" +
		"ALTER TABLE tasks ADD COLUMN parent_id TEXT;\n" +
		"ALTER TABLE tasks ADD CONSTRAINT tasks_parent FOREIGN KEY (tenant_id, project_id, parent_id) REFERENCES tasks (tenant_id, project_id, id);\n" +
		"ALTER TABLE tasks ADD CONSTRAINT tasks_no_self_parent CHECK (parent_id IS NULL OR parent_id <> id);\n" +
		"CREATE INDEX tasks_scope_parent ON tasks (tenant_id, project_id, parent_id);\n" +
		"ALTER TABLE actions DROP CONSTRAINT actions_request_decision;\n" +
		"ALTER TABLE actions ADD CONSTRAINT actions_request_decision CHECK (request_decision IS NULL OR request_decision IN ('pass', 'revise', 'fail'));\n"
}

// mustSchemaTable looks up a declared table by name from design or panics.
func mustSchemaTable(design store.Schema, name string) store.Table {
	for _, candidate := range design.Tables {
		if candidate.Name == name {
			return candidate
		}
	}
	panic("postgres: SchemaDesign is missing " + name)
}

// renderIncrementalTableDDL renders the complete CREATE TABLE, constraints,
// indexes, forced RLS, ownership and runtime-role GRANT statements for one
// post-baseline table migration.
func renderIncrementalTableDDL(design store.Schema, table store.Table, runtimePrivileges string) string {
	var builder strings.Builder
	builder.WriteString(renderCreateTable(table))
	for _, unique := range table.Unique {
		nulls := ""
		if unique.NullsNotDistinct {
			nulls = " NULLS NOT DISTINCT"
		}
		builder.WriteString(fmt.Sprintf(
			"ALTER TABLE %s ADD CONSTRAINT %s UNIQUE%s (%s);\n",
			table.Name, unique.Name, nulls, strings.Join(unique.Columns, ", "),
		))
	}
	for _, key := range table.ForeignKeys {
		builder.WriteString(fmt.Sprintf(
			"ALTER TABLE %s ADD CONSTRAINT %s FOREIGN KEY (%s) REFERENCES %s (%s);\n",
			table.Name, key.Name,
			strings.Join(key.Columns, ", "), key.References,
			strings.Join(key.ReferencedColumns, ", "),
		))
	}
	for _, check := range table.Checks {
		builder.WriteString(fmt.Sprintf(
			"ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s);\n",
			table.Name, check.Name, check.Expression,
		))
	}
	for _, idx := range table.Indexes {
		unique := ""
		if idx.Unique {
			unique = "UNIQUE "
		}
		builder.WriteString(fmt.Sprintf(
			"CREATE %sINDEX %s ON %s (%s)",
			unique, idx.Name, table.Name, strings.Join(idx.Columns, ", "),
		))
		if idx.Predicate != "" {
			builder.WriteString(" WHERE " + idx.Predicate)
		}
		builder.WriteString(";\n")
	}
	builder.WriteString(fmt.Sprintf("ALTER TABLE %s ENABLE ROW LEVEL SECURITY;\n", table.Name))
	builder.WriteString(fmt.Sprintf("ALTER TABLE %s FORCE ROW LEVEL SECURITY;\n", table.Name))
	builder.WriteString(renderPolicy(table) + "\n")
	builder.WriteString(fmt.Sprintf("ALTER TABLE %s OWNER TO %s;\n", table.Name, design.OwnerRole))
	builder.WriteString(fmt.Sprintf("GRANT %s ON %s TO %s;\n", runtimePrivileges, table.Name, design.RuntimeRole))
	return builder.String()
}

// renderApprovalDecisionsMigration renders incremental migration 0009 adding
// the immutable cross-execution approval_decisions table (with composite
// ownership FKs, uniqueness, checks, indexes, forced RLS, owner and runtime
// privileges) and nullable verifications.decision_id provenance column.
func renderApprovalDecisionsMigration() string {
	design := store.SchemaDesign()
	table := mustSchemaTable(design, store.ApprovalDecisionsTable)
	// Preserve pre-0012 task_id/tasks naming so migration 0009 remains frozen.
	cols := make([]store.Column, len(table.Columns))
	copy(cols, table.Columns)
	for ci := range cols {
		if cols[ci].Name == "thread_id" {
			cols[ci].Name = "task_id"
		}
	}
	table.Columns = cols
	fks := make([]store.ForeignKey, len(table.ForeignKeys))
	copy(fks, table.ForeignKeys)
	for fi := range fks {
		if fks[fi].Name == "approval_decisions_thread" {
			fks[fi].Name = "approval_decisions_task"
			fks[fi].References = "tasks"
			fks[fi].Columns = []string{"tenant_id", "project_id", "task_id"}
		}
	}
	table.ForeignKeys = fks
	idxs := make([]store.Index, len(table.Indexes))
	copy(idxs, table.Indexes)
	for ii := range idxs {
		if idxs[ii].Name == "approval_decisions_scope_thread" {
			idxs[ii].Name = "approval_decisions_scope_task"
			idxs[ii].Columns = []string{"tenant_id", "project_id", "task_id"}
		}
	}
	table.Indexes = idxs
	return "-- Migration 0009: immutable cross-execution approval decisions and verification decision provenance.\n" +
		renderIncrementalTableDDL(design, table, "SELECT, INSERT, UPDATE, DELETE") +
		"ALTER TABLE verifications ADD COLUMN decision_id TEXT;\n"
}

// renderKVStoreMigration renders incremental migration 0010 adding the
// project-scoped, content-addressed immutable kv_objects table with composite
// ownership foreign keys, forced row-level security, and write-once runtime
// role privileges (SELECT and INSERT only).
func renderKVStoreMigration() string {
	design := store.SchemaDesign()
	table := mustSchemaTable(design, store.KVObjectsTable)
	return "-- Migration 0010: project-scoped, content-addressed immutable KV store.\n" +
		renderIncrementalTableDDL(design, table, "SELECT, INSERT")
}

// renderThreadArchiveRefsMigration renders incremental migration 0011 adding
// the nullable thread_archive_refs JSONB column on tasks so settled thread
// archive KV pointers live directly on the task row instead of synthetic
// task_messages rows.
func renderThreadArchiveRefsMigration() string {
	return "-- Migration 0011: durable thread archive references column on tasks.\n" +
		"ALTER TABLE tasks ADD COLUMN thread_archive_refs JSONB;\n"
}

// renderRenameTasksToThreadsMigration renders incremental migration 0012
// mechanically renaming tasks -> threads, task_messages -> thread_messages,
// and every task_id column, foreign key, check, unique constraint, index, and
// RLS policy to the unified Thread vocabulary.
func renderRenameTasksToThreadsMigration() string {
	return `-- Migration 0012: rename tasks/task_messages and task_id references to threads/thread_messages/thread_id.
ALTER TABLE tasks RENAME TO threads;
ALTER TABLE task_messages RENAME TO thread_messages;
ALTER TABLE thread_messages RENAME COLUMN task_id TO thread_id;
ALTER TABLE executions RENAME COLUMN task_id TO thread_id;
ALTER TABLE approval_decisions RENAME COLUMN task_id TO thread_id;
ALTER TABLE threads RENAME CONSTRAINT tasks_tenant TO threads_tenant;
ALTER TABLE threads RENAME CONSTRAINT tasks_project TO threads_project;
ALTER TABLE threads RENAME CONSTRAINT tasks_parent TO threads_parent;
ALTER TABLE threads RENAME CONSTRAINT tasks_scope_id TO threads_scope_id;
ALTER TABLE threads RENAME CONSTRAINT tasks_state TO threads_state;
ALTER TABLE threads RENAME CONSTRAINT tasks_question_pair TO threads_question_pair;
ALTER TABLE threads RENAME CONSTRAINT tasks_no_self_parent TO threads_no_self_parent;
ALTER INDEX tasks_scope_state RENAME TO threads_scope_state;
ALTER INDEX tasks_scope_parent RENAME TO threads_scope_parent;
ALTER TABLE thread_messages RENAME CONSTRAINT task_messages_tenant TO thread_messages_tenant;
ALTER TABLE thread_messages RENAME CONSTRAINT task_messages_project TO thread_messages_project;
ALTER TABLE thread_messages RENAME CONSTRAINT task_messages_task TO thread_messages_thread;
ALTER TABLE executions RENAME CONSTRAINT executions_task TO executions_thread;
ALTER TABLE approval_decisions RENAME CONSTRAINT approval_decisions_task TO approval_decisions_thread;
ALTER INDEX approval_decisions_scope_task RENAME TO approval_decisions_scope_thread;
ALTER POLICY tasks_scope ON threads RENAME TO threads_scope;
ALTER POLICY task_messages_scope ON thread_messages RENAME TO thread_messages_scope;
`
}

// renderTurnsAndDeliveriesMigration renders incremental migration 0013 adding
// explicit service capabilities, thread-rooted lifecycle/topic/writer columns,
// execution thread index, disposable agent turns, and crash-safe room delivery
// intent rows.
func renderTurnsAndDeliveriesMigration() string {
	design := store.SchemaDesign()
	turnsTable := mustSchemaTable(design, store.TurnsTable)
	deliveriesTable := mustSchemaTable(design, store.ThreadDeliveriesTable)
	var b strings.Builder
	b.WriteString("-- Migration 0013: service capabilities, thread lifecycle/topic fields, disposable turns, and room delivery intents.\n")
	b.WriteString("ALTER TABLE services ADD COLUMN capabilities JSONB NOT NULL DEFAULT '[]';\n")
	b.WriteString("ALTER TABLE services ADD CONSTRAINT services_capabilities_array CHECK (jsonb_typeof(capabilities) = 'array');\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN last_activity_at TIMESTAMPTZ;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN next_admission_seq BIGINT NOT NULL DEFAULT 0;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN settled_at TIMESTAMPTZ;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN settled_reason TEXT;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN purged_at TIMESTAMPTZ;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN topic_kind TEXT;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN topic_key TEXT;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN repository_resource_id TEXT;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN work_ref TEXT;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN plan_ref TEXT;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN plan_revision BIGINT NOT NULL DEFAULT 0;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN summary_ref TEXT;\n")
	b.WriteString("ALTER TABLE threads ADD COLUMN writer_execution_id TEXT;\n")
	b.WriteString("ALTER TABLE threads DROP CONSTRAINT threads_state;\n")
	b.WriteString("ALTER TABLE threads ADD CONSTRAINT threads_state CHECK (state IN ('open', 'waiting', 'done', 'cancelled', 'settled'));\n")
	b.WriteString("ALTER TABLE threads ADD CONSTRAINT threads_topic_pair CHECK ((topic_kind IS NULL) = (topic_key IS NULL));\n")
	b.WriteString("CREATE UNIQUE INDEX threads_open_topic ON threads (tenant_id, project_id, topic_kind, topic_key) WHERE settled_at IS NULL AND topic_kind IS NOT NULL;\n")
	b.WriteString("CREATE INDEX executions_scope_thread_created ON executions (tenant_id, project_id, thread_id, created_at);\n")
	b.WriteString(renderIncrementalTableDDL(design, turnsTable, "SELECT, INSERT, UPDATE, DELETE"))
	b.WriteString(renderIncrementalTableDDL(design, deliveriesTable, "SELECT, INSERT, UPDATE, DELETE"))
	return b.String()
}

// renderModelUsageBudgetsAndHandoffsMigration renders incremental migration
// 0014 adding thread_id and turn_id attribution to model_usage (without a
// cascading FK to turns so usage survives turn purge), backfilling attributable
// execution rows, and adding persistent budget_reservations and thread_handoffs.
func renderModelUsageBudgetsAndHandoffsMigration() string {
	design := store.SchemaDesign()
	reservationsTable := mustSchemaTable(design, store.BudgetReservationsTable)
	columns := []store.Column{}
	for _, c := range reservationsTable.Columns {
		if c.Name != "budget_basis" {
			columns = append(columns, c)
		}
	}
	reservationsTable.Columns = columns
	handoffsTable := mustSchemaTable(design, store.ThreadHandoffsTable)
	var b strings.Builder
	b.WriteString("-- Migration 0014: model_usage thread/turn attribution, persistent budget reservations, and scoped thread handoffs.\n")
	b.WriteString("ALTER TABLE model_usage ADD COLUMN thread_id TEXT;\n")
	b.WriteString("ALTER TABLE model_usage ADD COLUMN turn_id TEXT;\n")
	b.WriteString("ALTER TABLE model_usage ADD CONSTRAINT model_usage_attribution CHECK (NOT (execution_id IS NOT NULL AND turn_id IS NOT NULL));\n")
	b.WriteString("CREATE INDEX model_usage_scope_thread_recorded ON model_usage (tenant_id, project_id, thread_id, recorded_at);\n")
	b.WriteString("DO $$ BEGIN ALTER TABLE model_usage NO FORCE ROW LEVEL SECURITY; ALTER TABLE executions NO FORCE ROW LEVEL SECURITY; UPDATE model_usage m SET thread_id = e.thread_id FROM executions e WHERE m.tenant_id = e.tenant_id AND m.project_id = e.project_id AND m.execution_id = e.id AND m.thread_id IS NULL AND e.thread_id IS NOT NULL; ALTER TABLE model_usage FORCE ROW LEVEL SECURITY; ALTER TABLE executions FORCE ROW LEVEL SECURITY; END $$;\n")
	b.WriteString(renderIncrementalTableDDL(design, reservationsTable, "SELECT, INSERT, UPDATE, DELETE"))
	b.WriteString(renderIncrementalTableDDL(design, handoffsTable, "SELECT, INSERT, UPDATE, DELETE"))
	return b.String()
}

// renderThreadWriterAndSettlementBackfillMigration renders incremental migration
// 0015 safely backfilling active writer_execution_id ownership, settled_at /
// settled_reason on pre-upgrade terminal threads, and last_activity_at on
// pre-upgrade threads without rewriting historical migrations 0001..0014.
func renderThreadWriterAndSettlementBackfillMigration() string {
	var b strings.Builder
	b.WriteString("-- Migration 0015: backfill active thread writer ownership, terminal settlement timestamps, and last_activity_at.\n")
	b.WriteString("DO $$ BEGIN ALTER TABLE threads NO FORCE ROW LEVEL SECURITY; ALTER TABLE executions NO FORCE ROW LEVEL SECURITY; UPDATE threads t SET writer_execution_id = active.id FROM (SELECT DISTINCT ON (tenant_id, project_id, thread_id) tenant_id, project_id, thread_id, id FROM executions WHERE thread_id IS NOT NULL AND state IN ('queued', 'running') AND COALESCE(snapshot->'snapshot'->>'writes_work_ref', 'true') <> 'false' ORDER BY tenant_id, project_id, thread_id, created_at DESC, id DESC) active WHERE t.tenant_id = active.tenant_id AND t.project_id = active.project_id AND t.id = active.thread_id AND t.writer_execution_id IS NULL; UPDATE threads SET settled_at = COALESCE(last_activity_at, created_at), settled_reason = COALESCE(NULLIF(settled_reason, ''), state) WHERE state IN ('done', 'cancelled', 'settled') AND settled_at IS NULL; UPDATE threads SET last_activity_at = created_at WHERE last_activity_at IS NULL; ALTER TABLE executions FORCE ROW LEVEL SECURITY; ALTER TABLE threads FORCE ROW LEVEL SECURITY; END $$;\n")
	return b.String()
}

// migrationTableOrder returns the schema tables so every referenced table is
// created before the table that references it. The order is deterministic: the
// first not-yet-placed table in schema declaration order whose foreign-key
// targets are already placed wins.
func migrationTableOrder(tables []store.Table) []store.Table {
	placed := make(map[string]bool, len(tables))
	order := make([]store.Table, 0, len(tables))
	for len(order) < len(tables) {
		progressed := false
		for _, table := range tables {
			if placed[table.Name] {
				continue
			}
			ready := true
			for _, key := range table.ForeignKeys {
				if !placed[key.References] {
					ready = false
					break
				}
			}
			if !ready {
				continue
			}
			order = append(order, table)
			placed[table.Name] = true
			progressed = true
			break
		}
		if !progressed {
			// A dependency cycle cannot resolve. Keep the remaining tables in
			// declaration order so the generated set stays deterministic and the
			// static dependency check reports the cycle instead of hanging.
			for _, table := range tables {
				if !placed[table.Name] {
					order = append(order, table)
					placed[table.Name] = true
				}
			}
		}
	}
	return order
}

// renderRolesMigration renders the migration owner, the runtime role and the
// system roles. The owner role owns every schema object and is never a runtime
// credential. Every other role is a non-owner, non-superuser login; none can
// bypass row-level security.
func renderRolesMigration(design store.Schema) string {
	var builder strings.Builder
	builder.WriteString("-- Migration 0001: migration-owner, runtime and system roles.\n")
	builder.WriteString("-- The owner role owns every schema object and is never a runtime\n")
	builder.WriteString("-- credential; migrations are applied by a database administrator that\n")
	builder.WriteString("-- assumes it. Every other role is a non-owner, non-superuser login that\n")
	builder.WriteString("-- cannot bypass row-level security.\n")
	builder.WriteString(fmt.Sprintf("CREATE ROLE %s NOLOGIN NOBYPASSRLS NOSUPERUSER NOCREATEDB NOCREATEROLE;\n", design.OwnerRole))
	builder.WriteString(fmt.Sprintf("CREATE ROLE %s LOGIN NOINHERIT NOBYPASSRLS NOSUPERUSER NOCREATEDB NOCREATEROLE;\n", design.RuntimeRole))
	builder.WriteString(fmt.Sprintf("GRANT USAGE ON SCHEMA public TO %s;\n", design.RuntimeRole))
	for _, attributes := range design.RoleAttributes {
		if err := attributes.Validate(); err != nil {
			panic("postgres: invalid system role attributes: " + err.Error())
		}
		flags := "LOGIN"
		if attributes.NoInherit {
			flags += " NOINHERIT"
		} else {
			flags += " INHERIT"
		}
		if attributes.NoBypassRLS {
			flags += " NOBYPASSRLS"
		} else {
			flags += " BYPASSRLS"
		}
		flags += " NOSUPERUSER NOCREATEDB NOCREATEROLE"
		builder.WriteString(fmt.Sprintf("CREATE ROLE %s %s;\n", attributes.Name, flags))
		builder.WriteString(fmt.Sprintf("GRANT USAGE ON SCHEMA public TO %s;\n", attributes.Name))
		for _, membership := range attributes.Memberships {
			builder.WriteString(fmt.Sprintf("GRANT %s TO %s;\n", membership, attributes.Name))
		}
	}
	return builder.String()
}

// renderTablesMigration renders the event publication sequence and every table
// in dependency order.
func renderTablesMigration(design store.Schema, tables []store.Table) string {
	var builder strings.Builder
	builder.WriteString("-- Migration 0002: the event publication sequence and the relational record\n")
	builder.WriteString("-- families in dependency order.\n")
	builder.WriteString(fmt.Sprintf("CREATE SEQUENCE %s;\n", eventPublishSequence))
	builder.WriteString(fmt.Sprintf("ALTER SEQUENCE %s OWNER TO %s;\n", eventPublishSequence, design.OwnerRole))
	for _, table := range tables {
		builder.WriteString(renderCreateTable(table))
	}
	return builder.String()
}

func renderCreateTable(table store.Table) string {
	lines := make([]string, 0, len(table.Columns)+1)
	for _, column := range table.Columns {
		lines = append(lines, "    "+renderColumnDefinition(table, column))
	}
	lines = append(lines, "    PRIMARY KEY ("+strings.Join(table.PrimaryKey, ", ")+")")
	return fmt.Sprintf("CREATE TABLE %s (\n%s\n);\n", table.Name, strings.Join(lines, ",\n"))
}

// renderColumnDefinition renders one column. Identifiers are emitted unquoted
// because every declared name is a lowercase ASCII identifier that PostgreSQL
// accepts as a column name; the publish-sequence default is the one durable
// column default the schema design requires.
func renderColumnDefinition(table store.Table, column store.Column) string {
	definition := column.Name + " " + strings.ToUpper(column.Type)
	if !column.Nullable {
		definition += " NOT NULL"
	}
	if table.Name == "events" && column.Name == "publish_sequence" {
		definition += fmt.Sprintf(" DEFAULT nextval('%s')", eventPublishSequence)
	} else if column.Default != "" {
		definition += " DEFAULT " + renderColumnDefault(column)
	}
	return definition
}

// renderConstraintsMigration renders the composite ownership foreign keys,
// uniqueness rules and row-shape checks as separate ALTER TABLE statements after
// every table exists, so declaration order can never leave a reference
// unresolved. It emits all UNIQUE/PRIMARY-KEY-referenced constraints first,
// then every foreign key, then every check: PostgreSQL refuses a foreign key
// whose referenced unique constraint does not exist yet (SQLSTATE 42830), and
// declaration order does not guarantee that.
func renderConstraintsMigration(tables []store.Table) string {
	var builder strings.Builder
	builder.WriteString("-- Migration 0003: uniqueness, ownership foreign keys and row-shape checks.\n")
	for _, table := range tables {
		for _, unique := range table.Unique {
			nulls := ""
			if unique.NullsNotDistinct {
				nulls = " NULLS NOT DISTINCT"
			}
			builder.WriteString(fmt.Sprintf(
				"ALTER TABLE %s ADD CONSTRAINT %s UNIQUE%s (%s);\n",
				table.Name, unique.Name, nulls, strings.Join(unique.Columns, ", "),
			))
		}
	}
	for _, table := range tables {
		for _, key := range table.ForeignKeys {
			builder.WriteString(fmt.Sprintf(
				"ALTER TABLE %s ADD CONSTRAINT %s FOREIGN KEY (%s) REFERENCES %s (%s);\n",
				table.Name, key.Name,
				strings.Join(key.Columns, ", "), key.References,
				strings.Join(key.ReferencedColumns, ", "),
			))
		}
	}
	for _, table := range tables {
		for _, check := range table.Checks {
			builder.WriteString(fmt.Sprintf(
				"ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s);\n",
				table.Name, check.Name, check.Expression,
			))
		}
	}
	return builder.String()
}

func renderIndexesMigration(tables []store.Table) string {
	var builder strings.Builder
	builder.WriteString("-- Migration 0004: queryable and uniqueness indexes.\n")
	for _, table := range tables {
		for _, index := range table.Indexes {
			unique := ""
			if index.Unique {
				unique = "UNIQUE "
			}
			builder.WriteString(fmt.Sprintf(
				"CREATE %sINDEX %s ON %s (%s)",
				unique, index.Name, table.Name, strings.Join(index.Columns, ", "),
			))
			if index.Predicate != "" {
				builder.WriteString(" WHERE " + index.Predicate)
			}
			builder.WriteString(";\n")
		}
	}
	return builder.String()
}

// renderSecurityMigration enables and forces row-level security on every scoped
// table, installs the scope policy that reads the transaction-local settings,
// hands every table to the migration owner and installs the declared
// system-role policies.
func renderSecurityMigration(design store.Schema) string {
	var builder strings.Builder
	builder.WriteString("-- Migration 0005: forced row-level security, scope policies, ownership and\n")
	builder.WriteString("-- the system-role policies.\n")
	for _, table := range design.Tables {
		if table.RowLevelSecurity {
			builder.WriteString(fmt.Sprintf("ALTER TABLE %s ENABLE ROW LEVEL SECURITY;\n", table.Name))
			if table.ForceRowLevelSecurity {
				builder.WriteString(fmt.Sprintf("ALTER TABLE %s FORCE ROW LEVEL SECURITY;\n", table.Name))
			}
			builder.WriteString(renderPolicy(table) + "\n")
		}
		builder.WriteString(fmt.Sprintf("ALTER TABLE %s OWNER TO %s;\n", table.Name, design.OwnerRole))
	}
	for _, policy := range design.Policies {
		if err := policy.Validate(); err != nil {
			panic("postgres: invalid system policy: " + err.Error())
		}
		builder.WriteString(renderPolicyStatement(policy) + "\n")
	}
	return builder.String()
}

// renderPolicy renders the one scope policy for a table. The policy reads the
// transaction-local tenant and project settings, so a runtime role without RLS
// bypass can only see rows in the caller's tenant. Within the tenant a
// project-scoped transaction additionally sees only its own project's rows plus
// the tenant-wide rows (NULL project), because tenant-wide memberships, service
// accounts and secrets are current facts a project-scoped transaction must still
// read. A tenant-scoped transaction sees every row of its tenant.
func renderPolicy(table store.Table) string {
	tenant := fmt.Sprintf("current_setting('%s', true)", scopeTenantSetting)
	project := fmt.Sprintf("current_setting('%s', true)", scopeProjectSetting)
	var expression string
	switch {
	case table.Name == "tenants":
		expression = "id = " + tenant
	case !tableHasColumn(table, "project_id"):
		expression = "tenant_id = " + tenant
	default:
		expression = fmt.Sprintf(
			"tenant_id = %s AND (project_id IS NULL OR COALESCE(%s, '') = '' OR project_id = %s)",
			tenant, project, project,
		)
	}
	return fmt.Sprintf("CREATE POLICY %s_scope ON %s FOR ALL USING (%s);", table.Name, table.Name, expression)
}

func tableHasColumn(table store.Table, name string) bool {
	for _, column := range table.Columns {
		if column.Name == name {
			return true
		}
	}
	return false
}

// renderPrivilegesMigration renders the table and sequence privileges. The
// runtime role is confined to its scope by row-level security, not by a table
// grant. Each system role receives only its declared grants. The controller
// also needs USAGE on the publication sequence, because events.publish_sequence
// defaults to its next value and the controller inserts event rows.
func renderPrivilegesMigration(design store.Schema) string {
	var builder strings.Builder
	builder.WriteString("-- Migration 0006: runtime and system-role privileges. Row-level security,\n")
	builder.WriteString("-- not a table grant, is what confines the runtime role to its scope.\n")
	builder.WriteString(fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO %s;\n", design.RuntimeRole))
	builder.WriteString(fmt.Sprintf("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO %s;\n", design.RuntimeRole))
	grants := make([]store.Grant, 0)
	grants = append(grants, store.ControllerGrants()...)
	grants = append(grants, store.PublisherGrants()...)
	grants = append(grants, store.AuthGrants()...)
	for _, grant := range grants {
		if err := grant.Validate(); err != nil {
			panic("postgres: invalid system grant: " + err.Error())
		}
		for _, operation := range grant.Operations {
			columns := grantColumns(grant, operation)
			statement := fmt.Sprintf("GRANT %s", strings.ToUpper(string(operation)))
			if len(columns) > 0 {
				statement += " (" + strings.Join(columns, ", ") + ")"
			}
			statement += fmt.Sprintf(" ON %s TO %s;\n", grant.Table, grant.Role)
			builder.WriteString(statement)
		}
	}
	builder.WriteString(fmt.Sprintf("GRANT USAGE ON SEQUENCE %s TO %s;\n", eventPublishSequence, store.ControllerRole))
	return builder.String()
}

// renderColumnDefault renders a declared column default as a SQL literal. Text
// and jsonb defaults are quoted so the declaration's "[]" becomes the valid SQL
// literal '[]'.
func renderColumnDefault(column store.Column) string {
	switch column.Type {
	case "text", "jsonb":
		return sqlLiteral(column.Default)
	default:
		return column.Default
	}
}

// grantColumns returns the column restriction of one operation. An empty list
// means the grant covers the whole table.
func grantColumns(grant store.Grant, operation store.Operation) []string {
	switch operation {
	case store.OperationSelect:
		return grant.SelectColumns
	case store.OperationInsert, store.OperationUpdate:
		return grant.WriteColumns
	default:
		return nil
	}
}

// renderPolicyStatement renders one declared system-role policy. The portable
// predicate vocabulary is translated to plain SQL here; no policy is invented
// or widened. INSERT policies are admitted by WITH CHECK only, matching how
// PostgreSQL evaluates them.
func renderPolicyStatement(policy store.Policy) string {
	name := fmt.Sprintf("%s_%s_%s", policy.Role, policy.Table, policy.Command)
	statement := fmt.Sprintf(
		"CREATE POLICY %s ON %s AS PERMISSIVE FOR %s TO %s",
		name, policy.Table, strings.ToUpper(string(policy.Command)), policy.Role,
	)
	if policy.Command != store.PolicyInsert {
		statement += " USING (" + renderPolicyPredicate(policy, policy.Using) + ")"
	}
	if policy.WithCheck != "" {
		statement += " WITH CHECK (" + renderPolicyPredicate(policy, policy.WithCheck) + ")"
	}
	return statement + ";"
}

// renderPolicyPredicate translates one portable predicate name to SQL.
func renderPolicyPredicate(policy store.Policy, predicate string) string {
	switch predicate {
	case store.PredicateAny:
		return "true"
	case store.PredicateScopeMatchesTxnScope:
		return fmt.Sprintf(
			"tenant_id = current_setting('%s', true) AND project_id = current_setting('%s', true)",
			scopeTenantSetting, scopeProjectSetting,
		)
	case store.PredicateColumnInSet:
		values := make([]string, len(policy.Values))
		for index, value := range policy.Values {
			values[index] = sqlLiteral(value)
		}
		return fmt.Sprintf("%s IN (%s)", policy.Column, strings.Join(values, ", "))
	case store.PredicateExactRow:
		return fmt.Sprintf("%s = current_setting('%s', true)", policy.Column, scopeCredentialSetting)
	default:
		panic("postgres: unknown frozen policy predicate " + predicate)
	}
}

// sqlLiteral quotes one declaration-data string as a SQL literal. Values are
// declaration data, never caller input.
func sqlLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
