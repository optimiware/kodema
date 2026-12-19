package store

// Use IS TRUE for the whole tuple: SQL CHECK otherwise accepts UNKNOWN,
// including a required operand that happens to be NULL. The unbound arm
// deliberately leaves pre-0021 topic, repository, plan and summary data alone.
const (
	codingID    = ` ~ '^[A-Za-z0-9_-]{1,128}$'`
	branch      = ` ~ '^refs/heads/[A-Za-z0-9_][A-Za-z0-9_./-]{0,127}$'`
	notReserved = ` !~ '(\.\.|//|/\.|\.lock(/|$)|[./]$|^refs/heads/(HEAD$|(work|internal)(/|$)))'`
	codingOID   = ` ~ '^([0-9a-f]{40}|[0-9a-f]{64})$'`

	projectDefaultsCheck = `(coding_defaults_version BETWEEN 1 AND 9007199254740991 AND (
 (default_coding_pipeline_id IS NULL AND default_repository_resource_id IS NULL AND default_target_ref IS NULL AND default_agent_service_id IS NULL)
 OR (default_coding_pipeline_id` + codingID + `
 AND (default_repository_resource_id IS NULL OR (default_repository_resource_id` + codingID + ` AND default_repository_resource_id NOT IN ('admin','git-admin')))
 AND (default_agent_service_id IS NULL OR default_agent_service_id` + codingID + `)
 AND (default_target_ref IS NULL OR (default_target_ref` + branch + ` AND default_target_ref` + notReserved + `))))) IS TRUE`

	codingBindingCheck = `((base_commit IS NULL AND repository_binding_id IS NULL AND repository_binding_sha256 IS NULL
 AND repository_binding_version IS NULL AND repository IS NULL
 AND target_ref IS NULL AND work_ref_unborn IS NULL AND work_revision = 0)
 OR (base_commit IS NOT NULL AND topic_kind IS NULL AND repository_resource_id` + codingID + `
 AND repository_resource_id NOT IN ('admin','git-admin') AND repository_binding_version BETWEEN 1 AND 9007199254740991
 AND repository_binding_id` + codingID + ` AND octet_length(repository_binding_sha256) = 32
 AND repository ~ '^[a-z0-9._-]{1,128}(/[a-z0-9._-]+)*$' AND length(repository) <= 128
 AND repository !~ '(^admin(/|$)|\.\.|(^|/)\.(/|$)|\.git(/|$))'
 AND target_ref` + branch + ` AND target_ref` + notReserved + `
 AND base_commit` + codingOID + ` AND base_commit !~ '^0+$'
 AND work_ref_unborn IS NOT NULL AND (
 (work_ref = 'refs/heads/work/' || id AND id ~ '^[A-Za-z0-9_-]{1,123}$' AND (work_revision = 0 OR NOT work_ref_unborn))
 OR work_ref ~ '^refs/heads/work/recovery\.[0-9a-f]{32}$')
 AND (plan_ref IS NULL OR plan_ref ~ '^kv:sha256:[0-9a-f]{64}$'))) IS TRUE`

	codingRevisionCheck = `(work_revision BETWEEN 0 AND 9007199254740991 AND plan_revision BETWEEN 0 AND 9007199254740991 AND (
 (work_revision = 0 AND work_commit IS NULL AND work_origin IS NULL AND work_actor_kind IS NULL
 AND work_actor_id IS NULL AND work_at IS NULL AND work_execution_id IS NULL AND work_action_name IS NULL
 AND (base_commit IS NULL OR (work_ref_unborn AND summary_ref IS NULL)))
 OR (work_revision > 0 AND work_commit` + codingOID + ` AND work_commit !~ '^0+$' AND length(work_commit) = length(base_commit)
 AND work_at IS NOT NULL AND isfinite(work_at) AND work_actor_id` + codingID + ` AND (
 (work_origin = 'adoption' AND work_actor_kind = 'human' AND work_execution_id IS NULL AND work_action_name IS NULL AND summary_ref IS NULL)
 OR (work_origin = 'producer' AND work_execution_id` + codingID + `
 AND work_action_name ~ '^[a-z][a-z0-9-]{0,63}$' AND work_action_name !~ '(-{2}|-$)'
 AND (work_actor_kind = 'service' OR (work_actor_kind = 'execution' AND work_actor_id = work_execution_id))
 AND (summary_ref IS NULL OR summary_ref ~ '^kv:sha256:[0-9a-f]{64}$')))))) IS TRUE`
)

// Keep the guarded columns in declaration order. SchemaDesign appends copies
// so callers cannot change the fields protected by ValidateWrite.
var codingColumns = map[string][]Column{
	"projects": {
		column("coding_defaults_version", "bigint", false, "1"),
		column("default_coding_pipeline_id", "text", true),
		column("default_repository_resource_id", "text", true),
		column("default_target_ref", "text", true),
		column("default_agent_service_id", "text", true),
	},
	"threads": {
		column("repository_binding_id", "text", true),
		column("repository_binding_sha256", "bytea", true),
		column("repository_binding_version", "bigint", true),
		column("repository", "text", true),
		column("target_ref", "text", true),
		column("base_commit", "text", true),
		column("work_ref_unborn", "boolean", true),
		column("work_revision", "bigint", false, "0"),
		column("work_commit", "text", true),
		column("work_origin", "text", true),
		column("work_actor_kind", "text", true),
		column("work_actor_id", "text", true),
		column("work_at", "timestamptz", true),
		column("work_execution_id", "text", true),
		column("work_action_name", "text", true),
	},
}
