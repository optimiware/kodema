package adaptercontract

import (
	"reflect"
	"testing"

	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/secret"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
)

type columnRef struct {
	table  string
	column string
}

// TestSchemaPersistsDomainFacts proves every cited S04/S07 fact and every field
// of the persisted domain task, question, receipt, event, audit and secret
// records has a declared column home. A field with no mapping fails the test
// rather than being silently dropped from the durable contract.
func TestSchemaPersistsDomainFacts(t *testing.T) {
	schema := store.SchemaDesign()

	recordMappings := map[string][]columnRef{
		"thread.Thread.ID":                                   {{"threads", "id"}},
		"thread.Thread.ParentID":                             {{"threads", "parent_id"}},
		"thread.Thread.Scope":                                {{"threads", "tenant_id"}, {"threads", "project_id"}},
		"thread.Thread.Title":                                {{"threads", "title"}},
		"thread.Thread.Description":                          {{"threads", "description"}},
		"thread.Thread.Metadata":                             {{"threads", "metadata"}},
		"thread.Thread.Messages":                             {{"thread_messages", "thread_id"}, {"thread_messages", "author_id"}, {"thread_messages", "at"}, {"thread_messages", "body"}, {"thread_messages", "refs"}},
		"thread.Thread.ContentVersion":                       {{"threads", "content_version"}},
		"thread.Thread.LifecycleVersion":                     {{"threads", "lifecycle_version"}},
		"thread.Thread.State":                                {{"threads", "state"}},
		"thread.Thread.SelectedPipeline":                     {{"threads", "pipeline_id"}},
		"thread.Thread.Inputs":                               {{"threads", "inputs"}},
		"thread.Thread.Initiator":                            {{"threads", "initiator_id"}},
		"thread.Thread.ExecutionHistory":                     {{"threads", "execution_history"}},
		"thread.Thread.CurrentExecution":                     {{"threads", "current_execution_id"}},
		"thread.Thread.WriterExecutionID":                    {{"threads", "writer_execution_id"}},
		"thread.Thread.SettledAt":                            {{"threads", "settled_at"}},
		"thread.Thread.SettledReason":                        {{"threads", "settled_reason"}},
		"thread.Thread.LastActivityAt":                       {{"threads", "last_activity_at"}},
		"thread.Thread.PurgedAt":                             {{"threads", "purged_at"}},
		"thread.Thread.TopicKind":                            {{"threads", "topic_kind"}},
		"thread.Thread.TopicKey":                             {{"threads", "topic_key"}},
		"thread.Thread.Pin":                                  {{"threads", "base_commit"}},
		"coding.Pin.RepositoryResourceID":                    {{"threads", "repository_resource_id"}},
		"coding.Pin.RepositoryBindingVersion":                {{"threads", "repository_binding_version"}},
		"coding.Pin.RepositoryBindingID":                     {{"threads", "repository_binding_id"}},
		"coding.Pin.RepositoryBindingSHA256":                 {{"threads", "repository_binding_sha256"}},
		"coding.Pin.Repository":                              {{"threads", "repository"}},
		"coding.Pin.TargetRef":                               {{"threads", "target_ref"}},
		"coding.Pin.BaseCommit":                              {{"threads", "base_commit"}},
		"coding.Pin.WorkRef":                                 {{"threads", "work_ref"}},
		"coding.Pin.WorkRefUnborn":                           {{"threads", "work_ref_unborn"}},
		"coding.Pin.WorkCommit":                              {{"threads", "work_commit"}},
		"coding.Pin.WorkRevision":                            {{"threads", "work_revision"}},
		"coding.Pin.WorkOrigin":                              {{"threads", "work_origin"}},
		"coding.Pin.WorkActor":                               {{"threads", "work_actor_kind"}, {"threads", "work_actor_id"}},
		"coding.Pin.WorkAt":                                  {{"threads", "work_at"}},
		"coding.Pin.WorkExecutionID":                         {{"threads", "work_execution_id"}},
		"coding.Pin.WorkActionName":                          {{"threads", "work_action_name"}},
		"coding.Pin.PlanRef":                                 {{"threads", "plan_ref"}},
		"coding.Pin.PlanRevision":                            {{"threads", "plan_revision"}},
		"coding.Pin.SummaryRef":                              {{"threads", "summary_ref"}},
		"tenancy.Project.ID":                                 {{"projects", "id"}},
		"tenancy.Project.TenantID":                           {{"projects", "tenant_id"}},
		"tenancy.Project.Name":                               {{"projects", "name"}},
		"tenancy.Project.Version":                            {{"projects", "version"}},
		"tenancy.Project.CodingDefaultsVersion":              {{"projects", "coding_defaults_version"}},
		"tenancy.Project.CodingDefaults":                     {{"projects", "default_coding_pipeline_id"}},
		"tenancy.CodingDefaults.DefaultCodingPipelineID":     {{"projects", "default_coding_pipeline_id"}},
		"tenancy.CodingDefaults.DefaultRepositoryResourceID": {{"projects", "default_repository_resource_id"}},
		"tenancy.CodingDefaults.DefaultTargetRef":            {{"projects", "default_target_ref"}},
		"tenancy.CodingDefaults.DefaultAgentServiceID":       {{"projects", "default_agent_service_id"}},
		"thread.Thread.Question":                             {{"threads", "question_id"}, {"threads", "question_body"}, {"threads", "question_assignment"}, {"threads", "question_references"}, {"threads", "question_version"}, {"threads", "question_asked_by"}, {"threads", "question_at"}, {"threads", "question_selection"}},

		"thread.Question.ID":              {{"threads", "question_id"}},
		"thread.Thread.ThreadArchiveRefs": {{"threads", "thread_archive_refs"}},
		"thread.Question.Body":            {{"threads", "question_body"}},
		"thread.Question.Assignment":      {{"threads", "question_assignment"}},
		"thread.Question.References":      {{"threads", "question_references"}},
		"thread.Question.Version":         {{"threads", "question_version"}},
		"thread.Question.AskedBy":         {{"threads", "question_asked_by"}},
		"thread.Question.At":              {{"threads", "question_at"}},
		"thread.Question.Selection":       {{"threads", "question_selection"}},

		"receipt.Record.ID":           {{"receipts", "id"}},
		"receipt.Record.Key":          {{"receipts", "tenant_id"}, {"receipts", "project_id"}, {"receipts", "principal_id"}, {"receipts", "operation"}, {"receipts", "caller_key"}},
		"receipt.Record.ContentHash":  {{"receipts", "content_sha256"}},
		"receipt.Record.Result":       {{"receipts", "result"}},
		"receipt.Record.ExecutionID":  {{"receipts", "execution_id"}},
		"receipt.Record.SnapshotHash": {{"receipts", "snapshot_sha256"}},
		"receipt.Record.At":           {{"receipts", "created_at"}},

		"event.Envelope.ID":             {{"events", "id"}},
		"event.Envelope.Type":           {{"events", "type"}},
		"event.Envelope.ReportType":     {{"events", "report_type"}},
		"event.Envelope.Source":         {{"events", "source_kind"}, {"events", "source_principal"}},
		"event.Envelope.At":             {{"events", "at"}},
		"event.Envelope.Scope":          {{"events", "tenant_id"}, {"events", "project_id"}},
		"event.Envelope.SubjectID":      {{"events", "subject_id"}},
		"event.Envelope.SubjectVersion": {{"events", "subject_version"}},
		"event.Envelope.CorrelationID":  {{"events", "correlation_id"}},
		"event.Envelope.CausationID":    {{"events", "causation_id"}},
		"event.Envelope.Data":           {{"events", "data"}},

		"event.Audit.ID":        {{"audit", "id"}},
		"event.Audit.Scope":     {{"audit", "tenant_id"}, {"audit", "project_id"}},
		"event.Audit.Actor":     {{"audit", "actor"}},
		"event.Audit.Operation": {{"audit", "operation"}},
		"event.Audit.At":        {{"audit", "at"}},
		"event.Audit.Detail":    {{"audit", "detail"}},

		"secret.Metadata.ID":        {{"secrets", "id"}},
		"secret.Metadata.Scope":     {{"secrets", "tenant_id"}, {"secrets", "project_id"}},
		"secret.Metadata.Name":      {{"secrets", "name"}},
		"secret.Metadata.Version":   {{"secrets", "version"}},
		"secret.Metadata.UpdatedAt": {{"secrets", "updated_at"}},
	}

	records := []struct {
		name  string
		value any
	}{
		{"thread.Thread", thread.Thread{}},
		{"coding.Pin", coding.Pin{}},
		{"tenancy.Project", tenancy.Project{}},
		{"tenancy.CodingDefaults", tenancy.CodingDefaults{}},
		{"thread.Question", thread.Question{}},
		{"receipt.Record", receipt.Record{}},
		{"event.Envelope", event.Envelope{}},
		{"event.Audit", event.Audit{}},
		{"secret.Metadata", secret.Metadata{}},
	}
	used := make(map[string]bool, len(recordMappings))
	for _, record := range records {
		recordType := reflect.TypeOf(record.value)
		for index := 0; index < recordType.NumField(); index++ {
			field := recordType.Field(index)
			if field.PkgPath != "" {
				continue
			}
			key := record.name + "." + field.Name
			refs, ok := recordMappings[key]
			if !ok {
				t.Errorf("persisted field %s has no declared column mapping", key)
				continue
			}
			used[key] = true
			checkColumnRefs(t, schema, key, refs)
		}
	}
	for key := range recordMappings {
		if !used[key] {
			t.Errorf("column mapping %s does not name an exported persisted field", key)
		}
	}

	facts := []struct {
		name string
		refs []columnRef
	}{
		{"tenant encrypted derivation key", []columnRef{{"tenants", "derivation_key"}}},
		{"secret ciphertext", []columnRef{{"secrets", "ciphertext"}}},
		{"secret wrapped key", []columnRef{{"secrets", "wrapped_key"}}},
		{"secret key reference", []columnRef{{"secrets", "key_ref"}}},
		{"secret content nonce", []columnRef{{"secrets", "nonce"}}},
		{"secret current version", []columnRef{{"secrets", "version"}}},
		{"secret created time", []columnRef{{"secrets", "created_at"}}},
		{"secret updated time", []columnRef{{"secrets", "updated_at"}}},
		{"task title", []columnRef{{"threads", "title"}}},
		{"task description", []columnRef{{"threads", "description"}}},
		{"task metadata", []columnRef{{"threads", "metadata"}}},
		{"task selected inputs", []columnRef{{"threads", "inputs"}}},
		{"task outstanding question id", []columnRef{{"threads", "question_id"}}},
		{"task outstanding question assignment", []columnRef{{"threads", "question_assignment"}}},
		{"task outstanding question asker", []columnRef{{"threads", "question_asked_by"}}},
		{"task outstanding question time", []columnRef{{"threads", "question_at"}}},
		{"task outstanding question version", []columnRef{{"threads", "question_version"}}},
		{"action request subject", []columnRef{{"actions", "request_subject"}}},
		{"action request assignment", []columnRef{{"actions", "request_assignment"}}},
		{"action request decision", []columnRef{{"actions", "request_decision"}}},
		{"action request actor", []columnRef{{"actions", "request_actor"}}},
		{"action request time", []columnRef{{"actions", "request_resolved_at"}}},
		{"binding resource id", []columnRef{{"resource_bindings", "resource_id"}}},
		{"receipt execution id", []columnRef{{"receipts", "execution_id"}}},
		{"receipt snapshot hash", []columnRef{{"receipts", "snapshot_sha256"}}},
		{"receipt byte-safe result", []columnRef{{"receipts", "result"}}},
		{"receipt completion marker", []columnRef{{"receipts", "completed_at"}}},
		{"event report type", []columnRef{{"events", "report_type"}}},
		{"event durable publication intent", []columnRef{{"events", "publish_state"}}},
		{"event durable publication cursor", []columnRef{{"events", "publish_sequence"}}},
		{"verification requested approval", []columnRef{{"verifications", "requested_approval"}}},
		{"verification decision id", []columnRef{{"verifications", "decision_id"}}},
		{"verification approved result", []columnRef{{"verifications", "approved"}}},
		{"approval decision assignment", []columnRef{{"approval_decisions", "assignment"}}},
		{"approval decision subject", []columnRef{{"approval_decisions", "subject"}}},
		{"approval decision expiry", []columnRef{{"approval_decisions", "expires_at"}}},
		{"approval decision revocation", []columnRef{{"approval_decisions", "revoked_at"}, {"approval_decisions", "revoked_reason"}}},
	}
	for _, fact := range facts {
		checkColumnRefs(t, schema, fact.name, fact.refs)
	}
}

func checkColumnRefs(t *testing.T, schema store.Schema, name string, refs []columnRef) {
	t.Helper()
	if len(refs) == 0 {
		t.Errorf("%s has no declared column", name)
		return
	}
	for _, ref := range refs {
		table, ok := findTable(schema, ref.table)
		if !ok {
			t.Errorf("%s maps to missing table %q", name, ref.table)
			continue
		}
		if !hasColumn(table, ref.column) {
			t.Errorf("%s maps to missing column %s.%s", name, ref.table, ref.column)
		}
	}
}
