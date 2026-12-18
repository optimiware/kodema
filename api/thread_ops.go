package api

import (
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

// Task and conversation-handoff wire vocabulary.
//
// A task has a content version and a lifecycle version; every result reports
// the versions the commit advanced. Conversation questions, answers and inbox
// items are typed observations, never durable authority.

// MaxThreadMetadataBytes bounds one opaque task metadata object. The Shell
// versions and snapshots the object without interpreting it; the same bound
// applies to every create, edit and read so an oversized registration is
// refused before any effect.
const MaxThreadMetadataBytes = 16 << 10

// Task reference bounds. A reference is a durable restoration pointer (a pushed
// commit, an artifact digest or an external restoration URL), not a Kodema
// identity: the domain clones arbitrary strings and applies no character
// grammar. The public DTO therefore bounds only the byte length and list size.
const (
	// MaxReferenceBytes bounds one opaque durable reference.
	MaxReferenceBytes = 4096
	// MaxReferences bounds one message or question reference list.
	MaxReferences = 256
)

// ThreadCreateRequest is the thread.create input. The description, parent_id and
// pipeline are optional: a task may be created open without them, and only
// thread.start requires a selected pipeline. The project is carried explicitly
// for MCP callers and is optional for REST callers whose route supplies it.
type ThreadCreateRequest struct {
	ProjectID   string            `json:"project_id,omitempty" schema:"id"`
	ParentID    string            `json:"parent_id,omitempty" schema:"id"`
	Title       string            `json:"title"`
	Description string            `json:"description,omitempty"`
	PipelineID  string            `json:"pipeline_id,omitempty" schema:"id"`
	Inputs      map[string]string `json:"inputs,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// Validate checks the title, optional parent_id, optional description,
// optional pipeline identity, inputs and bounded metadata.
func (request ThreadCreateRequest) Validate() error {
	if request.ProjectID != "" && !validID(request.ProjectID) {
		return invalid("project_id is invalid")
	}
	if request.ParentID != "" && !validID(request.ParentID) {
		return invalid("parent_id is invalid")
	}
	if request.Title == "" {
		return invalid("thread title is empty")
	}
	if request.PipelineID != "" && !validID(request.PipelineID) {
		return invalid("pipeline_id is invalid")
	}
	if err := validateInputs(request.Inputs); err != nil {
		return err
	}
	return validateThreadMetadata(request.Metadata)
}

// ThreadCreateResult is the thread.create result.
type ThreadCreateResult struct {
	ThreadID         string `json:"thread_id"`
	ContentVersion   uint64 `json:"content_version" schema:"version"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks the task identity and both committed versions.
func (result ThreadCreateResult) Validate() error {
	if !validID(result.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if result.ContentVersion == 0 || result.LifecycleVersion == 0 {
		return invalid("thread content and lifecycle versions must be positive")
	}
	return nil
}

// ThreadReadRequest is the thread.read input. The task is carried explicitly for
// MCP callers and is optional for REST callers whose route supplies it.
type ThreadReadRequest struct {
	ThreadID string `json:"thread_id,omitempty" schema:"id"`
}

// Validate checks an optional bounded task identity.
func (request ThreadReadRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	return nil
}

// ThreadMessage is one conversation message observation. References are durable
// restoration pointers, not proof of action success.
type ThreadMessage struct {
	Author     string    `json:"author" schema:"id"`
	At         time.Time `json:"at"`
	Body       string    `json:"body"`
	References []string  `json:"references,omitempty"`
}

// Validate checks the author, time, body and optional references.
func (message ThreadMessage) Validate() error {
	if !validID(message.Author) {
		return invalid("message author is invalid")
	}
	if message.At.IsZero() {
		return invalid("message time is zero")
	}
	if message.Body == "" {
		return invalid("message body is empty")
	}
	return validateReferences(message.References)
}

// ThreadQuestion is the single outstanding conversation question of a waiting
// task. Assignment uses the `role/<role>` or `service/<id>` grammar so a
// thread.reply can take both question_id and expected_question_version from a
// thread.read.
type ThreadQuestion struct {
	QuestionID string   `json:"question_id" schema:"id"`
	Body       string   `json:"body"`
	Assignment string   `json:"assignment"`
	References []string `json:"references,omitempty"`
	Version    uint64   `json:"version" schema:"version"`
}

// Validate checks the question identity, body, assignment, references and
// question version.
func (question ThreadQuestion) Validate() error {
	if !validID(question.QuestionID) {
		return invalid("question_id is invalid")
	}
	if question.Body == "" {
		return invalid("question body is empty")
	}
	if !validAssignment(question.Assignment) {
		return invalid("assignment %q must be role/<role> or service/<id>", question.Assignment)
	}
	if err := validateReferences(question.References); err != nil {
		return err
	}
	if question.Version == 0 {
		return invalid("question version must be positive")
	}
	return nil
}

// ThreadReadResult is the thread.read result. It carries the complete durable task
// content: messages, inputs, metadata, initiator, current execution, execution
// history and the outstanding question, so thread.reply needs no second read.
type ThreadReadResult struct {
	*CodingRevision
	Repository           string            `json:"repository,omitempty" schema:"repository"`
	WorkCommit           string            `json:"work_commit,omitempty" schema:"oid"`
	Checks               []CandidateCheck  `json:"checks,omitempty" schema:"history"`
	Revisions            []RevisionChange  `json:"revisions,omitempty" schema:"history"`
	ThreadID             string            `json:"thread_id"`
	ParentID             string            `json:"parent_id,omitempty" schema:"id"`
	Title                string            `json:"title"`
	Description          string            `json:"description,omitempty"`
	State                string            `json:"state"`
	ContentVersion       uint64            `json:"content_version" schema:"version"`
	LifecycleVersion     uint64            `json:"lifecycle_version" schema:"version"`
	SelectedPipeline     string            `json:"selected_pipeline,omitempty" schema:"id"`
	Inputs               map[string]string `json:"inputs,omitempty"`
	Metadata             map[string]string `json:"metadata,omitempty"`
	Initiator            string            `json:"initiator" schema:"id"`
	Messages             []ThreadMessage   `json:"messages,omitempty"`
	ExecutionHistory     []string          `json:"execution_history,omitempty" schema:"ids"`
	CurrentExecution     string            `json:"current_execution,omitempty" schema:"id"`
	WriterExecutionID    string            `json:"writer_execution_id,omitempty" schema:"id"`
	SettledAt            *time.Time        `json:"settled_at,omitempty"`
	SettledReason        string            `json:"settled_reason,omitempty"`
	LastActivityAt       *time.Time        `json:"last_activity_at,omitempty"`
	TopicKind            string            `json:"topic_kind,omitempty"`
	TopicKey             string            `json:"topic_key,omitempty"`
	RepositoryResourceID string            `json:"repository_resource_id,omitempty"`
	WorkRef              string            `json:"work_ref,omitempty"`
	PlanRef              string            `json:"plan_ref,omitempty"`
	PlanRevision         uint64            `json:"plan_revision,omitempty"`
	SummaryRef           string            `json:"summary_ref,omitempty"`
	Question             *ThreadQuestion   `json:"question,omitempty"`
}

// Validate checks the task identity, content, state, versions, conversation,
// metadata, initiator and execution pointers.
func (result ThreadReadResult) Validate() error {
	if !validID(result.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if result.ParentID != "" && !validID(result.ParentID) {
		return invalid("parent_id is invalid")
	}
	if result.Title == "" {
		return invalid("thread title is empty")
	}
	if !validThreadState(result.State) {
		return invalid("unknown thread state %q", result.State)
	}
	if result.ContentVersion == 0 || result.LifecycleVersion == 0 {
		return invalid("thread content and lifecycle versions must be positive")
	}
	if result.SelectedPipeline != "" && !validID(result.SelectedPipeline) {
		return invalid("selected_pipeline is invalid")
	}
	if err := validateInputs(result.Inputs); err != nil {
		return err
	}
	if err := validateThreadMetadata(result.Metadata); err != nil {
		return err
	}
	if !validID(result.Initiator) {
		return invalid("initiator is invalid")
	}
	for _, message := range result.Messages {
		if err := message.Validate(); err != nil {
			return err
		}
	}
	if err := validateOptionalIDs(result.ExecutionHistory); err != nil {
		return err
	}
	if result.CurrentExecution != "" && !validID(result.CurrentExecution) {
		return invalid("current_execution is invalid")
	}
	if err := result.validateContinuity(); err != nil {
		return err
	}
	if result.Question != nil {
		return result.Question.Validate()
	}
	return nil
}

// ThreadEditRequest is the thread.edit input. The task is carried explicitly for
// MCP callers and is optional for REST callers whose route supplies it.
type ThreadEditRequest struct {
	ThreadID    string            `json:"thread_id,omitempty" schema:"id"`
	Title       string            `json:"title"`
	Description string            `json:"description,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// Validate checks the optional task identity, replacement title, optional
// description and bounded metadata.
func (request ThreadEditRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if request.Title == "" {
		return invalid("thread title is empty")
	}
	return validateThreadMetadata(request.Metadata)
}

// ThreadEditResult is the thread.edit result.
type ThreadEditResult struct {
	ContentVersion   uint64 `json:"content_version" schema:"version"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks both committed versions.
func (result ThreadEditResult) Validate() error {
	if result.ContentVersion == 0 || result.LifecycleVersion == 0 {
		return invalid("thread content and lifecycle versions must be positive")
	}
	return nil
}

// ThreadCommentRequest is the thread.comment input. The task is carried explicitly
// for MCP callers and is optional for REST callers whose route supplies it.
type ThreadCommentRequest struct {
	ThreadID   string   `json:"thread_id,omitempty" schema:"id"`
	Body       string   `json:"body"`
	References []string `json:"references,omitempty"`
}

// Validate checks the optional task identity, body and optional bounded
// references.
func (request ThreadCommentRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if request.Body == "" {
		return invalid("thread comment body is empty")
	}
	return validateReferences(request.References)
}

// ThreadCommentResult is the thread.comment result.
type ThreadCommentResult struct {
	ContentVersion   uint64 `json:"content_version" schema:"version"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks both committed versions.
func (result ThreadCommentResult) Validate() error {
	if result.ContentVersion == 0 || result.LifecycleVersion == 0 {
		return invalid("thread content and lifecycle versions must be positive")
	}
	return nil
}

// ThreadSelectPipelineRequest is the thread.select_pipeline input. The task is
// carried explicitly for MCP callers and is optional for REST callers whose
// route supplies it.
type ThreadSelectPipelineRequest struct {
	ThreadID   string            `json:"thread_id,omitempty" schema:"id"`
	PipelineID string            `json:"pipeline_id" schema:"id"`
	Inputs     map[string]string `json:"inputs,omitempty"`
}

// Validate checks the optional task identity, pipeline identity and optional
// inputs.
func (request ThreadSelectPipelineRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if !validID(request.PipelineID) {
		return invalid("pipeline_id is invalid")
	}
	return validateInputs(request.Inputs)
}

// ThreadSelectPipelineResult is the thread.select_pipeline result.
type ThreadSelectPipelineResult struct {
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks the committed lifecycle version.
func (result ThreadSelectPipelineResult) Validate() error {
	if result.LifecycleVersion == 0 {
		return invalid("thread lifecycle version must be positive")
	}
	return nil
}

// ThreadStartRequest is the thread.start input. The task is carried explicitly for
// MCP callers and is optional for REST callers whose route supplies it.
// Optional pipeline_id and inputs atomically switch the task's selected
// pipeline and/or inputs before admitting the new execution in the same
// transaction. Optional completes_thread overrides whether execution success
// marks the task done (defaulting to the pipeline definition or true).
type ThreadStartRequest struct {
	ThreadRunOptions
	ThreadID        string            `json:"thread_id,omitempty" schema:"id"`
	PipelineID      string            `json:"pipeline_id,omitempty" schema:"id"`
	Inputs          map[string]string `json:"inputs,omitzero"`
	CompletesThread *bool             `json:"completes_thread,omitempty"`
}

// Validate checks the optional task identity, optional pipeline identity and
// optional inputs.
func (request ThreadStartRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if request.PipelineID != "" && !validID(request.PipelineID) {
		return invalid("pipeline_id is invalid")
	}
	return request.ThreadRunOptions.validate(request.PipelineID, request.Inputs, request.CompletesThread)
}

// ThreadStartResult is the thread.start result.
type ThreadStartResult struct {
	ExecutionID      string `json:"execution_id"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks the admitted execution identity and lifecycle version.
func (result ThreadStartResult) Validate() error {
	if !validID(result.ExecutionID) {
		return invalid("execution_id is invalid")
	}
	if result.LifecycleVersion == 0 {
		return invalid("thread lifecycle version must be positive")
	}
	return nil
}

// ThreadRestartRequest is the thread.restart input. It atomically cancels any
// active nonterminal execution on the task as superseded (recording the
// optional reason without fabricating a review rejection), optionally updates
// the selected pipeline and/or inputs, and queues a fresh replacement
// execution. Optional completes_thread overrides whether execution success marks
// the task done.
type ThreadRestartRequest struct {
	ThreadRunOptions
	ThreadID        string            `json:"thread_id,omitempty" schema:"id"`
	Reason          string            `json:"reason,omitempty"`
	PipelineID      string            `json:"pipeline_id,omitempty" schema:"id"`
	Inputs          map[string]string `json:"inputs,omitzero"`
	CompletesThread *bool             `json:"completes_thread,omitempty"`
}

// Validate checks the optional task identity, optional bounded UTF-8 reason,
// optional pipeline identity and optional inputs.
func (request ThreadRestartRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if !utf8.ValidString(request.Reason) {
		return invalid("restart reason is not valid UTF-8")
	}
	if len(request.Reason) > MaxSubjectValueBytes {
		return invalid("restart reason is %d bytes; at most %d are allowed", len(request.Reason), MaxSubjectValueBytes)
	}
	if request.PipelineID != "" && !validID(request.PipelineID) {
		return invalid("pipeline_id is invalid")
	}
	return request.ThreadRunOptions.validate(request.PipelineID, request.Inputs, request.CompletesThread)
}

// ThreadRestartResult is the thread.restart result. SupersededExecution is set
// when the restart cancelled a nonterminal predecessor execution.
type ThreadRestartResult struct {
	ExecutionID         string `json:"execution_id"`
	SupersededExecution string `json:"superseded_execution,omitempty" schema:"id"`
	LifecycleVersion    uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks the admitted execution identity, optional superseded
// execution identity and committed lifecycle version.
func (result ThreadRestartResult) Validate() error {
	if !validID(result.ExecutionID) {
		return invalid("execution_id is invalid")
	}
	if result.SupersededExecution != "" && !validID(result.SupersededExecution) {
		return invalid("superseded_execution is invalid")
	}
	if result.LifecycleVersion == 0 {
		return invalid("thread lifecycle version must be positive")
	}
	return nil
}

// ThreadCreateAndStartRequest is the thread.create_and_start input. The project is
// carried explicitly for MCP callers and is optional for REST callers whose
// route supplies it.
type ThreadCreateAndStartRequest struct {
	ThreadRunOptions
	ProjectID       string            `json:"project_id,omitempty" schema:"id"`
	ParentID        string            `json:"parent_id,omitempty" schema:"id"`
	Title           string            `json:"title"`
	Description     string            `json:"description,omitempty"`
	PipelineID      string            `json:"pipeline_id,omitempty" schema:"id"`
	Inputs          map[string]string `json:"inputs,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
	CompletesThread *bool             `json:"completes_thread,omitempty"`
}

// Validate checks the optional project identity, optional parent identity,
// title, optional description, pipeline identity, inputs and bounded metadata.
func (request ThreadCreateAndStartRequest) Validate() error {
	if request.HasRunOptions() {
		if !validThreadText(request.Title) || !validThreadText(request.Description) {
			return invalid("invalid thread title or description")
		}
		for key, value := range request.Metadata {
			if !validThreadText(key) || !validThreadText(value) {
				return invalid("invalid thread metadata")
			}
		}
	}
	if request.ProjectID != "" && !validID(request.ProjectID) {
		return invalid("project_id is invalid")
	}
	if request.ParentID != "" && !validID(request.ParentID) {
		return invalid("parent_id is invalid")
	}
	if request.Title == "" {
		return invalid("thread title is empty")
	}
	if request.Intent != "" && request.Intent != IntentBuild {
		return invalid("create_and_start accepts only build intent")
	}
	if request.Intent == IntentBuild {
		if request.Instruction == "" && strings.TrimSpace(request.Description) == "" {
			return invalid("build requires an instruction or description")
		}
		if len(request.Title) > MaxSubjectValueBytes || len(request.Description) > ThreadMaxBodyBytes {
			return invalid("invalid build title or description")
		}
	} else if request.ExpectedWorkCommit != nil || request.ExpectedWorkRevision != nil {
		return invalid("candidate guards require a coding thread")
	}
	if (request.Intent == "" || request.PipelineID != "") && !validID(request.PipelineID) {
		return invalid("pipeline_id is invalid")
	}
	if err := request.ThreadRunOptions.validate(request.PipelineID, request.Inputs, request.CompletesThread); err != nil {
		return err
	}
	return validateThreadMetadata(request.Metadata)
}

// ThreadCreateAndStartResult is the thread.create_and_start result.
type ThreadCreateAndStartResult struct {
	ThreadID         string `json:"thread_id"`
	ExecutionID      string `json:"execution_id"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks both identities and the committed lifecycle version.
func (result ThreadCreateAndStartResult) Validate() error {
	if !validID(result.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if !validID(result.ExecutionID) {
		return invalid("execution_id is invalid")
	}
	if result.LifecycleVersion == 0 {
		return invalid("thread lifecycle version must be positive")
	}
	return nil
}

// ThreadAskRequest is the thread.ask input. Assignment is the
// `role/<role>` human approval grammar or an exact service identity. The task
// is carried explicitly for MCP callers and is optional for REST callers whose
// route supplies it.
type ThreadAskRequest struct {
	ThreadID   string   `json:"thread_id,omitempty" schema:"id"`
	Question   string   `json:"question"`
	Assignment string   `json:"assignment"`
	References []string `json:"references,omitempty"`
}

// Validate checks the optional task identity, question, assignment grammar and
// optional references.
func (request ThreadAskRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if request.Question == "" {
		return invalid("thread question is empty")
	}
	if !validAssignment(request.Assignment) {
		return invalid("assignment %q must be role/<role> or service/<id>", request.Assignment)
	}
	return validateReferences(request.References)
}

// ThreadAskResult is the thread.ask result. QuestionID is optional: the capability's
// AskResult has no question id, so a handler may fill it when it can read the
// committed question and omits it on replay after the question is answered.
// Clients learn the outstanding question identity and version from thread.read.
type ThreadAskResult struct {
	QuestionID       string `json:"question_id,omitempty" schema:"id"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
	QuestionVersion  uint64 `json:"question_version" schema:"version"`
}

// Validate checks the optional question identity and both committed versions.
func (result ThreadAskResult) Validate() error {
	if result.QuestionID != "" && !validID(result.QuestionID) {
		return invalid("question_id is invalid")
	}
	if result.LifecycleVersion == 0 || result.QuestionVersion == 0 {
		return invalid("thread lifecycle and question versions must be positive")
	}
	return nil
}

// ThreadReplyRequest is the thread.reply input. The task is carried explicitly for
// MCP callers and is optional for REST callers whose route supplies it.
type ThreadReplyRequest struct {
	ThreadID                string `json:"thread_id,omitempty" schema:"id"`
	QuestionID              string `json:"question_id" schema:"id"`
	ExpectedQuestionVersion uint64 `json:"expected_question_version" schema:"version"`
	Answer                  string `json:"answer"`
}

// Validate checks the optional task identity, question identity, expected
// version and answer.
func (request ThreadReplyRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if !validID(request.QuestionID) {
		return invalid("question_id is invalid")
	}
	if request.ExpectedQuestionVersion == 0 {
		return invalid("expected_question_version must be positive")
	}
	if request.Answer == "" {
		return invalid("thread answer is empty")
	}
	return nil
}

// ThreadReplyResult is the thread.reply result. ExecutionID is populated when the
// task has a selected pipeline and reply atomically admits a replacement
// execution; pipeline-less tasks return an empty ExecutionID and transition
// directly back to open.
type ThreadReplyResult struct {
	ExecutionID      string `json:"execution_id,omitempty" schema:"id"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
	QuestionVersion  uint64 `json:"question_version" schema:"version"`
}

// Validate checks the optional admitted execution identity and both versions.
func (result ThreadReplyResult) Validate() error {
	if result.ExecutionID != "" && !validID(result.ExecutionID) {
		return invalid("execution_id is invalid")
	}
	if result.LifecycleVersion == 0 || result.QuestionVersion == 0 {
		return invalid("thread lifecycle and question versions must be positive")
	}
	return nil
}

// ThreadCancelRequest is the thread.cancel input. The task is carried explicitly
// for MCP callers and is optional for REST callers whose route supplies it.
type ThreadCancelRequest struct {
	ThreadID string `json:"thread_id,omitempty" schema:"id"`
}

// Validate checks an optional bounded task identity.
func (request ThreadCancelRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	return nil
}

// ThreadCancelResult is the thread.cancel result.
type ThreadCancelResult struct {
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks the committed lifecycle version.
func (result ThreadCancelResult) Validate() error {
	if result.LifecycleVersion == 0 {
		return invalid("thread lifecycle version must be positive")
	}
	return nil
}

// ThreadCompleteRequest is the thread.complete input. The task is carried
// explicitly for MCP callers and is optional for REST callers whose route
// supplies it. Reason records an optional bounded UTF-8 completion note.
type ThreadCompleteRequest struct {
	ThreadID string `json:"thread_id,omitempty" schema:"id"`
	Reason   string `json:"reason,omitempty"`
}

// Validate checks an optional bounded task identity and optional UTF-8 reason.
func (request ThreadCompleteRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if !utf8.ValidString(request.Reason) {
		return invalid("complete reason is not valid UTF-8")
	}
	if len(request.Reason) > MaxSubjectValueBytes {
		return invalid("complete reason is %d bytes; at most %d are allowed", len(request.Reason), MaxSubjectValueBytes)
	}
	return nil
}

// ThreadCompleteResult is the thread.complete result.
type ThreadCompleteResult struct {
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks the committed lifecycle version.
func (result ThreadCompleteResult) Validate() error {
	if result.LifecycleVersion == 0 {
		return invalid("thread lifecycle version must be positive")
	}
	return nil
}

// ThreadHistoryRequest is the thread.history input. The task is carried explicitly
// for MCP callers and is optional for REST callers whose route supplies it.
type ThreadHistoryRequest struct {
	ThreadID string `json:"thread_id,omitempty" schema:"id"`
	Page     *Page  `json:"page,omitempty"`
}

// Validate checks the optional task identity and page bounds.
func (request ThreadHistoryRequest) Validate() error {
	if request.ThreadID != "" && !validID(request.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if request.Page != nil {
		return request.Page.Validate()
	}
	return nil
}

// ThreadHistoryEntry is one kind-discriminated authoritative history
// observation. An execution entry carries its execution identity and state; a
// message or question entry carries its conversation payload instead.
type ThreadHistoryEntry struct {
	Kind        string          `json:"kind"`
	At          time.Time       `json:"at"`
	ExecutionID string          `json:"execution_id,omitempty" schema:"id"`
	State       string          `json:"state,omitempty"`
	Message     *ThreadMessage  `json:"message,omitempty"`
	Question    *ThreadQuestion `json:"question,omitempty"`
}

// Validate checks the history kind and time, then the kind-specific payload.
func (entry ThreadHistoryEntry) Validate() error {
	if !validHistoryKind(entry.Kind) {
		return invalid("unknown history kind %q", entry.Kind)
	}
	if entry.At.IsZero() {
		return invalid("history entry time is zero")
	}
	switch entry.Kind {
	case "execution":
		if !validID(entry.ExecutionID) {
			return invalid("history execution_id is invalid")
		}
		if !validExecutionState(entry.State) {
			return invalid("unknown history execution state %q", entry.State)
		}
		if entry.Message != nil || entry.Question != nil {
			return invalid("execution history entry carries a conversation payload")
		}
	case "message":
		if entry.ExecutionID != "" || entry.State != "" {
			return invalid("message history entry carries execution fields")
		}
		if entry.Message == nil {
			return invalid("message history entry has no message")
		}
		if err := entry.Message.Validate(); err != nil {
			return err
		}
		if entry.Question != nil {
			return invalid("message history entry carries a question")
		}
	case "question":
		if entry.ExecutionID != "" || entry.State != "" {
			return invalid("question history entry carries execution fields")
		}
		if entry.Question == nil {
			return invalid("question history entry has no question")
		}
		if err := entry.Question.Validate(); err != nil {
			return err
		}
		if entry.Message != nil {
			return invalid("question history entry carries a message")
		}
	}
	return nil
}

// ThreadHistoryResult is the thread.history result.
type ThreadHistoryResult struct {
	Entries    []ThreadHistoryEntry `json:"entries"`
	NextCursor string               `json:"next_cursor,omitempty"`
}

// Validate checks every history entry and the optional cursor bound.
func (result ThreadHistoryResult) Validate() error {
	for _, entry := range result.Entries {
		if err := entry.Validate(); err != nil {
			return err
		}
	}
	if len(result.NextCursor) > MaxCursorBytes {
		return invalid("next_cursor is %d bytes; at most %d are allowed", len(result.NextCursor), MaxCursorBytes)
	}
	return nil
}

// ThreadListRequest is the thread.list input. The project is carried explicitly
// for MCP callers and is optional for REST callers whose route supplies it.
type ThreadListRequest struct {
	ProjectID string `json:"project_id,omitempty" schema:"id"`
	Status    string `json:"status,omitempty"`
	ParentID  string `json:"parent_id,omitempty" schema:"id"`
	Page      *Page  `json:"page,omitempty"`
}

// Validate checks the optional project identity, optional task state filter,
// optional parent filter and page bounds.
func (request ThreadListRequest) Validate() error {
	if request.ProjectID != "" && !validID(request.ProjectID) {
		return invalid("project_id is invalid")
	}
	if request.Status != "" && !validThreadState(request.Status) {
		return invalid("unknown thread status %q", request.Status)
	}
	if request.ParentID != "" && !validID(request.ParentID) {
		return invalid("parent_id is invalid")
	}
	if request.Page != nil {
		return request.Page.Validate()
	}
	return nil
}

// ThreadSummaryView is one scoped task summary observation in thread.list.
type ThreadSummaryView struct {
	ThreadID         string `json:"thread_id"`
	ParentID         string `json:"parent_id,omitempty" schema:"id"`
	Title            string `json:"title"`
	State            string `json:"state"`
	SelectedPipeline string `json:"selected_pipeline,omitempty" schema:"id"`
	CurrentExecution string `json:"current_execution,omitempty" schema:"id"`
	ContentVersion   uint64 `json:"content_version" schema:"version"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"version"`
}

// Validate checks the task identity, optional parent identity, title, state,
// optional pipeline/execution identities and both versions.
func (view ThreadSummaryView) Validate() error {
	if !validID(view.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if view.ParentID != "" && !validID(view.ParentID) {
		return invalid("parent_id is invalid")
	}
	if view.Title == "" {
		return invalid("thread title is empty")
	}
	if !validThreadState(view.State) {
		return invalid("unknown thread state %q", view.State)
	}
	if view.SelectedPipeline != "" && !validID(view.SelectedPipeline) {
		return invalid("selected_pipeline is invalid")
	}
	if view.CurrentExecution != "" && !validID(view.CurrentExecution) {
		return invalid("current_execution is invalid")
	}
	if view.ContentVersion == 0 || view.LifecycleVersion == 0 {
		return invalid("thread content and lifecycle versions must be positive")
	}
	return nil
}

// ThreadListResult is the thread.list result.
type ThreadListResult struct {
	Threads    []ThreadSummaryView `json:"threads"`
	NextCursor string              `json:"next_cursor,omitempty"`
}

// Validate checks every thread summary and the optional cursor bound.
func (result ThreadListResult) Validate() error {
	for _, item := range result.Threads {
		if err := item.Validate(); err != nil {
			return err
		}
	}
	if len(result.NextCursor) > MaxCursorBytes {
		return invalid("next_cursor is %d bytes; at most %d are allowed", len(result.NextCursor), MaxCursorBytes)
	}
	return nil
}

// taskStates is the durable task state vocabulary.
var taskStates = []string{"open", "waiting", "done", "cancelled", "settled"}

// validThreadState reports whether state is a declared task state.
func validThreadState(state string) bool {
	for _, candidate := range taskStates {
		if state == candidate {
			return true
		}
	}
	return false
}

// historyKinds is the durable history kind vocabulary.
var historyKinds = []string{"execution", "message", "question"}

// validHistoryKind reports whether kind is a declared history kind.
func validHistoryKind(kind string) bool {
	for _, candidate := range historyKinds {
		if kind == candidate {
			return true
		}
	}
	return false
}

// validateOptionalIDs checks an optional bounded identity list.
func validateOptionalIDs(ids []string) error {
	for _, value := range ids {
		if !validID(value) {
			return invalid("identity %q is invalid", value)
		}
	}
	return nil
}

// validateReferences checks the opaque durable-reference rule: at most
// MaxReferences non-empty strings, each at most MaxReferenceBytes. There is no
// character grammar, so commits, digests and restoration URLs all pass.
func validateReferences(references []string) error {
	if len(references) > MaxReferences {
		return invalid("references has %d entries; at most %d are allowed", len(references), MaxReferences)
	}
	for _, reference := range references {
		if reference == "" {
			return invalid("reference is empty")
		}
		if len(reference) > MaxReferenceBytes {
			return invalid("reference is %d bytes; at most %d are allowed", len(reference), MaxReferenceBytes)
		}
	}
	return nil
}

// validateThreadMetadata checks the opaque task metadata object bound. Metadata
// is a JSON object of string values; the Shell versions and snapshots it
// without interpreting labels or workflow stages.
func validateThreadMetadata(metadata map[string]string) error {
	if len(metadata) == 0 {
		return nil
	}
	encoded, err := json.Marshal(metadata)
	if err != nil {
		return invalid("thread metadata cannot be encoded")
	}
	if len(encoded) > MaxThreadMetadataBytes {
		return invalid("thread metadata is %d bytes; at most %d are allowed", len(encoded), MaxThreadMetadataBytes)
	}
	return nil
}

// validAssignment checks the `role/<role>` or `service/<id>` assignment
// grammar. It accepts no whitespace, empty segment or extra segment.
func validAssignment(value string) bool {
	kind, rest, found := strings.Cut(value, "/")
	if !found || rest == "" || strings.Contains(rest, "/") {
		return false
	}
	switch kind {
	case "role":
		return validHumanRole(rest)
	case "service":
		return validID(rest)
	default:
		return false
	}
}
