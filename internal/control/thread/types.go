// Package task declares the task conversation, its two independent optimistic
// versions and the four atomic task commit units.
//
// Thread content (title, description, metadata, messages) has its own version;
// lifecycle operations (select, start, ask, reply, cancel) advance the
// lifecycle version. A content edit can never start work, answer a question,
// replace the current execution or change the pipeline selection. A task
// conversation's execution progress is derived from the execution itself, so
// there is no divergent task "running" state.
package thread

import (
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/id"
)

// State is the durable task state. Execution progress is never duplicated here.
type State string

const (
	// StateOpen means work can be started, is executing, or needs operator
	// follow-up after failure.
	StateOpen State = "open"
	// StateWaiting means a conversation question is assigned and the prior
	// execution was cancelled.
	StateWaiting State = "waiting"
	// StateDone means the current execution succeeded while the task was open.
	StateDone State = "done"
	// StateCancelled means the task was explicitly cancelled.
	StateCancelled State = "cancelled"
	// StateSettled means the thread has been explicitly or automatically settled
	// and its room is read-only until retention purge.
	StateSettled State = "settled"
)

var states = [...]State{StateOpen, StateWaiting, StateDone, StateCancelled, StateSettled}

// Valid reports whether the state is one of the declared states.
func (state State) Valid() bool {
	for _, candidate := range states {
		if state == candidate {
			return true
		}
	}
	return false
}

// QuestionID identifies one conversation question.
type QuestionID string

// Message is one conversation message. References are durable restoration
// pointers, not proof of action success.
type Message struct {
	Author     id.PrincipalID `json:"author"`
	At         time.Time      `json:"at"`
	Body       string         `json:"body"`
	References []string       `json:"references,omitempty"`
}

// Question is the single outstanding conversation question of a waiting thread.
type Question struct {
	Selection  *Continuation      `json:"-"`
	ID         QuestionID         `json:"id"`
	Body       string             `json:"body"`
	Assignment request.Assignment `json:"assignment"`
	References []string           `json:"references,omitempty"`
	Version    uint64             `json:"version"`
	AskedBy    id.PrincipalID     `json:"asked_by"`
	At         time.Time          `json:"at"`
}

// Continuation binds a question to immutable work, never to the tail of history.
// A non-nil binding with an empty pipeline means a conversation-only handoff.
type Continuation struct {
	PipelineID      pipeline.PipelineID    `json:"pipeline_id"`
	Hash            [32]byte               `json:"yaml_sha256"`
	Initiator       id.PrincipalID         `json:"initiator"`
	InitiatorKind   identity.PrincipalKind `json:"initiator_kind,omitempty"`
	Inputs          map[id.InputKey]string `json:"inputs"`
	CompletesThread *bool                  `json:"completes_thread,omitempty"`
	Intent          string                 `json:"intent,omitempty"`
	AgentServiceID  string                 `json:"agent_service_id,omitempty"`
	Instruction     string                 `json:"instruction,omitempty"`
	References      []string               `json:"references,omitempty"`
	InputBindings   map[id.InputKey]string `json:"input_bindings,omitempty"`
	Pin             *api.CodingPin         `json:"pin,omitempty"`
}

func (c Continuation) hasStarter() bool {
	return id.Valid(string(c.Initiator)) && (c.InitiatorKind == identity.KindHuman || c.InitiatorKind == identity.KindService)
}

// AdmittedAction is one resolved action row admitted with an execution. It is
// the pipeline-owned admission value so the pipeline package need not import
// the task package; Index is the ordered position and Kind/Timeout are resolved
// at admission so the store persists them without re-deriving policy from YAML.
// Exactly one of Container or Request is present for the matching Kind.
type AdmittedAction = pipeline.AdmittedAction

// ThreadArchiveStage records the immutable KV archive URI(s) for one settled
// task lifecycle stage.
type ThreadArchiveStage struct {
	LifecycleVersion uint64   `json:"lifecycle_version"`
	Refs             []string `json:"refs"`
}

// Thread is one conversation and its lifecycle state.
type Thread struct {
	evidence          Evidence               // populated only on authorized reads; never persisted
	ID                id.ThreadID            `json:"id"`
	ParentID          id.ThreadID            `json:"parent_id,omitempty"`
	Scope             tenancy.Scope          `json:"scope"`
	Title             string                 `json:"title"`
	Description       string                 `json:"description,omitempty"`
	Metadata          map[string]string      `json:"metadata,omitempty"`
	Messages          []Message              `json:"messages,omitempty"`
	ThreadArchiveRefs []ThreadArchiveStage   `json:"thread_archive_refs,omitempty"`
	ContentVersion    uint64                 `json:"content_version"`
	LifecycleVersion  uint64                 `json:"lifecycle_version"`
	State             State                  `json:"state"`
	SelectedPipeline  pipeline.PipelineID    `json:"selected_pipeline,omitempty"`
	Inputs            map[id.InputKey]string `json:"inputs,omitempty"`
	Initiator         id.PrincipalID         `json:"initiator"`
	ExecutionHistory  []id.ExecutionID       `json:"execution_history,omitempty"`
	CurrentExecution  id.ExecutionID         `json:"current_execution,omitempty"`
	WriterExecutionID id.ExecutionID         `json:"writer_execution_id,omitempty"`
	SettledAt         *time.Time             `json:"settled_at,omitempty"`
	SettledReason     string                 `json:"settled_reason,omitempty"`
	LastActivityAt    *time.Time             `json:"last_activity_at,omitempty"`
	PurgedAt          *time.Time             `json:"purged_at,omitempty"`
	TopicKind         string                 `json:"topic_kind,omitempty"`
	TopicKey          string                 `json:"topic_key,omitempty"`
	coding.Pin
	Question *Question `json:"question,omitempty"`
}

// ReadEvidence returns the derived projection, separate from thread state.
func (t Thread) ReadEvidence() Evidence { return t.evidence }

// StartUnit is the complete atomic start/admission commit unit. It carries the
// task and pipeline versions, the admitted snapshot, the resolved pipeline and
// ordered action rows, the initiating and execution principals, the queued
// execution identity and every write that must commit with it.
//
// Optional stage-transition fields (ExpectedState, Inputs, UpdateInputs,
// UpdateInitiator) allow an atomic pipeline/input switch on thread.start or
// thread.restart. Optional predecessor cancellation fields
// (ExpectedExecutionVersion, CredentialUpdate, CancelCommit) allow thread.restart
// to supersede a nonterminal predecessor execution atomically with queuing the
// replacement execution.
type StartUnit struct {
	InitiatorKind            identity.PrincipalKind    `json:"initiator_kind,omitempty"`
	Guard                    AdmissionGuard            `json:"-"`
	ObservedCurrent          id.ExecutionID            `json:"observed_current,omitempty"`
	ObservedState            engine.ExecutionState     `json:"observed_state,omitempty"`
	Owner                    tenancy.Scope             `json:"owner"`
	ThreadID                 id.ThreadID               `json:"thread_id"`
	PipelineID               pipeline.PipelineID       `json:"pipeline_id"`
	ExpectedState            State                     `json:"expected_state,omitempty"`
	ExpectedLifecycleVersion uint64                    `json:"expected_lifecycle_version"`
	ExpectedPipelineVersion  uint64                    `json:"expected_pipeline_version"`
	ExpectedExecutionVersion uint64                    `json:"expected_execution_version,omitempty"`
	Inputs                   map[id.InputKey]string    `json:"inputs,omitempty"`
	UpdateInputs             bool                      `json:"update_inputs,omitempty"`
	UpdateInitiator          bool                      `json:"update_initiator,omitempty"`
	CredentialUpdate         *token.Credential         `json:"credential_update,omitempty"`
	CancelCommit             *flow.Commit              `json:"cancel_commit,omitempty"`
	Snapshot                 pipeline.Snapshot         `json:"snapshot"`
	Actions                  []AdmittedAction          `json:"actions"`
	Initiator                id.PrincipalID            `json:"initiator"`
	ExecutionPrincipal       id.PrincipalID            `json:"execution_principal"`
	NewExecutionID           id.ExecutionID            `json:"new_execution_id"`
	At                       time.Time                 `json:"at"`
	Receipt                  receipt.Record            `json:"receipt"`
	Audit                    []event.Audit             `json:"audit"`
	Events                   []event.Envelope          `json:"events"`
	Authority                []authorize.AuthorityRead `json:"authority"`
	PostCommit               []event.PostCommitEffect  `json:"post_commit"`
}

// StartResult is the committed start result. SupersededExecution is populated
// only when a thread.restart cancelled a nonterminal predecessor execution.
type StartResult struct {
	ExecutionID         id.ExecutionID `json:"execution_id"`
	SupersededExecution id.ExecutionID `json:"superseded_execution,omitempty"`
	LifecycleVersion    uint64         `json:"lifecycle_version"`
	Replayed            bool           `json:"replayed"`
}

// RestartResult is the committed restart result.
type RestartResult struct {
	ExecutionID         id.ExecutionID `json:"execution_id"`
	SupersededExecution id.ExecutionID `json:"superseded_execution,omitempty"`
	LifecycleVersion    uint64         `json:"lifecycle_version"`
	Replayed            bool           `json:"replayed"`
}

// AskUnit is the complete atomic conversation-handoff commit unit. It appends
// the question, marks the task waiting, cancels the nonterminal execution,
// clears the credential and discards staged outputs in one transaction.
//
// Commit is the Kernel cancel reduction for the task's non-terminal current
// execution (`flow.CancelFact`). It is nil when the task has no execution or
// its current execution is already terminal: a terminal predecessor row is
// preserved, never rewritten.
type AskUnit struct {
	Guard                    AdmissionGuard            `json:"-"`
	Selection                *Continuation             `json:"selection,omitempty"`
	DefinitionVersion        uint64                    `json:"definition_version,omitempty"`
	SourceExecution          id.ExecutionID            `json:"source_execution,omitempty"`
	Owner                    tenancy.Scope             `json:"owner"`
	ThreadID                 id.ThreadID               `json:"thread_id"`
	ExpectedLifecycleVersion uint64                    `json:"expected_lifecycle_version"`
	ExpectedExecutionVersion uint64                    `json:"expected_execution_version"`
	QuestionID               QuestionID                `json:"question_id"`
	Question                 string                    `json:"question"`
	Assignment               request.Assignment        `json:"assignment"`
	References               []string                  `json:"references,omitempty"`
	CredentialUpdate         *token.Credential         `json:"credential_update,omitempty"`
	Commit                   *flow.Commit              `json:"commit,omitempty"`
	ActorExecutionID         id.ExecutionID            `json:"actor_execution_id,omitempty"`
	Receipt                  receipt.Record            `json:"receipt"`
	Audit                    []event.Audit             `json:"audit"`
	Events                   []event.Envelope          `json:"events"`
	Authority                []authorize.AuthorityRead `json:"authority"`
	PostCommit               []event.PostCommitEffect  `json:"post_commit"`
}

// AskResult is the committed handoff result.
type AskResult struct {
	LifecycleVersion uint64 `json:"lifecycle_version"`
	QuestionVersion  uint64 `json:"question_version"`
	Replayed         bool   `json:"replayed"`
}

// ReplyUnit is the complete atomic reply commit unit. It appends the answer,
// reopens the task and queues exactly one fresh execution with an updated
// conversation snapshot and resolved action rows, after rechecking the
// initiator's current start authority.
type ReplyUnit struct {
	InitiatorKind            identity.PrincipalKind    `json:"initiator_kind,omitempty"`
	RespondentVersion        uint64                    `json:"-"`
	RespondentScope          tenancy.Scope             `json:"-"`
	Guard                    AdmissionGuard            `json:"-"`
	Owner                    tenancy.Scope             `json:"owner"`
	ThreadID                 id.ThreadID               `json:"thread_id"`
	PipelineID               pipeline.PipelineID       `json:"pipeline_id"`
	ExpectedLifecycleVersion uint64                    `json:"expected_lifecycle_version"`
	QuestionID               QuestionID                `json:"question_id"`
	ExpectedQuestionVersion  uint64                    `json:"expected_question_version"`
	Assignment               request.Assignment        `json:"assignment"`
	Answer                   string                    `json:"answer"`
	Initiator                id.PrincipalID            `json:"initiator"`
	ExpectedPipelineVersion  uint64                    `json:"expected_pipeline_version"`
	Snapshot                 pipeline.Snapshot         `json:"snapshot"`
	Actions                  []AdmittedAction          `json:"actions"`
	ExecutionPrincipal       id.PrincipalID            `json:"execution_principal"`
	NewExecutionID           id.ExecutionID            `json:"new_execution_id"`
	At                       time.Time                 `json:"at"`
	Receipt                  receipt.Record            `json:"receipt"`
	Audit                    []event.Audit             `json:"audit"`
	Events                   []event.Envelope          `json:"events"`
	Authority                []authorize.AuthorityRead `json:"authority"`
	PostCommit               []event.PostCommitEffect  `json:"post_commit"`
}

// ReplyResult is the committed reply result.
type ReplyResult struct {
	ExecutionID      id.ExecutionID `json:"execution_id"`
	LifecycleVersion uint64         `json:"lifecycle_version"`
	QuestionVersion  uint64         `json:"question_version"`
	Replayed         bool           `json:"replayed"`
}

// ExecutionCancel carries the Kernel cancel reduction for one additional
// nonterminal execution on a cancelled thread (such as a parallel reader or an
// active writer distinct from CurrentExecution).
type ExecutionCancel struct {
	ExecutionID              id.ExecutionID `json:"execution_id"`
	ExpectedExecutionVersion uint64         `json:"expected_execution_version"`
	Commit                   *flow.Commit   `json:"commit,omitempty"`
}

// CancelUnit is the complete atomic task-cancellation commit unit.
//
// Commit is the Kernel cancel reduction for the task's non-terminal current
// execution (`flow.CancelFact`). It is nil when the task has no execution or
// its current execution is already terminal: a terminal predecessor row is
// preserved, never rewritten. AdditionalCancels carries Kernel cancel
// reductions for every other nonterminal execution on the thread (such as
// parallel readers or an active writer distinct from CurrentExecution).
type CancelUnit struct {
	Owner                    tenancy.Scope             `json:"owner"`
	ThreadID                 id.ThreadID               `json:"thread_id"`
	ExpectedLifecycleVersion uint64                    `json:"expected_lifecycle_version"`
	ExpectedExecutionVersion uint64                    `json:"expected_execution_version"`
	CredentialUpdate         *token.Credential         `json:"credential_update,omitempty"`
	Commit                   *flow.Commit              `json:"commit,omitempty"`
	AdditionalCancels        []ExecutionCancel         `json:"additional_cancels,omitempty"`
	Receipt                  receipt.Record            `json:"receipt"`
	Audit                    []event.Audit             `json:"audit"`
	Events                   []event.Envelope          `json:"events"`
	Authority                []authorize.AuthorityRead `json:"authority"`
	PostCommit               []event.PostCommitEffect  `json:"post_commit"`
}

// CancelResult is the committed cancellation result.
type CancelResult struct {
	LifecycleVersion uint64 `json:"lifecycle_version"`
	Replayed         bool   `json:"replayed"`
}

// CompleteUnit is the complete atomic explicit-task-completion commit unit.
type CompleteUnit struct {
	Owner                    tenancy.Scope             `json:"owner"`
	ThreadID                 id.ThreadID               `json:"thread_id"`
	ExpectedLifecycleVersion uint64                    `json:"expected_lifecycle_version"`
	ExpectedExecutionVersion uint64                    `json:"expected_execution_version,omitempty"`
	Reason                   string                    `json:"reason,omitempty"`
	Receipt                  receipt.Record            `json:"receipt"`
	Audit                    []event.Audit             `json:"audit"`
	Events                   []event.Envelope          `json:"events"`
	Authority                []authorize.AuthorityRead `json:"authority"`
	PostCommit               []event.PostCommitEffect  `json:"post_commit"`
}

// CompleteResult is the committed explicit-completion result.
type CompleteResult struct {
	LifecycleVersion uint64 `json:"lifecycle_version"`
	Replayed         bool   `json:"replayed"`
}
