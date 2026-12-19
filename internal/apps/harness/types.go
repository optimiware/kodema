package harness

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/id"
)

// Mode is one declared turn mode carried in a harness service request subject.
type Mode string

const (
	ModeChat      Mode = "chat"
	ModePlan      Mode = "plan"
	ModeImplement Mode = "implement"
	ModeFix       Mode = "fix"
	ModeRevise    Mode = "revise"
	ModeAIReview  Mode = "ai_review"
)

var validModes = []Mode{
	ModeChat,
	ModePlan,
	ModeImplement,
	ModeFix,
	ModeRevise,
	ModeAIReview,
}

// Valid reports whether mode is one of the declared harness modes.
func (mode Mode) Valid() bool {
	for _, candidate := range validModes {
		if candidate == mode {
			return true
		}
	}
	return false
}

// MutatesCode reports whether this mode is expected to commit and push code
// changes to the task's work branch.
func (mode Mode) MutatesCode() bool {
	switch mode {
	case ModeImplement, ModeFix, ModeRevise:
		return true
	default:
		return false
	}
}

// ExecutionMode selects whether the harness edits code in local per-task Git
// worktrees (default) or delegates shell/filesystem tools to ephemeral per-task
// toolchain sandboxes over MCP.
type ExecutionMode string

const (
	ExecutionModeWorktree ExecutionMode = "worktree"
	ExecutionModeSandbox  ExecutionMode = "sandbox"
)

// Valid reports whether mode is a declared execution mode.
func (mode ExecutionMode) Valid() bool {
	return mode == ExecutionModeWorktree || mode == ExecutionModeSandbox
}

// SessionPolicy controls whether a turn reuses the task's stored harness
// session or starts a fresh session.
type SessionPolicy string

const (
	SessionReuse SessionPolicy = "reuse"
	SessionFresh SessionPolicy = "fresh"
)

// Valid reports whether policy is a declared session policy.
func (policy SessionPolicy) Valid() bool {
	return policy == SessionReuse || policy == SessionFresh
}

// Harness request subject field names.
const (
	FieldMode          = "mode"
	FieldSession       = "session"
	FieldRepository    = "repository"
	FieldBaseRef       = "base_ref"
	FieldPlanKey       = "plan_key"
	FieldFeedbackKey   = "feedback_key"
	FieldSandboxImage  = "sandbox_image"
	FieldSandboxCaches = "sandbox_caches"
	FieldSandboxMemory = "sandbox_memory"
	FieldSandboxCPU    = "sandbox_cpu"
)

// Harness declared response output names.
const (
	OutputBranch        = "branch"
	OutputCandidate     = "candidate"
	OutputSummaryKey    = "summary_key"
	OutputPlanKey       = "plan_key"
	OutputReviewKey     = "review_key"
	OutputReportKey     = "report_key"
	OutputTranscriptKey = "transcript_key"
	OutputSessionID     = "session_id"
)

// DefaultBaseRef is used when a coding turn omits base_ref.
const DefaultBaseRef = "refs/heads/main"

// DefaultSandboxPort is the default container TCP port served by
// `kodema sandbox serve` in sandbox mode.
const DefaultSandboxPort = 8090

// DefaultSandboxDisabledLocalTools lists the built-in local shell and
// filesystem tools disabled in sandbox mode.
var DefaultSandboxDisabledLocalTools = []string{
	"bash",
	"write",
	"edit",
	"read",
	"glob",
	"grep",
}

// Public operation names used by the harness service adapter.
const (
	OperationThreadRead        = "thread.read"
	OperationThreadComment     = "thread.comment"
	OperationKVGet             = "kv.get"
	OperationKVPut             = "kv.put"
	OperationEventPublish      = "event.publish"
	OperationPipelineStart     = "pipeline.start"
	OperationExecutionCancel   = "execution.cancel"
	OperationExecutionLogsRead = "execution.logs.read"
	OperationSecretWrite       = "secret.write"
	OperationSecretDelete      = "secret.delete"
)

// Subject is the validated subject of a harness service request.
type Subject struct {
	Mode          Mode
	Session       SessionPolicy
	Repository    string
	BaseRef       string
	PlanKey       string
	FeedbackKey   string
	SandboxImage  string
	SandboxCaches []string
	SandboxMemory string
	SandboxCPU    string
	Extra         map[string]string
}

// ParseSubject validates and decodes the typed request subject for a harness turn.
func ParseSubject(subject *api.Subject) (Subject, error) {
	if subject == nil {
		return Subject{}, fmt.Errorf("harness request subject is missing")
	}
	if len(subject.Fields) == 0 {
		return Subject{}, fmt.Errorf("harness request subject is empty")
	}
	seen := make(map[string]bool, len(subject.Fields))
	var parsed Subject
	extra := make(map[string]string)

	for _, field := range subject.Fields {
		if seen[field.Name] {
			return Subject{}, fmt.Errorf("harness request subject field %q is repeated", field.Name)
		}
		seen[field.Name] = true
		switch field.Name {
		case FieldMode:
			if field.Kind != "string" || field.Value == "" {
				return Subject{}, fmt.Errorf("harness request subject mode must be a non-empty string")
			}
			mode := Mode(field.Value)
			if !mode.Valid() {
				return Subject{}, fmt.Errorf("harness request subject mode %q is unsupported", field.Value)
			}
			parsed.Mode = mode
		case FieldSession:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject session must be a string")
			}
			if field.Value != "" {
				policy := SessionPolicy(field.Value)
				if !policy.Valid() {
					return Subject{}, fmt.Errorf("harness request subject session %q is unsupported (want reuse or fresh)", field.Value)
				}
				parsed.Session = policy
			}
		case FieldRepository:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject repository must be a string")
			}
			if field.Value != "" {
				if !servicekit.ValidRepository(field.Value) {
					return Subject{}, fmt.Errorf("harness request subject repository %q is invalid", field.Value)
				}
				parsed.Repository = field.Value
			}
		case FieldBaseRef:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject base_ref must be a string")
			}
			if field.Value != "" {
				if !ValidGitRef(field.Value) {
					return Subject{}, fmt.Errorf("harness request subject base_ref %q is invalid", field.Value)
				}
				parsed.BaseRef = field.Value
			}
		case FieldPlanKey:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject plan_key must be a string")
			}
			if field.Value != "" {
				key, _, ok := api.ParseKVRef(field.Value)
				if !ok || strings.TrimSpace(field.Value) != field.Value {
					return Subject{}, fmt.Errorf("harness request subject plan_key is not a valid KV key")
				}
				parsed.PlanKey = key
			}
		case FieldFeedbackKey:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject feedback_key must be a string")
			}
			if field.Value != "" {
				key, _, ok := api.ParseKVRef(field.Value)
				if !ok || strings.TrimSpace(field.Value) != field.Value {
					return Subject{}, fmt.Errorf("harness request subject feedback_key is not a valid KV key")
				}
				parsed.FeedbackKey = key
			}
		case FieldSandboxImage:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject sandbox_image must be a string")
			}
			if field.Value != "" {
				if !validSandboxImage(field.Value) {
					return Subject{}, fmt.Errorf("harness request subject sandbox_image %q is invalid", field.Value)
				}
				parsed.SandboxImage = field.Value
			}
		case FieldSandboxCaches:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject sandbox_caches must be a string")
			}
			if field.Value != "" {
				caches, err := parseSandboxCachesCSV(field.Value)
				if err != nil {
					return Subject{}, fmt.Errorf("harness request subject sandbox_caches: %w", err)
				}
				parsed.SandboxCaches = caches
			}
		case FieldSandboxMemory:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject sandbox_memory must be a string")
			}
			if field.Value != "" {
				if !validSandboxResourceQty(field.Value) {
					return Subject{}, fmt.Errorf("harness request subject sandbox_memory %q is invalid", field.Value)
				}
				parsed.SandboxMemory = field.Value
			}
		case FieldSandboxCPU:
			if field.Kind != "string" {
				return Subject{}, fmt.Errorf("harness request subject sandbox_cpu must be a string")
			}
			if field.Value != "" {
				if !validSandboxResourceQty(field.Value) {
					return Subject{}, fmt.Errorf("harness request subject sandbox_cpu %q is invalid", field.Value)
				}
				parsed.SandboxCPU = field.Value
			}
		default:
			if field.Kind != "null" && field.Value != "" {
				extra[field.Name] = field.Value
			}
		}
	}

	if parsed.Mode == "" {
		return Subject{}, fmt.Errorf("harness request subject is missing required field %q", FieldMode)
	}
	if parsed.Mode.MutatesCode() && parsed.Repository == "" {
		return Subject{}, fmt.Errorf("harness mode %q requires a repository", parsed.Mode)
	}
	if parsed.BaseRef == "" && parsed.Repository != "" {
		parsed.BaseRef = DefaultBaseRef
	}
	if len(extra) > 0 {
		parsed.Extra = extra
	}
	return parsed, nil
}

// ValidGitRef accepts concrete Git refs, branch names, or commit SHAs while
// refusing flag injection, path traversal, globbing, and control chars.
func ValidGitRef(value string) bool {
	if value == "" || len(value) > 256 {
		return false
	}
	if strings.HasPrefix(value, "-") || strings.HasPrefix(value, "/") || strings.HasSuffix(value, "/") || strings.HasSuffix(value, ".") {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] <= 0x20 || value[i] == 0x7f {
			return false
		}
	}
	if strings.Contains(value, "..") || strings.Contains(value, "@{") || strings.ContainsAny(value, " \t\r\n\x00*?[]\\~^:=") {
		return false
	}
	for _, seg := range strings.Split(value, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.HasPrefix(seg, ".") || strings.HasPrefix(seg, "-") || strings.HasSuffix(seg, ".lock") {
			return false
		}
	}
	return true
}

// ValidSafePathSlug enforces a traversal-free, flag-safe single path segment
// used for worktree directories, session IDs, and branch suffixes.
func ValidSafePathSlug(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	if strings.HasPrefix(value, "-") || strings.HasPrefix(value, ".") {
		return false
	}
	for i := 0; i < len(value); i++ {
		ch := value[i]
		switch {
		case ch >= 'a' && ch <= 'z':
		case ch >= 'A' && ch <= 'Z':
		case ch >= '0' && ch <= '9':
		case ch == '-', ch == '_', ch == '.':
		default:
			return false
		}
	}
	return !strings.Contains(value, "..")
}

// ThreadState persists the durable 1:1 mapping from a Kodema task ID to its
// harness session and local worktree metadata.
type ThreadState struct {
	TenantID          id.TenantID  `json:"tenant_id"`
	ProjectID         id.ProjectID `json:"project_id"`
	ThreadID          string       `json:"thread_id"`
	SessionID         string       `json:"session_id"`
	NeedsFreshSession bool         `json:"needs_fresh_session,omitempty"`
	Repository        string       `json:"repository,omitempty"`
	WorktreePath      string       `json:"worktree_path,omitempty"`
	Branch            string       `json:"branch,omitempty"`
	UpdatedAt         time.Time    `json:"updated_at"`
}

// Validate checks scope, task identity, and session identity.
func (state ThreadState) Validate() error {
	if _, err := id.ParseTenantID(string(state.TenantID)); err != nil {
		return fmt.Errorf("harness task state tenant %q is invalid: %w", state.TenantID, err)
	}
	if _, err := id.ParseProjectID(string(state.ProjectID)); err != nil {
		return fmt.Errorf("harness task state project %q is invalid: %w", state.ProjectID, err)
	}
	if !ValidSafePathSlug(state.ThreadID) {
		return fmt.Errorf("harness task state thread_id %q is invalid", state.ThreadID)
	}
	if strings.TrimSpace(state.SessionID) == "" {
		return fmt.Errorf("harness task state session_id is empty")
	}
	if state.UpdatedAt.IsZero() {
		return fmt.Errorf("harness task state updated_at is zero")
	}
	return nil
}

// ActionRecord checkpoint stages persisted atomically on disk so restarts
// resume cleanly without double-pushing or re-running the LLM.
const (
	ActionStagePushIntent   = "push_intent"
	ActionStagePushed       = "pushed"
	ActionStageOutputsReady = "outputs_ready"
	ActionStageFailureReady = "failure_ready"
	ActionStageResolved     = "resolved"
)

type failureClaim struct {
	Assignment    string `json:"assignment"`
	ActionVersion uint64 `json:"action_version"`
	Note          string `json:"note"`
}

// ActionRecord persists per-action completion and idempotency facts.
type ActionRecord struct {
	Failure        *failureClaim         `json:"failure,omitempty"`
	Lease          *api.VerifiedWorkPush `json:"lease,omitempty"`
	ChildID        string                `json:"child_id,omitempty"`
	TenantID       id.TenantID           `json:"tenant_id"`
	ProjectID      id.ProjectID          `json:"project_id"`
	ExecutionID    string                `json:"execution_id"`
	ActionID       string                `json:"action_id"`
	ThreadID       string                `json:"thread_id,omitempty"`
	SessionID      string                `json:"session_id,omitempty"`
	Stage          string                `json:"stage,omitempty"`
	Prompt         string                `json:"prompt,omitempty"`
	ResponseText   string                `json:"response_text,omitempty"`
	ToolSummary    []string              `json:"tool_summary,omitempty"`
	Branch         string                `json:"branch,omitempty"`
	Candidate      string                `json:"candidate,omitempty"`
	SummaryKey     string                `json:"summary_key,omitempty"`
	PlanKey        string                `json:"plan_key,omitempty"`
	TranscriptKey  string                `json:"transcript_key,omitempty"`
	Outputs        map[string]string     `json:"outputs,omitempty"`
	Pushed         bool                  `json:"pushed,omitempty"`
	Resolved       bool                  `json:"resolved,omitempty"`
	FailedAttempts int                   `json:"failed_attempts,omitempty"`
	UpdatedAt      time.Time             `json:"updated_at"`
}

// Validate checks scope, execution/action identities, and checkpoint stage.
func (record ActionRecord) Validate() error {
	if _, err := id.ParseTenantID(string(record.TenantID)); err != nil {
		return fmt.Errorf("harness action record tenant %q is invalid: %w", record.TenantID, err)
	}
	if _, err := id.ParseProjectID(string(record.ProjectID)); err != nil {
		return fmt.Errorf("harness action record project %q is invalid: %w", record.ProjectID, err)
	}
	if _, err := id.ParseExecutionID(record.ExecutionID); err != nil {
		return fmt.Errorf("harness action record execution %q is invalid: %w", record.ExecutionID, err)
	}
	if _, err := id.ParseActionID(record.ActionID); err != nil {
		return fmt.Errorf("harness action record action %q is invalid: %w", record.ActionID, err)
	}
	if record.Lease != nil {
		if record.Lease.Validate() != nil ||
			record.Lease.WorkAttempt.ExecutionID != record.ExecutionID || record.Lease.WorkAttempt.ActionID != record.ActionID ||
			!isValidCommitSHA(record.Candidate) || len(record.Candidate) != len(record.Lease.CheckoutCommit) ||
			!strings.HasPrefix(record.Branch, "refs/heads/work/") || !ValidGitRef(record.Branch) {
			return fmt.Errorf("invalid managed checkpoint")
		}
	}
	switch record.Stage {
	case ActionStageFailureReady:
		if record.Failure == nil || record.Failure.Assignment == "" || record.Failure.ActionVersion == 0 ||
			record.Failure.Note == "" || len(record.Failure.Note) > maxResolveNoteBytes ||
			record.Pushed || record.Resolved || len(record.Outputs) != 0 {
			return fmt.Errorf("invalid harness failure claim")
		}
	case ActionStagePushIntent:
		if record.Lease == nil || record.Candidate == record.Lease.CheckoutCommit || record.Pushed || record.Resolved {
			return fmt.Errorf("incomplete managed push intent")
		}
	case "", ActionStagePushed, ActionStageOutputsReady, ActionStageResolved:
	default:
		return fmt.Errorf("harness action record stage %q is unknown", record.Stage)
	}
	if record.UpdatedAt.IsZero() {
		return fmt.Errorf("harness action record updated_at is zero")
	}
	return nil
}

// StateStore is the durable atomic state boundary for task->session mappings
// and per-action idempotency records.
type StateStore interface {
	LoadTask(ctx context.Context, tenant id.TenantID, project id.ProjectID, threadID string) (ThreadState, bool, error)
	SaveTask(ctx context.Context, state ThreadState) error
	LoadAction(ctx context.Context, tenant id.TenantID, project id.ProjectID, executionID, actionID string) (ActionRecord, bool, error)
	SaveAction(ctx context.Context, record ActionRecord) error
	// LockPush excludes competing managed pushes and recovery for this action.
	// The returned checkpoint is read under the lock; release after settlement.
	LockPush(ctx context.Context, tenant id.TenantID, project id.ProjectID, executionID, actionID string) (ActionRecord, func(), error)
}

// WorktreeCheckout describes one prepared isolated per-task Git worktree.
type WorktreeCheckout struct {
	Repository   string
	ThreadID     string
	Branch       string // refs/heads/work/<task-id>
	WorktreePath string
	BaseCommit   string
}

// WorktreePushResult reports the committed & pushed candidate revision.
type WorktreePushResult struct {
	Branch       string // refs/heads/work/<task-id>
	Candidate    string // 40-char commit SHA
	Committed    bool
	BaseCommit   string
	FilesChanged int
	LinesAdded   int
	LinesDeleted int
}

// WorktreeManager manages project-scoped local Git mirrors and isolated
// per-task worktrees checked out on refs/heads/work/<task-id>.
type WorktreeManager interface {
	Prepare(ctx context.Context, repository, threadID, baseRef string) (WorktreeCheckout, error)
	CommitAndPush(ctx context.Context, checkout WorktreeCheckout, commitMessage string) (WorktreePushResult, error)
	Remove(ctx context.Context, repository, threadID string) error
}

// SandboxConfig configures sandbox-mode tool policies and default ephemeral
// toolchain sandbox parameters.
type SandboxConfig struct {
	DisabledLocalTools   []string
	DefaultSandboxImage  string
	DefaultSandboxCaches []string
	SandboxPort          int
	DefaultSandboxMemory string
	DefaultSandboxCPU    string
}

// NormalizeSandboxConfig validates and applies safe defaults to SandboxConfig.
func NormalizeSandboxConfig(cfg SandboxConfig) (SandboxConfig, error) {
	out := cfg
	if len(out.DisabledLocalTools) == 0 {
		out.DisabledLocalTools = append([]string(nil), DefaultSandboxDisabledLocalTools...)
	} else {
		seen := make(map[string]bool, len(out.DisabledLocalTools)+len(DefaultSandboxDisabledLocalTools))
		cleaned := make([]string, 0, len(out.DisabledLocalTools)+len(DefaultSandboxDisabledLocalTools))
		for _, tool := range out.DisabledLocalTools {
			t := strings.TrimSpace(tool)
			if t == "" || seen[t] {
				continue
			}
			seen[t] = true
			cleaned = append(cleaned, t)
		}
		for _, required := range DefaultSandboxDisabledLocalTools {
			if !seen[required] {
				seen[required] = true
				cleaned = append(cleaned, required)
			}
		}
		out.DisabledLocalTools = cleaned
	}
	if out.SandboxPort == 0 {
		out.SandboxPort = DefaultSandboxPort
	}
	if out.SandboxPort < 1024 || out.SandboxPort > 65535 {
		return SandboxConfig{}, fmt.Errorf("harness sandbox port %d must be between 1024 and 65535", out.SandboxPort)
	}
	if strings.TrimSpace(out.DefaultSandboxImage) != "" {
		out.DefaultSandboxImage = strings.TrimSpace(out.DefaultSandboxImage)
		if !validSandboxImage(out.DefaultSandboxImage) {
			return SandboxConfig{}, fmt.Errorf("harness default sandbox image %q is invalid", out.DefaultSandboxImage)
		}
	}
	if len(out.DefaultSandboxCaches) > 0 {
		caches, err := normalizeSandboxCaches(out.DefaultSandboxCaches)
		if err != nil {
			return SandboxConfig{}, fmt.Errorf("harness default sandbox caches: %w", err)
		}
		out.DefaultSandboxCaches = caches
	}
	if strings.TrimSpace(out.DefaultSandboxMemory) != "" {
		out.DefaultSandboxMemory = strings.TrimSpace(out.DefaultSandboxMemory)
		if !validSandboxResourceQty(out.DefaultSandboxMemory) {
			return SandboxConfig{}, fmt.Errorf("harness default sandbox memory %q is invalid", out.DefaultSandboxMemory)
		}
	}
	if strings.TrimSpace(out.DefaultSandboxCPU) != "" {
		out.DefaultSandboxCPU = strings.TrimSpace(out.DefaultSandboxCPU)
		if !validSandboxResourceQty(out.DefaultSandboxCPU) {
			return SandboxConfig{}, fmt.Errorf("harness default sandbox cpu %q is invalid", out.DefaultSandboxCPU)
		}
	}
	return out, nil
}

// SandboxRequest describes one ephemeral per-task toolchain sandbox.
type SandboxRequest struct {
	CheckoutCommit string
	WorkAttempt    *api.WorkAttempt
	TrustedOrigins []string
	TenantID       id.TenantID
	ProjectID      id.ProjectID
	ThreadID       string
	ExecutionID    string
	ActionID       string
	Image          string
	Repository     string
	BaseRef        string
	WorkBranch     string
	Caches         []string
	Memory         string
	CPU            string
	Port           int
	Timeout        time.Duration
	AllowLoopback  bool
}

// SandboxLease represents one live ephemeral sandbox attached to a turn.
type SandboxLease struct {
	SandboxID    string
	ExecutionID  string
	EndpointURL  string
	HealthURL    string
	BearerToken  string
	WorkspaceDir string
	Done         <-chan struct{}
	Err          func() error
}

// SandboxManager is the consumer-owned lifecycle seam for ephemeral per-task
// toolchain sandboxes in sandbox mode.
type SandboxManager interface {
	Acquire(ctx context.Context, req SandboxRequest) (SandboxLease, error)
	Release(ctx context.Context, lease SandboxLease) error
}

// SandboxCommitter is an optional extension of SandboxManager that commits and
// pushes work branch changes from inside the sandbox.
type SandboxCommitter interface {
	CommitAndPush(ctx context.Context, lease SandboxLease, repository, threadID, commitMessage string) (WorktreePushResult, error)
}

// AdapterConfig is the complete configuration for one project-scoped universal
// harness service adapter.
type AdapterConfig struct {
	Kind                  servicekit.ServiceKind
	ServiceID             id.PrincipalID
	TenantID              id.TenantID
	ProjectID             id.ProjectID
	ExecutionMode         ExecutionMode
	Sandbox               SandboxConfig
	Handler               api.Handler
	Stream                client.EventStreamer
	Thread                client.ThreadClient
	Events                servicekit.EventSource
	Driver                Driver
	Store                 StateStore
	Worktrees             WorktreeManager
	Sandboxes             SandboxManager
	Proxy                 *LLMProxy
	PerTurnProxyRouting   bool
	SandboxRoundTripper   http.RoundTripper
	Clock                 servicekit.Clock
	RescanInterval        time.Duration
	TurnHeartbeatInterval time.Duration
	MaxConcurrentTurns    int
	MaxTurnAttempts       int
	Model                 string
	Agent                 string
	Logger                *slog.Logger
}

func validSandboxImage(image string) bool {
	if image == "" || len(image) > 256 {
		return false
	}
	if strings.HasPrefix(image, "-") {
		return false
	}
	for i := 0; i < len(image); i++ {
		ch := image[i]
		if ch <= 0x20 || ch == 0x7f || ch == '\'' || ch == '"' || ch == ';' || ch == '&' || ch == '|' || ch == '$' || ch == '`' || ch == '\\' {
			return false
		}
	}
	return true
}

func validSandboxCacheName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	if name == "." || name == ".." || strings.Contains(name, "..") || strings.HasPrefix(name, "-") {
		return false
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		isValid := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_'
		if !isValid {
			return false
		}
	}
	return true
}

func parseSandboxCachesCSV(raw string) ([]string, error) {
	return normalizeSandboxCaches(strings.Split(raw, ","))
}

func normalizeSandboxCaches(raw []string) ([]string, error) {
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		if !validSandboxCacheName(trimmed) {
			return nil, fmt.Errorf("cache name %q is invalid", trimmed)
		}
		if slices.Contains(out, trimmed) {
			return nil, fmt.Errorf("cache name %q is repeated", trimmed)
		}
		out = append(out, trimmed)
	}
	return out, nil
}

func validSandboxResourceQty(raw string) bool {
	if raw == "" || len(raw) > 32 {
		return false
	}
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		isValid := (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '.'
		if !isValid {
			return false
		}
	}
	return true
}
