// Package turn declares disposable read-only agent turns, crash-safe room
// publication intents, and the pure control-plane rules for admission, FIFO
// lane queueing, fenced claiming, heartbeating, completion, failure,
// cancellation, targeted steer/pause control, and deadline reaping.
package turn

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Turn lifecycle bounds and defaults.
const (
	// MaxQueuedPerLane is the maximum number of queued turns per (thread, service)
	// in addition to at most one running turn.
	MaxQueuedPerLane = 5

	// DefaultLeaseDuration bounds one worker claim lease before reclaim.
	DefaultLeaseDuration = 45 * time.Second

	// DefaultHeartbeatInterval is the recommended worker heartbeat cadence.
	DefaultHeartbeatInterval = 15 * time.Second

	// DefaultMaxAttempts bounds claim/reclaim attempts per turn.
	DefaultMaxAttempts = 3

	// DefaultTurnDeadline bounds total turn lifetime from admission.
	DefaultTurnDeadline = 30 * time.Minute

	// DefaultMaxPendingDeliveries bounds pending room delivery backlog per
	// project so new chat is rejected before admission if capacity is exhausted.
	DefaultMaxPendingDeliveries = 256

	// MaxPromptBytes bounds one disposable turn prompt.
	MaxPromptBytes = api.ThreadMaxBodyBytes

	// MaxDirectiveBytes bounds one targeted steer/pause directive body.
	MaxDirectiveBytes = 4096

	// MaxFailureCodeBytes bounds one turn failure code.
	MaxFailureCodeBytes = 128

	// MaxFailureReasonBytes bounds one bounded safe failure reason.
	MaxFailureReasonBytes = 1024

	// MaxToolSummariesBytes bounds serialized compact tool summaries on a reply.
	MaxToolSummariesBytes = 8 << 10

	// ClaimTokenPrefix namespaces unguessable worker claim proofs.
	ClaimTokenPrefix = "kodturn."

	// ReplyFrameIDPrefix namespaces server-materialized immutable turn reply IDs.
	ReplyFrameIDPrefix = "turn-reply:"

	// ControlFrameIDPrefix namespaces server-materialized system control hints.
	ControlFrameIDPrefix = "sys:turn-control:"
)

// TurnID identifies one disposable agent turn.
type TurnID string

// ParseTurnID validates and converts a turn identity.
func ParseTurnID(value string) (TurnID, error) {
	if !id.Valid(value) {
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("invalid turn id %q", value))
	}
	return TurnID(value), nil
}

// State classifies the lifecycle state of one disposable turn.
type State string

const (
	StateQueued    State = "queued"
	StateRunning   State = "running"
	StateDone      State = "done"
	StateFailed    State = "failed"
	StateCancelled State = "cancelled"
	StateExpired   State = "expired"
)

var allStates = [...]State{
	StateQueued,
	StateRunning,
	StateDone,
	StateFailed,
	StateCancelled,
	StateExpired,
}

// Valid reports whether s is a declared turn state.
func (s State) Valid() bool {
	for _, candidate := range allStates {
		if s == candidate {
			return true
		}
	}
	return false
}

// Terminal reports whether s is a final turn state.
func (s State) Terminal() bool {
	switch s {
	case StateDone, StateFailed, StateCancelled, StateExpired:
		return true
	default:
		return false
	}
}

// PinnedContext captures immutable repository/ref/plan pointers resolved when
// a turn is admitted or first claimed so reclaims observe identical inputs.
type PinnedContext struct {
	RepositoryResourceID string `json:"repository_resource_id,omitempty"`
	Repository           string `json:"repository,omitempty"`
	WorkRef              string `json:"work_ref,omitempty"`
	WorkCommit           string `json:"work_commit,omitempty"`
	PlanRef              string `json:"plan_ref,omitempty"`
	PlanRevision         uint64 `json:"plan_revision,omitempty"`
}

// ControlDirective is the latest server-authorized steer directive recorded on
// an active turn.
type ControlDirective struct {
	Intent string         `json:"intent"`
	Body   string         `json:"body,omitempty"`
	Actor  id.PrincipalID `json:"actor"`
	Seq    uint64         `json:"seq"`
	At     time.Time      `json:"at"`
}

// Result stores bounded, redacted summary metadata committed with a successful
// turn completion.
type Result struct {
	ReplyFrameID  string                  `json:"reply_frame_id,omitempty"`
	PlanRef       string                  `json:"plan_ref,omitempty"`
	PlanRevision  uint64                  `json:"plan_revision,omitempty"`
	SessionID     string                  `json:"session_id,omitempty"`
	DurationMS    int64                   `json:"duration_ms,omitempty"`
	ToolCount     int                     `json:"tool_count,omitempty"`
	CommandCount  int                     `json:"command_count,omitempty"`
	ToolSummaries []api.ThreadToolSummary `json:"tool_summaries,omitempty"`
}

// Turn is one disposable read-only agent turn persisted in PostgreSQL.
// ClaimTokenHash is never exposed in public views, frames, logs, or prompts.
type Turn struct {
	ID               TurnID            `json:"id"`
	Scope            tenancy.Scope     `json:"scope"`
	ThreadID         id.ThreadID       `json:"thread_id"`
	ServiceID        service.ServiceID `json:"service_id"`
	InvokedBy        id.PrincipalID    `json:"invoked_by"`
	FrameID          string            `json:"frame_id"`
	AdmissionSeq     uint64            `json:"admission_seq"`
	Mode             string            `json:"mode"`
	SessionPolicy    string            `json:"session_policy"`
	Prompt           string            `json:"prompt"`
	PinnedContext    PinnedContext     `json:"pinned_context"`
	State            State             `json:"state"`
	Version          uint64            `json:"version"`
	Attempt          int               `json:"attempt"`
	ClaimTokenHash   []byte            `json:"-"`
	ClaimedAt        *time.Time        `json:"claimed_at,omitempty"`
	LeaseExpiresAt   *time.Time        `json:"lease_expires_at,omitempty"`
	Deadline         time.Time         `json:"deadline"`
	ReplyFrameID     string            `json:"reply_frame_id,omitempty"`
	ControlDirective *ControlDirective `json:"control_directive,omitempty"`
	Result           *Result           `json:"result,omitempty"`
	FailureCode      string            `json:"failure_code,omitempty"`
	FailureReason    string            `json:"failure_reason,omitempty"`
	InputConfirmed   bool              `json:"input_confirmed"`
	CreatedAt        time.Time         `json:"created_at"`
	UpdatedAt        time.Time         `json:"updated_at"`
	CompletedAt      *time.Time        `json:"completed_at,omitempty"`
}

// DeliveryKind classifies one crash-safe room publication intent row.
type DeliveryKind string

const (
	DeliveryKindInput   DeliveryKind = "input"
	DeliveryKindReply   DeliveryKind = "reply"
	DeliveryKindControl DeliveryKind = "control"
)

// DeliveryState classifies the lifecycle state of one room delivery intent.
type DeliveryState string

const (
	DeliveryStatePending   DeliveryState = "pending"
	DeliveryStateDelivered DeliveryState = "delivered"
	DeliveryStatePurged    DeliveryState = "purged"
)

// Delivery is one short-lived room publication intent row. Staged Payload bytes
// are cleared to nil immediately upon confirmed JetStream acknowledgement;
// Delivery is NOT a second transcript.
type Delivery struct {
	ID              string                  `json:"id"`
	Scope           tenancy.Scope           `json:"scope"`
	ThreadID        id.ThreadID             `json:"thread_id"`
	FrameID         string                  `json:"frame_id"`
	Kind            DeliveryKind            `json:"kind"`
	TurnID          TurnID                  `json:"turn_id,omitempty"`
	ActorID         id.PrincipalID          `json:"actor_id"`
	ContentSHA256   [32]byte                `json:"-"`
	AdmissionOrder  uint64                  `json:"admission_order"`
	AdmissionResult []api.ThreadTurnOutcome `json:"admission_result,omitempty"`
	Payload         *thread.Frame           `json:"payload,omitempty"`
	State           DeliveryState           `json:"state"`
	BrokerSeq       uint64                  `json:"broker_seq,omitempty"`
	Attempts        int                     `json:"attempts"`
	LastError       string                  `json:"last_error,omitempty"`
	CreatedAt       time.Time               `json:"created_at"`
	DeliveredAt     *time.Time              `json:"delivered_at,omitempty"`
}

// HashClaimToken returns the SHA-256 digest of a presented claim token.
func HashClaimToken(token string) [32]byte {
	return sha256.Sum256([]byte(token))
}

// VerifyClaimToken compares a presented claim token against a stored 32-byte
// hash in constant time.
func VerifyClaimToken(presented string, storedHash []byte) bool {
	if len(storedHash) != 32 || !strings.HasPrefix(presented, ClaimTokenPrefix) || len(presented) < len(ClaimTokenPrefix)+32 {
		return false
	}
	got := HashClaimToken(presented)
	return subtle.ConstantTimeCompare(got[:], storedHash) == 1
}

// ReplyFrameIDFor returns the immutable logical reply frame ID for turnID.
func ReplyFrameIDFor(turnID TurnID) string {
	return ReplyFrameIDPrefix + string(turnID)
}

// ComputeFrameContentHash binds a durable human frame identity to scope,
// thread, verified actor, and normalized frame content so retries with changed
// content or a different actor are refused.
func ComputeFrameContentHash(
	scope tenancy.Scope,
	threadID id.ThreadID,
	actorID id.PrincipalID,
	kind thread.Kind,
	mentions []string,
	body string,
	refs []string,
	meta map[string]string,
) [32]byte {
	type metaEntry struct {
		K string `json:"k"`
		V string `json:"v"`
	}
	var sortedMeta []metaEntry
	if len(meta) > 0 {
		keys := make([]string, 0, len(meta))
		for k := range meta {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		sortedMeta = make([]metaEntry, 0, len(keys))
		for _, k := range keys {
			sortedMeta = append(sortedMeta, metaEntry{K: k, V: meta[k]})
		}
	}
	if len(mentions) == 0 {
		mentions = nil
	}
	if len(refs) == 0 {
		refs = nil
	}
	canonical := struct {
		TenantID  string      `json:"tenant_id"`
		ProjectID string      `json:"project_id"`
		ThreadID  string      `json:"thread_id"`
		ActorID   string      `json:"actor_id"`
		Kind      string      `json:"kind"`
		Mentions  []string    `json:"mentions"`
		Body      string      `json:"body"`
		Refs      []string    `json:"refs"`
		Meta      []metaEntry `json:"meta"`
	}{
		TenantID:  string(scope.TenantID),
		ProjectID: string(scope.ProjectID),
		ThreadID:  string(threadID),
		ActorID:   string(actorID),
		Kind:      string(kind),
		Mentions:  mentions,
		Body:      body,
		Refs:      refs,
		Meta:      sortedMeta,
	}
	encoded, _ := json.Marshal(canonical)
	return sha256.Sum256(encoded)
}

// ValidateToolSummaries checks bounded compact tool summaries (<= 8 KiB
// combined, valid UTF-8, non-empty name and status).
func ValidateToolSummaries(summaries []api.ThreadToolSummary) error {
	if len(summaries) == 0 {
		return nil
	}
	for i, s := range summaries {
		if strings.TrimSpace(s.Name) == "" || len(s.Name) > 128 || !utf8.ValidString(s.Name) {
			return fault.New(fault.InvalidInput, fmt.Sprintf("tool_summaries[%d].name is invalid", i))
		}
		if strings.TrimSpace(s.Status) == "" || len(s.Status) > 64 || !utf8.ValidString(s.Status) {
			return fault.New(fault.InvalidInput, fmt.Sprintf("tool_summaries[%d].status is invalid", i))
		}
		if len(s.Detail) > 512 || !utf8.ValidString(s.Detail) {
			return fault.New(fault.InvalidInput, fmt.Sprintf("tool_summaries[%d].detail exceeds bounds or is invalid UTF-8", i))
		}
		if s.DurationMS < 0 || s.Count < 0 {
			return fault.New(fault.InvalidInput, fmt.Sprintf("tool_summaries[%d] duration/count must be non-negative", i))
		}
	}
	encoded, err := json.Marshal(summaries)
	if err != nil {
		return fault.Wrap(fault.InvalidInput, "tool_summaries cannot be encoded", err)
	}
	if len(encoded) > MaxToolSummariesBytes {
		return fault.New(fault.InvalidInput, fmt.Sprintf("tool_summaries is %d bytes; at most %d are allowed", len(encoded), MaxToolSummariesBytes))
	}
	return nil
}

// BoundUTF8 truncates s cleanly on a UTF-8 rune boundary to at most maxBytes.
func BoundUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}
