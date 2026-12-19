package api

import (
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

// Turn lifecycle wire vocabulary.
//
// A turn is one disposable, read-only agent response rooted in a thread.
// Claim proofs (claim_token) are returned ONLY by turn.claim and are NEVER
// included in TurnView, room frames, logs, or public reads.

// Declared turn lifecycle states.
const (
	TurnStateQueued    = "queued"
	TurnStateRunning   = "running"
	TurnStateDone      = "done"
	TurnStateFailed    = "failed"
	TurnStateCancelled = "cancelled"
	TurnStateExpired   = "expired"
)

var validTurnStates = [...]string{
	TurnStateQueued,
	TurnStateRunning,
	TurnStateDone,
	TurnStateFailed,
	TurnStateCancelled,
	TurnStateExpired,
}

func validTurnState(state string) bool {
	for _, candidate := range validTurnStates {
		if state == candidate {
			return true
		}
	}
	return false
}

func validChatTurnMode(mode string) bool {
	return mode == "chat" || mode == "plan"
}

func validTurnSessionPolicy(policy string) bool {
	return policy == "reuse" || policy == "fresh"
}

// TurnPinnedContext carries immutable repository/ref/plan pointers pinned for
// a turn so reclaims observe identical inputs.
type TurnPinnedContext struct {
	*CodingRevision
	SummaryRef           string `json:"summary_ref,omitempty" schema:"kv_key"`
	RepositoryResourceID string `json:"repository_resource_id,omitempty"`
	Repository           string `json:"repository,omitempty"`
	WorkRef              string `json:"work_ref,omitempty"`
	WorkCommit           string `json:"work_commit,omitempty"`
	PlanRef              string `json:"plan_ref,omitempty"`
	PlanRevision         uint64 `json:"plan_revision,omitempty"`
}

// TurnControlDirectiveView is the latest server-authorized steer directive
// recorded on an active turn.
type TurnControlDirectiveView struct {
	Intent string    `json:"intent"`
	Body   string    `json:"body,omitempty"`
	Actor  string    `json:"actor"`
	Seq    uint64    `json:"seq"`
	At     time.Time `json:"at"`
}

// TurnResultView carries bounded, redacted summary metadata committed on
// successful turn completion.
type TurnResultView struct {
	PlanSelected  *bool               `json:"plan_selected,omitempty"`
	ReplyFrameID  string              `json:"reply_frame_id,omitempty"`
	PlanRef       string              `json:"plan_ref,omitempty"`
	PlanRevision  uint64              `json:"plan_revision,omitempty"`
	SessionID     string              `json:"session_id,omitempty"`
	DurationMS    int64               `json:"duration_ms,omitempty"`
	ToolCount     int                 `json:"tool_count,omitempty"`
	CommandCount  int                 `json:"command_count,omitempty"`
	ToolSummaries []ThreadToolSummary `json:"tool_summaries,omitempty"`
}

// TurnView is the public credential-free observation of one disposable turn.
type TurnView struct {
	TurnID           string                    `json:"turn_id"`
	ThreadID         string                    `json:"thread_id"`
	ServiceID        string                    `json:"service_id"`
	InvokedBy        string                    `json:"invoked_by"`
	FrameID          string                    `json:"frame_id"`
	AdmissionSeq     uint64                    `json:"admission_seq"`
	Mode             string                    `json:"mode"`
	SessionPolicy    string                    `json:"session_policy"`
	Prompt           string                    `json:"prompt,omitempty"`
	PinnedContext    *TurnPinnedContext        `json:"pinned_context,omitempty"`
	State            string                    `json:"state"`
	Version          uint64                    `json:"version" schema:"version"`
	Attempt          int                       `json:"attempt"`
	ClaimedAt        *time.Time                `json:"claimed_at,omitempty"`
	LeaseExpiresAt   *time.Time                `json:"lease_expires_at,omitempty"`
	Deadline         time.Time                 `json:"deadline"`
	ReplyFrameID     string                    `json:"reply_frame_id,omitempty"`
	ControlDirective *TurnControlDirectiveView `json:"control_directive,omitempty"`
	Result           *TurnResultView           `json:"result,omitempty"`
	FailureCode      string                    `json:"failure_code,omitempty"`
	FailureReason    string                    `json:"failure_reason,omitempty"`
	InputConfirmed   bool                      `json:"input_confirmed"`
	CreatedAt        time.Time                 `json:"created_at"`
	UpdatedAt        time.Time                 `json:"updated_at"`
	CompletedAt      *time.Time                `json:"completed_at,omitempty"`
}

// Validate checks a TurnView observation.
func (v TurnView) Validate() error {
	if !validID(v.TurnID) {
		return invalid("turn_id is invalid")
	}
	if !validID(v.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if !validID(v.ServiceID) {
		return invalid("service_id is invalid")
	}
	if !validID(v.InvokedBy) {
		return invalid("invoked_by is invalid")
	}
	if strings.TrimSpace(v.FrameID) == "" || len(v.FrameID) > ThreadMaxIDBytes {
		return invalid("frame_id is invalid")
	}
	if !validChatTurnMode(v.Mode) {
		return invalid("unknown turn mode %q", v.Mode)
	}
	if !validTurnSessionPolicy(v.SessionPolicy) {
		return invalid("unknown turn session_policy %q", v.SessionPolicy)
	}
	if !validTurnState(v.State) {
		return invalid("unknown turn state %q", v.State)
	}
	if v.Version == 0 {
		return invalid("turn version must be positive")
	}
	if v.Attempt < 0 {
		return invalid("turn attempt must be non-negative")
	}
	if v.Deadline.IsZero() || v.CreatedAt.IsZero() || v.UpdatedAt.IsZero() {
		return invalid("turn timestamps must be non-zero")
	}
	if v.PinnedContext != nil {
		if pin := v.PinnedContext.Pin(); pin != nil {
			if err := pin.Validate(); err != nil {
				return err
			}
		} else if v.PinnedContext.SummaryRef != "" {
			return invalid("unbound turn summary")
		}
	}
	if v.Result != nil && v.Result.PlanSelected != nil {
		if *v.Result.PlanSelected != (v.Result.PlanRevision != 0) || v.Result.PlanRevision > MaxSafeRevision || v.Result.PlanRef != "" && !ValidKVKey(v.Result.PlanRef) {
			return invalid("inconsistent plan selection result")
		}
	}
	return nil
}

// TurnListRequest is the turn.list input.
type TurnListRequest struct {
	ThreadID   string `json:"thread_id,omitempty" schema:"id"`
	ActiveOnly bool   `json:"active_only,omitempty"`
	Limit      int    `json:"limit,omitempty"`
}

// Validate checks turn.list inputs.
func (r TurnListRequest) Validate() error {
	if r.ThreadID != "" && !validID(r.ThreadID) {
		return invalid("thread_id is invalid")
	}
	if r.Limit < 0 || r.Limit > 100 {
		return invalid("limit must be between 0 and 100")
	}
	return nil
}

// TurnListResult is the turn.list result.
type TurnListResult struct {
	Turns []TurnView `json:"turns"`
}

// Validate checks the bounded turn list.
func (r TurnListResult) Validate() error {
	for _, t := range r.Turns {
		if err := t.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// TurnReadRequest is the turn.read input.
type TurnReadRequest struct {
	TurnID string `json:"turn_id,omitempty" schema:"id"`
}

// Validate checks the optional turn identity.
func (r TurnReadRequest) Validate() error {
	if r.TurnID != "" && !validID(r.TurnID) {
		return invalid("turn_id is invalid")
	}
	return nil
}

// TurnReadResult is the turn.read result.
type TurnReadResult struct {
	Turn TurnView `json:"turn"`
}

// Validate checks the read turn view.
func (r TurnReadResult) Validate() error {
	return r.Turn.Validate()
}

// TurnClaimContext is the complete legacy claim patch. The historical Go
// field remains assignable from *TurnPinnedContext, but the wire input
// cannot contain the server's coding pin or provenance.
type TurnClaimContext struct {
	RepositoryResourceID string `json:"repository_resource_id,omitempty"`
	Repository           string `json:"repository,omitempty"`
	WorkRef              string `json:"work_ref,omitempty"`
	WorkCommit           string `json:"work_commit,omitempty"`
	PlanRef              string `json:"plan_ref,omitempty"`
	PlanRevision         uint64 `json:"plan_revision,omitempty"`
}

// TurnClaimRequest is the turn.claim input.
type TurnClaimRequest struct {
	TurnID        string             `json:"turn_id,omitempty" schema:"id"`
	ClaimNonce    string             `json:"claim_nonce,omitempty"`
	PinnedContext *TurnPinnedContext `json:"pinned_context,omitempty" schema:"legacy_claim"`
}

func (r TurnClaimRequest) MarshalJSON() ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	type wire TurnClaimRequest
	return json.Marshal(wire(r))
}

func (r *TurnClaimRequest) UnmarshalJSON(data []byte) error {
	var wire struct {
		TurnID        string            `json:"turn_id"`
		ClaimNonce    string            `json:"claim_nonce"`
		PinnedContext *TurnClaimContext `json:"pinned_context"`
	}
	if err := decodeContinuity(data, &wire); err != nil {
		return err
	}
	*r = TurnClaimRequest{TurnID: wire.TurnID, ClaimNonce: wire.ClaimNonce}
	if p := wire.PinnedContext; p != nil {
		r.PinnedContext = &TurnPinnedContext{
			RepositoryResourceID: p.RepositoryResourceID, Repository: p.Repository, WorkRef: p.WorkRef,
			WorkCommit: p.WorkCommit, PlanRef: p.PlanRef, PlanRevision: p.PlanRevision,
		}
	}
	return nil
}

// Validate checks the optional turn identity and optional claim nonce.
func (r TurnClaimRequest) Validate() error {
	if r.TurnID != "" && !validID(r.TurnID) {
		return invalid("turn_id is invalid")
	}
	if r.ClaimNonce != "" && (len(strings.TrimSpace(r.ClaimNonce)) < 32 || len(r.ClaimNonce) > 256) {
		return invalid("claim_nonce must be between 32 and 256 characters")
	}
	if r.PinnedContext != nil && (r.PinnedContext.CodingRevision != nil || r.PinnedContext.SummaryRef != "") {
		return invalid("coding pins are read-only")
	}
	return nil
}

// TurnClaimResult is the turn.claim result. ClaimToken is the unguessable
// claim proof required for heartbeats, proxy calls, completion, and failure.
type TurnClaimResult struct {
	Turn       TurnView `json:"turn"`
	ClaimToken string   `json:"claim_token"`
}

// Validate checks the claimed turn view and non-empty claim proof.
func (r TurnClaimResult) Validate() error {
	if err := r.Turn.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(r.ClaimToken) == "" {
		return invalid("claim_token is empty")
	}
	return nil
}

// TurnHeartbeatRequest is the turn.heartbeat input.
type TurnHeartbeatRequest struct {
	TurnID     string `json:"turn_id,omitempty" schema:"id"`
	Attempt    int    `json:"attempt"`
	ClaimToken string `json:"claim_token"`
}

// Validate checks the fenced heartbeat request.
func (r TurnHeartbeatRequest) Validate() error {
	if r.TurnID != "" && !validID(r.TurnID) {
		return invalid("turn_id is invalid")
	}
	if r.Attempt <= 0 {
		return invalid("attempt must be positive")
	}
	if strings.TrimSpace(r.ClaimToken) == "" {
		return invalid("claim_token is required")
	}
	return nil
}

// TurnHeartbeatResult is the turn.heartbeat result.
type TurnHeartbeatResult struct {
	Turn TurnView `json:"turn"`
}

// Validate checks the updated turn observation.
func (r TurnHeartbeatResult) Validate() error {
	return r.Turn.Validate()
}

// TurnCompleteRequest is the turn.complete input.
type TurnCompleteRequest struct {
	TurnID               string              `json:"turn_id,omitempty" schema:"id"`
	Attempt              int                 `json:"attempt"`
	ClaimToken           string              `json:"claim_token"`
	Body                 string              `json:"body"`
	Refs                 []string            `json:"refs,omitempty"`
	ToolSummaries        []ThreadToolSummary `json:"tool_summaries,omitempty"`
	PlanRef              string              `json:"plan_ref,omitempty"`
	ExpectedPlanRevision *uint64             `json:"expected_plan_revision,omitempty" schema:"revision"`
	SessionID            string              `json:"session_id,omitempty"`
	DurationMS           int64               `json:"duration_ms,omitempty"`
	ToolCount            int                 `json:"tool_count,omitempty"`
	CommandCount         int                 `json:"command_count,omitempty"`
}

func (r *TurnCompleteRequest) UnmarshalJSON(data []byte) error {
	type wire TurnCompleteRequest
	return decodeContinuity(data, (*wire)(r))
}

// Validate checks the bounded completion request.
func (r TurnCompleteRequest) Validate() error {
	// A legacy reply may display a plan without selecting it. A selection
	// assertion always needs a durable plan and a non-exhausted CAS value.
	if r.ExpectedPlanRevision != nil {
		if _, _, ok := ParseKVRef(r.PlanRef); !ok || strings.TrimSpace(r.PlanRef) != r.PlanRef || *r.ExpectedPlanRevision >= MaxSafeRevision {
			return invalid("invalid plan selection")
		}
	}
	if r.TurnID != "" && !validID(r.TurnID) {
		return invalid("turn_id is invalid")
	}
	if r.Attempt <= 0 {
		return invalid("attempt must be positive")
	}
	if strings.TrimSpace(r.ClaimToken) == "" {
		return invalid("claim_token is required")
	}
	if strings.TrimSpace(r.Body) == "" {
		return invalid("turn reply body is empty")
	}
	if len(r.Body) > ThreadMaxBodyBytes || !utf8.ValidString(r.Body) {
		return invalid("turn reply body exceeds maximum length or is invalid UTF-8")
	}
	if err := validateThreadRefs(r.Refs); err != nil {
		return err
	}
	if len(r.ToolSummaries) > 0 {
		encoded, err := json.Marshal(r.ToolSummaries)
		if err != nil {
			return invalid("tool_summaries cannot be encoded")
		}
		if len(encoded) > 8<<10 {
			return invalid("tool_summaries exceeds 8 KiB")
		}
	}
	return nil
}

// TurnCompleteResult is the turn.complete result.
type TurnCompleteResult struct {
	Turn TurnView `json:"turn"`
}

// Validate checks the completed turn view.
func (r TurnCompleteResult) Validate() error {
	return r.Turn.Validate()
}

// TurnFailRequest is the turn.fail input.
type TurnFailRequest struct {
	TurnID     string `json:"turn_id,omitempty" schema:"id"`
	Attempt    int    `json:"attempt"`
	ClaimToken string `json:"claim_token"`
	Code       string `json:"code"`
	Reason     string `json:"reason,omitempty"`
	Retryable  bool   `json:"retryable,omitempty"`
}

// Validate checks the fenced failure request.
func (r TurnFailRequest) Validate() error {
	if r.TurnID != "" && !validID(r.TurnID) {
		return invalid("turn_id is invalid")
	}
	if r.Attempt <= 0 {
		return invalid("attempt must be positive")
	}
	if strings.TrimSpace(r.ClaimToken) == "" {
		return invalid("claim_token is required")
	}
	if strings.TrimSpace(r.Code) == "" || len(r.Code) > 128 {
		return invalid("code is required and must be at most 128 bytes")
	}
	if len(r.Reason) > 1024 || !utf8.ValidString(r.Reason) {
		return invalid("reason exceeds 1024 bytes or is invalid UTF-8")
	}
	return nil
}

// TurnFailResult is the turn.fail result.
type TurnFailResult struct {
	Turn TurnView `json:"turn"`
}

// Validate checks the failed/requeued turn view.
func (r TurnFailResult) Validate() error {
	return r.Turn.Validate()
}

// TurnCancelRequest is the turn.cancel input.
type TurnCancelRequest struct {
	TurnID string `json:"turn_id,omitempty" schema:"id"`
	Reason string `json:"reason,omitempty"`
}

// Validate checks the cancel request.
func (r TurnCancelRequest) Validate() error {
	if r.TurnID != "" && !validID(r.TurnID) {
		return invalid("turn_id is invalid")
	}
	if len(r.Reason) > 1024 || !utf8.ValidString(r.Reason) {
		return invalid("reason exceeds 1024 bytes or is invalid UTF-8")
	}
	return nil
}

// TurnCancelResult is the turn.cancel result.
type TurnCancelResult struct {
	Turn TurnView `json:"turn"`
}

// Validate checks the cancelled turn view.
func (r TurnCancelResult) Validate() error {
	return r.Turn.Validate()
}

// TurnControlRequest is the turn.control input for explicit targeted steer or
// pause directives.
type TurnControlRequest struct {
	TurnID string `json:"turn_id,omitempty" schema:"id"`
	Intent string `json:"intent"`
	Body   string `json:"body,omitempty"`
}

// Validate checks the targeted control directive.
func (r TurnControlRequest) Validate() error {
	if r.TurnID != "" && !validID(r.TurnID) {
		return invalid("turn_id is invalid")
	}
	intent := strings.ToLower(strings.TrimSpace(r.Intent))
	if intent != "steer" && intent != "pause" {
		return invalid("unknown turn control intent %q (allowed: steer, pause)", r.Intent)
	}
	if intent == "steer" && strings.TrimSpace(r.Body) == "" {
		return invalid("steer directive body is required")
	}
	if len(r.Body) > 4096 || !utf8.ValidString(r.Body) {
		return invalid("control directive body exceeds 4096 bytes or is invalid UTF-8")
	}
	return nil
}

// TurnControlResult is the turn.control result.
type TurnControlResult struct {
	Turn TurnView `json:"turn"`
}

// Validate checks the updated turn view.
func (r TurnControlResult) Validate() error {
	return r.Turn.Validate()
}
