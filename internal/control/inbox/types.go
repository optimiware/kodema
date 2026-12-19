// Package inbox declares the scoped role-inbox query and its stable page.
//
// The inbox is a query over active request actions, waiting tasks and failed
// open tasks, filtered by the caller's current roles and scope. It is not an
// independently mutable request entity: authoritative state lives on the
// execution/action and task rows, so a stale event can never strand or
// resurrect an item.
package inbox

import (
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/id"
)

// Kind names one inbox item category.
type Kind string

const (
	// KindRequest is an active request action assigned to the caller.
	KindRequest Kind = "request"
	// KindWaitingThread is a waiting task assigned to the caller.
	KindWaitingThread Kind = "waiting_thread"
	// KindFailedThread is a failed open task shown to authorized operators.
	KindFailedThread Kind = "failed_thread"
	// KindTurn is a claimable disposable agent turn offered strictly to its assigned service.
	KindTurn Kind = "turn"
)

var kinds = [...]Kind{KindRequest, KindWaitingThread, KindFailedThread, KindTurn}

// Kinds returns every inbox kind in declaration order.
func Kinds() []Kind {
	return append([]Kind(nil), kinds[:]...)
}

// Valid reports whether the kind is one of the declared kinds.
func (kind Kind) Valid() bool {
	for _, candidate := range kinds {
		if kind == candidate {
			return true
		}
	}
	return false
}

// Query is one scoped inbox request. Limit is the requested page size; Cursor
// is the opaque stable continuation returned by the previous page.
type Query struct {
	Scope     tenancy.Scope      `json:"scope"`
	Principal identity.Principal `json:"principal"`
	Kinds     []Kind             `json:"kinds,omitempty"`
	Cursor    string             `json:"cursor,omitempty"`
	Limit     int                `json:"limit"`
}

// Item is one active inbox entry with its authoritative version.
//
// A request item is self-sufficient like a waiting_thread item: it carries the
// immutable resolved subject, the declared response output names and the
// action deadline (At). A waiting task carries everything the exact
// outstanding assignee needs to answer without a second read: the question
// identity, body and durable references, and the task lifecycle version.
// Version stays the QUESTION version (the value a reply names as its expected
// question version); LifecycleVersion is the task lifecycle version the reply
// names as its expected task version. Waiting-task and failed-task items leave
// the request fields empty; a failed-task item's Version is already its
// lifecycle version.
type Item struct {
	ReviewPin        *api.CodingPin      `json:"-"`
	Kind             Kind                `json:"kind"`
	ThreadID         id.ThreadID         `json:"thread_id,omitempty"`
	ExecutionID      id.ExecutionID      `json:"execution_id,omitempty"`
	ActionID         id.ActionID         `json:"action_id,omitempty"`
	Assignment       request.Assignment  `json:"assignment"`
	Subject          *definition.Subject `json:"subject,omitempty"`
	Outputs          []id.OutputKey      `json:"outputs,omitempty"`
	Stale            bool                `json:"stale,omitempty"`
	CurrentRefCommit string              `json:"current_ref_commit,omitempty"`
	StaleReason      string              `json:"stale_reason,omitempty"`
	QuestionID       thread.QuestionID   `json:"question_id,omitempty"`
	Question         string              `json:"question,omitempty"`
	References       []string            `json:"references,omitempty"`
	TurnID           string              `json:"turn_id,omitempty"`
	TurnMode         string              `json:"turn_mode,omitempty"`
	TurnAttempt      int                 `json:"turn_attempt,omitempty"`
	TurnLeaseExpired bool                `json:"turn_lease_expired,omitempty"`
	Version          uint64              `json:"version"`
	LifecycleVersion uint64              `json:"lifecycle_version,omitempty"`
	At               time.Time           `json:"at"`
}

// Page is one stable inbox page.
type Page struct {
	Items      []Item `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}
