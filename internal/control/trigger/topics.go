package trigger

import (
	"fmt"
	"strings"
	"time"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/fault"
)

// Declared thread topic kinds for trigger-attached rooms.
const (
	// TopicKindGitChange roots feature branch pushes and reviews of the same
	// change into one shared open thread until settlement/merge.
	TopicKindGitChange = "git.change"
	// TopicKindCIBranch roots default-branch CI failures into a quiet topic
	// scoped to (resource_id, canonical_ref, pipeline_id).
	TopicKindCIBranch = "ci.branch"
	// TopicKindSchedule roots scheduled job failures into a quiet topic scoped
	// to (resource_id, schedule_id, pipeline_id).
	TopicKindSchedule = "schedule"
)

// TopicKey uniquely identifies one open topic within a (tenant_id, project_id)
// scope, backed by the partial unique index threads_open_topic
// (tenant_id, project_id, topic_kind, topic_key) WHERE settled_at IS NULL.
//
// Keys are derived strictly from trusted resource IDs and canonical full refs
// (NEVER display names!) with unambiguous length-prefixed encoding to prevent
// separator collisions.
type TopicKey struct {
	Kind           string
	Key            string
	QuietOnSuccess bool
}

// Validate checks that both Kind and Key are non-empty and Kind is declared.
func (t TopicKey) Validate() error {
	switch t.Kind {
	case TopicKindGitChange, TopicKindCIBranch, TopicKindSchedule:
	default:
		return fault.New(fault.InvalidInput, fmt.Sprintf("unknown thread topic kind %q", t.Kind))
	}
	if strings.TrimSpace(t.Key) == "" {
		return fault.New(fault.InvalidInput, "thread topic key is empty")
	}
	return nil
}

// canonicalTopicKey joins non-empty trusted components with length-prefixed
// framing so no component value can ever collide with another tuple.
func canonicalTopicKey(parts ...string) string {
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteByte('|')
		}
		_, _ = fmt.Fprintf(&b, "%d:%s", len(part), part)
	}
	return b.String()
}

// IsDefaultBranchRef reports whether canonicalRef is a default/mainline branch
// (such as refs/heads/main or refs/heads/master, or an explicitly configured
// defaultRef).
func IsDefaultBranchRef(canonicalRef, defaultRef string) bool {
	ref := strings.TrimSpace(canonicalRef)
	if ref == "" {
		return false
	}
	if def := strings.TrimSpace(defaultRef); def != "" {
		return ref == def
	}
	return ref == "refs/heads/main" || ref == "refs/heads/master"
}

// PushTopicInput describes a verified Git push or review event used to derive
// a collision-safe thread topic.
type PushTopicInput struct {
	ResourceID   resource.ResourceID
	CanonicalRef string // full ref, e.g. "refs/heads/feat/auth"
	DefaultRef   string // optional repository default branch ref
	ForkIdentity string // optional trusted fork resource/repo ID for cross-fork PRs
	PipelineID   pipeline.PipelineID
}

// DerivePushTopic maps a verified Git push/change event onto its canonical
// thread topic.
//   - Feature branches (and cross-fork reviews) map to TopicKindGitChange so
//     pushes and reviews of the same change share one thread until settled;
//     reusing the same branch name after settlement opens a fresh thread cleanly
//     under the partial unique index WHERE settled_at IS NULL.
//   - Default-branch CI maps to TopicKindCIBranch (QuietOnSuccess: true),
//     preventing an eternal main chatroom or a visible thread per green tick.
func DerivePushTopic(in PushTopicInput) (TopicKey, error) {
	if _, err := resource.ParseResourceID(string(in.ResourceID)); err != nil {
		return TopicKey{}, fault.Wrap(fault.InvalidInput, "topic resource_id is invalid", err)
	}
	ref := strings.TrimSpace(in.CanonicalRef)
	if !strings.HasPrefix(ref, "refs/") || strings.ContainsAny(ref, " \t\r\n\x00") {
		return TopicKey{}, fault.New(fault.InvalidInput, fmt.Sprintf("topic ref %q must be a canonical full ref under refs/", in.CanonicalRef))
	}
	if IsDefaultBranchRef(ref, in.DefaultRef) {
		if strings.TrimSpace(string(in.PipelineID)) == "" {
			return TopicKey{}, fault.New(fault.InvalidInput, "default-branch CI topic requires pipeline_id")
		}
		return TopicKey{
			Kind:           TopicKindCIBranch,
			Key:            canonicalTopicKey("res", string(in.ResourceID), "ref", ref, "pipe", string(in.PipelineID)),
			QuietOnSuccess: true,
		}, nil
	}
	fork := strings.TrimSpace(in.ForkIdentity)
	if fork != "" {
		return TopicKey{
			Kind:           TopicKindGitChange,
			Key:            canonicalTopicKey("res", string(in.ResourceID), "fork", fork, "ref", ref),
			QuietOnSuccess: false,
		}, nil
	}
	return TopicKey{
		Kind:           TopicKindGitChange,
		Key:            canonicalTopicKey("res", string(in.ResourceID), "ref", ref),
		QuietOnSuccess: false,
	}, nil
}

// ScheduleTopicInput describes a scheduled job trigger event. Note: Kodema
// currently ships no built-in cron scheduler; this mapper defines and tests the
// exact topic contract for future scheduler integrations.
type ScheduleTopicInput struct {
	ResourceID resource.ResourceID // optional resource scope (may be empty for repo-free schedules)
	ScheduleID string
	PipelineID pipeline.PipelineID
}

// DeriveScheduleTopic maps a scheduled job onto a quiet topic scoped to
// (resource_id, schedule_id, pipeline_id).
func DeriveScheduleTopic(in ScheduleTopicInput) (TopicKey, error) {
	sched := strings.TrimSpace(in.ScheduleID)
	if sched == "" {
		return TopicKey{}, fault.New(fault.InvalidInput, "schedule topic requires schedule_id")
	}
	if strings.TrimSpace(string(in.PipelineID)) == "" {
		return TopicKey{}, fault.New(fault.InvalidInput, "schedule topic requires pipeline_id")
	}
	return TopicKey{
		Kind:           TopicKindSchedule,
		Key:            canonicalTopicKey("res", string(in.ResourceID), "sched", sched, "pipe", string(in.PipelineID)),
		QuietOnSuccess: true,
	}, nil
}

// ShouldOpenVisibleTopicThread reports whether a quiet topic (default-branch CI
// or scheduled job) should materialize a visible thread: only on failure or
// human intervention, never on an ordinary green tick.
func ShouldOpenVisibleTopicThread(topic TopicKey, outcomeSucceeded bool, requiresIntervention bool) bool {
	if !topic.QuietOnSuccess {
		return true
	}
	return !outcomeSucceeded || requiresIntervention
}

// ShouldSettleTopicOnOutcome reports whether a causally ordered green/merge
// outcome may settle an existing open topic thread. Delayed older events whose
// timestamp precedes the thread's latest substantive activity or opening time
// MUST NEVER settle newer work!
func ShouldSettleTopicOnOutcome(threadLastActivityAt time.Time, eventOccurredAt time.Time, outcomeSucceeded bool) bool {
	if !outcomeSucceeded {
		return false
	}
	if eventOccurredAt.IsZero() {
		return false
	}
	if !threadLastActivityAt.IsZero() && !eventOccurredAt.After(threadLastActivityAt) {
		return false
	}
	return true
}
