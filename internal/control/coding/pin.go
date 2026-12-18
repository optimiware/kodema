// Package coding defines Control's relational coding facts. A pin records
// observations, never credentials, authorization, or evidence of Git success.
package coding

import (
	"regexp"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/id"
)

const (
	MaxRevision = 1<<53 - 1
	Producer    = "producer"
	Adoption    = "adoption"
	workPrefix  = "refs/heads/work/"
)

type Actor struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// Pin is shared by thread and turn reads. Legacy repository, topic, plan and
// summary columns survive upgrades but do not imply a binding or a candidate.
type Pin struct {
	// Only a relational thread read can supply these. A wire pin or a
	// historical WorkOrder alone must never select the enforcing service.
	RepositoryBindingID     string   `json:"-"`
	RepositoryBindingSHA256 [32]byte `json:"-"`

	RepositoryResourceID     string     `json:"repository_resource_id,omitempty"`
	RepositoryBindingVersion uint64     `json:"repository_binding_version,omitempty"`
	Repository               string     `json:"repository,omitempty"`
	TargetRef                string     `json:"target_ref,omitempty"`
	BaseCommit               string     `json:"base_commit,omitempty"`
	WorkRef                  string     `json:"work_ref,omitempty"`
	WorkRefUnborn            bool       `json:"work_ref_unborn,omitempty"`
	WorkRevision             uint64     `json:"work_revision,omitempty"`
	WorkCommit               string     `json:"work_commit,omitempty"`
	WorkOrigin               string     `json:"work_origin,omitempty"`
	WorkActor                *Actor     `json:"work_actor,omitempty"`
	WorkAt                   *time.Time `json:"work_at,omitempty"`
	WorkExecutionID          string     `json:"work_execution_id,omitempty"`
	WorkActionName           string     `json:"work_action_name,omitempty"`
	PlanRef                  string     `json:"plan_ref,omitempty"`
	PlanRevision             uint64     `json:"plan_revision,omitempty"`
	SummaryRef               string     `json:"summary_ref,omitempty"`
}

func (p Pin) CheckoutCommit() string {
	if p.BaseCommit == "" {
		return ""
	}
	if p.WorkRevision == 0 {
		return p.BaseCommit
	}
	return p.WorkCommit
}

var (
	oid      = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)
	kv       = regexp.MustCompile(`^kv:sha256:[0-9a-f]{64}$`)
	recovery = regexp.MustCompile(`^refs/heads/work/recovery\.[0-9a-f]{32}$`)
)

func ValidOID(value string) bool {
	return oid.MatchString(value) && strings.Trim(value, "0") != ""
}

func ValidTarget(ref string) bool {
	branch, ok := strings.CutPrefix(ref, "refs/heads/")
	return ok && api.ValidBranchName(branch) && branch != "HEAD" &&
		branch != "work" && !strings.HasPrefix(branch, "work/") &&
		branch != "internal" && !strings.HasPrefix(branch, "internal/")
}

func ValidRepository(path string) bool {
	return api.ValidRepositoryName(path) && path != "admin" &&
		!strings.HasPrefix(path, "admin/") && !strings.Contains(path, ".git/")
}

func ValidResourceID(resource string) bool {
	return id.Valid(resource) && resource != "admin" && resource != "git-admin"
}

func ValidPlan(ref string, revision uint64) bool {
	return revision <= MaxRevision && (ref == "" || kv.MatchString(ref))
}

// ValidFor checks the complete bound shape, not the live binding, grants,
// object type or ancestry. An unborn recovery ref may retain a publication.
func (p Pin) ValidFor(threadID string) bool {
	if !id.Valid(threadID) || !ValidResourceID(p.RepositoryResourceID) ||
		p.RepositoryBindingVersion == 0 || p.RepositoryBindingVersion > MaxRevision ||
		!ValidRepository(p.Repository) || !ValidTarget(p.TargetRef) || !ValidOID(p.BaseCommit) ||
		p.WorkRevision > MaxRevision || !ValidPlan(p.PlanRef, p.PlanRevision) {
		return false
	}
	if !recovery.MatchString(p.WorkRef) &&
		(p.WorkRef != workPrefix+threadID || len("work/"+threadID) > 128 || (p.WorkRevision > 0 && p.WorkRefUnborn)) {
		return false
	}
	if p.WorkRevision == 0 {
		return p.WorkRefUnborn && p.WorkCommit == "" && p.WorkOrigin == "" && p.WorkActor == nil &&
			p.WorkAt == nil && p.WorkExecutionID == "" && p.WorkActionName == "" && p.SummaryRef == ""
	}
	if !ValidOID(p.WorkCommit) || len(p.WorkCommit) != len(p.BaseCommit) ||
		p.WorkAt == nil || p.WorkAt.IsZero() || p.WorkActor == nil || !id.Valid(p.WorkActor.ID) {
		return false
	}
	switch p.WorkOrigin {
	case Adoption:
		return p.WorkActor.Kind == "human" && p.WorkExecutionID == "" && p.WorkActionName == "" && p.SummaryRef == ""
	case Producer:
		_, err := id.ParseActionName(p.WorkActionName)
		return err == nil && id.Valid(p.WorkExecutionID) && (p.SummaryRef == "" || kv.MatchString(p.SummaryRef)) &&
			(p.WorkActor.Kind == "service" || (p.WorkActor.Kind == "execution" && p.WorkActor.ID == p.WorkExecutionID))
	}
	return false
}
