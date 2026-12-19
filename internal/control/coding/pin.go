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
	MaxRevision = api.MaxSafeRevision
	Producer    = "producer"
	Adoption    = "adoption"
)

type Actor = api.Actor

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

var oid = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)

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
	return revision <= MaxRevision && (ref == "" || api.ValidKVKey(ref))
}

// CodingPin detaches the public projection from the relational binding.
func (p Pin) CodingPin() *api.CodingPin {
	if p.BaseCommit == "" {
		return nil
	}
	rev := api.CodingRevision{
		RepositoryBindingVersion: p.RepositoryBindingVersion, TargetRef: p.TargetRef,
		BaseCommit: p.BaseCommit, WorkRevision: p.WorkRevision, CheckoutCommit: p.CheckoutCommit(),
		WorkRefUnborn: p.WorkRefUnborn, WorkOrigin: p.WorkOrigin,
		WorkExecutionID: p.WorkExecutionID, WorkActionName: p.WorkActionName,
	}
	rev.WorkActor, rev.WorkAt = p.WorkActor, p.WorkAt
	return &api.CodingPin{
		CodingRevision: *rev.Clone(), RepositoryResourceID: p.RepositoryResourceID, Repository: p.Repository,
		WorkRef: p.WorkRef, WorkCommit: p.WorkCommit, SummaryRef: p.SummaryRef,
		PlanRef: p.PlanRef, PlanRevision: p.PlanRevision,
	}
}

// Plan selection can change while a question is outstanding. The work tuple,
// including a rotation to an unborn ref at the same revision, cannot.
func SameWork(a, b *api.CodingPin) bool {
	if a == nil || b == nil || a.Validate() != nil || b.Validate() != nil {
		return false
	}
	return a.RepositoryResourceID == b.RepositoryResourceID && a.RepositoryBindingVersion == b.RepositoryBindingVersion &&
		a.Repository == b.Repository && a.TargetRef == b.TargetRef && a.BaseCommit == b.BaseCommit &&
		a.WorkRef == b.WorkRef && a.WorkRefUnborn == b.WorkRefUnborn && a.WorkCommit == b.WorkCommit &&
		a.WorkRevision == b.WorkRevision
}

// FromPin restores public facts only. Neither identity nor the private
// binding fingerprint can come from an execution or a turn.
func FromPin(w api.CodingPin) Pin {
	return Pin{
		RepositoryResourceID: w.RepositoryResourceID, RepositoryBindingVersion: w.RepositoryBindingVersion,
		Repository: w.Repository, TargetRef: w.TargetRef, BaseCommit: w.BaseCommit,
		WorkRef: w.WorkRef, WorkRefUnborn: w.WorkRefUnborn, WorkRevision: w.WorkRevision,
		WorkCommit: w.WorkCommit, WorkOrigin: w.WorkOrigin, WorkAt: w.WorkAt,
		WorkActor: w.WorkActor, WorkExecutionID: w.WorkExecutionID, WorkActionName: w.WorkActionName,
		PlanRef: w.PlanRef, PlanRevision: w.PlanRevision, SummaryRef: w.SummaryRef,
	}
}

func (p Pin) ValidFor(threadID string) bool {
	return p.CodingPin().ValidFor(threadID)
}
