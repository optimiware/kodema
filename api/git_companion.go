package api

import (
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
)

// GitRepository identifies a single enforcing worker's project binding on the
// authenticated companion channel. These are not public operation inputs.
type GitRepository struct {
	TenantID                 string `json:"tenant_id"`
	ProjectID                string `json:"project_id,omitempty"`
	ServiceID                string `json:"service_id"`
	BindingID                string `json:"binding_id,omitempty"`
	RepositoryBindingVersion uint64 `json:"repository_binding_version,omitempty"`
	ResourceID               string `json:"resource_id,omitempty"`
	Repository               string `json:"repository,omitempty"`
}

func (r GitRepository) Valid() bool {
	return validID(r.TenantID) && validID(r.ProjectID) && validID(r.ServiceID) &&
		validID(r.BindingID) && validVersion(r.RepositoryBindingVersion) && validRepositoryID(r.ResourceID) &&
		ValidRepositoryName(r.Repository) && r.Repository != "admin" &&
		!strings.HasPrefix(r.Repository, "admin/") && !strings.Contains(r.Repository, ".git/")
}

// GitObservationRequest is the live-only mode of POST /_kodema/ref-head.
// Only Control supplies Actor and Roles, from a fresh scoped principal read.
// An initial bind requests a target instead of supplying historical objects.
type GitObservationRequest struct {
	GitRepository
	GuardID           string   `json:"guard_id"`
	Actor             Actor    `json:"actor"`
	Roles             []string `json:"roles"`
	Ref               string   `json:"ref"`
	TargetRef         string   `json:"target_ref,omitempty"`
	BaseCommit        string   `json:"base_commit,omitempty"`
	CheckoutCommit    string   `json:"checkout_commit,omitempty"`
	RequireDescendant bool     `json:"require_descendant,omitempty"`
	FenceReceives     bool     `json:"fence_receives,omitempty"`
	// Explore only retains the selected branch tip. It reserves no writer.
	Explore bool `json:"explore,omitempty"`
	// Repair requires human write access on both refs. With FenceReceives
	// the worker must also confirm RecoveryRef is absent and creatable.
	Repair      bool   `json:"repair,omitempty"`
	RecoveryRef string `json:"recovery_ref,omitempty"`
	// AuthorizeOnly uses GuardID as a response nonce, never a durable hold.
	AuthorizeOnly bool `json:"authorize_only,omitempty"`
}

func validGuardID(s string) bool {
	_, err := hex.DecodeString(s)
	return len(s) == 32 && err == nil && strings.ToLower(s) == s
}

func (r GitObservationRequest) Valid() bool {
	if r.Repair && (r.Actor.Kind != "human" || r.RequireDescendant || r.TargetRef != "" || r.FenceReceives == r.AuthorizeOnly) ||
		r.RecoveryRef != "" && (!r.Repair || r.RecoveryRef == r.Ref ||
			!validGuardID(strings.TrimPrefix(r.RecoveryRef, "refs/heads/work/recovery.")) || !validWorkRef(r.RecoveryRef)) {
		return false
	}
	if !r.GitRepository.Valid() || !validGuardID(r.GuardID) || !r.Actor.valid() || r.Roles == nil ||
		!r.Explore && !validWorkRef(r.Ref) || r.TargetRef != "" && !validTargetRef(r.TargetRef) {
		return false
	}
	if r.Actor.Kind == "human" && len(r.Roles) == 0 || r.Actor.Kind == "execution" && len(r.Roles) != 0 {
		return false
	}
	for _, role := range r.Roles {
		if !validHumanRole(role) || role == "admin" && r.Actor.Kind != "human" {
			return false
		}
	}
	if r.Explore {
		return r.Actor.Kind == "human" && (validTargetRef(r.Ref) || validWorkRef(r.Ref)) &&
			r.BaseCommit == "" && r.CheckoutCommit == "" && r.TargetRef == "" &&
			!r.RequireDescendant && !r.FenceReceives && !r.Repair && !r.AuthorizeOnly
	}
	if r.AuthorizeOnly {
		return r.Repair && r.BaseCommit == "" && r.CheckoutCommit == ""
	}
	if r.BaseCommit == "" {
		return r.TargetRef != "" && r.CheckoutCommit == "" && !r.RequireDescendant
	}
	return validOID(r.BaseCommit) && validOID(r.CheckoutCommit) && len(r.BaseCommit) == len(r.CheckoutCommit)
}

// GitRepairAccessResult deliberately has no observation or retention fields.
type GitRepairAccessResult struct {
	GitObservationRequest
	Authorized bool `json:"authorized"`
}

func DecodeGitObservationRequest(raw []byte) (GitObservationRequest, error) {
	var r GitObservationRequest
	if err := decodeContinuity(raw, &r, "roles"); err != nil || !r.Valid() || !validObservedPins(raw, r) {
		return GitObservationRequest{}, invalid("invalid Git observation request")
	}
	return r, nil
}

func validObservedPins(raw []byte, q GitObservationRequest) bool {
	var members map[string]json.RawMessage
	return json.Unmarshal(raw, &members) == nil && (members["base_commit"] != nil) == (q.BaseCommit != "") &&
		(members["checkout_commit"] != nil) == (q.CheckoutCommit != "")
}

// GitObservationResult acknowledges durable protection of every requested
// object and the observed tips. Only a missing work ref may have Found=false.
type GitObservationResult struct {
	GitObservationRequest
	ObjectFormat string `json:"object_format"`
	Found        bool   `json:"found"`
	Commit       string `json:"commit,omitempty"`
	TargetCommit string `json:"target_commit,omitempty"`
	Retained     bool   `json:"retained"`
	Descendant   bool   `json:"descendant,omitempty"`
}

func (r GitObservationResult) Matches(q GitObservationRequest) bool {
	if !q.Valid() || q.AuthorizeOnly || r.AuthorizeOnly || r.GitRepository != q.GitRepository || r.GuardID != q.GuardID ||
		r.Actor != q.Actor || r.Roles == nil || !slices.Equal(r.Roles, q.Roles) ||
		r.Explore != q.Explore || r.Ref != q.Ref || r.TargetRef != q.TargetRef || r.CheckoutCommit != q.CheckoutCommit ||
		r.BaseCommit != q.BaseCommit || r.FenceReceives != q.FenceReceives ||
		r.Repair != q.Repair || r.RecoveryRef != q.RecoveryRef ||
		r.RequireDescendant != q.RequireDescendant || !r.Retained ||
		r.Descendant != q.RequireDescendant || r.Descendant && (!r.Found || r.Commit == q.CheckoutCommit) ||
		r.Found != (r.Commit != "") || (q.TargetRef != "") != (r.TargetCommit != "") {
		return false
	}
	for _, oid := range []string{r.BaseCommit, r.CheckoutCommit, r.Commit, r.TargetCommit} {
		if oid != "" && (!validOID(oid) || !(len(oid) == 40 && r.ObjectFormat == "sha1" || len(oid) == 64 && r.ObjectFormat == "sha256")) {
			return false
		}
	}
	return true
}

func DecodeGitObservationResult(raw []byte, q GitObservationRequest) (GitObservationResult, error) {
	var r GitObservationResult
	if err := decodeContinuity(raw, &r, "found", "retained", "roles"); err != nil || !r.Matches(q) || !validObservedPins(raw, q) {
		return GitObservationResult{}, invalid("invalid Git observation")
	}
	var members map[string]json.RawMessage
	if json.Unmarshal(raw, &members) != nil || !r.Found && members["commit"] != nil ||
		q.TargetRef == "" && members["target_commit"] != nil {
		return GitObservationResult{}, invalid("unexpected Git observation member")
	}
	return r, nil
}

const (
	GitFinishObservation = "finish"
	GitBeginScan         = "begin"
	GitApplyScan         = "apply"
	GitProtectLegacy     = "protect-legacy"
	MaxGitKeepRefs       = 4096
)

// GitKeepRequest is a scoped, one-shot retention scan or release of an
// observation guard. An explicit [] is required to release the last keep.
type GitKeepRequest struct {
	GitRepository
	Operation string    `json:"operation"`
	GuardID   string    `json:"guard_id"`
	Commits   *[]string `json:"commits,omitempty"`
	// Attempts can name a proposed object that never left quarantine.
	// They are never proof of publication or required checkout objects.
	Attempts []string `json:"attempts,omitempty"`
	// AddOnly protects available objects without pruning on ambiguous
	// historical ownership elsewhere on this tenant volume.
	AddOnly bool `json:"add_only,omitempty"`
}

func (r GitKeepRequest) Valid() bool {
	if !validGuardID(r.GuardID) {
		return false
	}
	// The pathless, tenant-local pass cannot address a repository, name
	// a desired set, authorize deletion, or return any object matches.
	if r.Operation == GitProtectLegacy {
		return r.GitRepository == (GitRepository{TenantID: r.TenantID, ServiceID: r.ServiceID}) &&
			validID(r.TenantID) && validID(r.ServiceID) && r.AddOnly && r.Commits == nil &&
			len(r.Attempts) > 0 && len(r.Attempts) <= MaxGitKeepRefs &&
			!slices.ContainsFunc(r.Attempts, func(oid string) bool { return !validOID(oid) })
	}
	if !r.GitRepository.Valid() {
		return false
	}
	switch r.Operation {
	case GitFinishObservation, GitBeginScan:
		return r.Commits == nil && len(r.Attempts) == 0 && !r.AddOnly
	case GitApplyScan:
		if r.Commits != nil && *r.Commits != nil && len(*r.Commits)+len(r.Attempts) <= MaxGitKeepRefs {
			for _, oid := range slices.Concat(*r.Commits, r.Attempts) {
				if !validOID(oid) {
					return false
				}
			}
			return true
		}
	}
	return false
}

func DecodeGitKeepRequest(raw []byte) (GitKeepRequest, error) {
	var r GitKeepRequest
	if err := decodeContinuity(raw, &r); err != nil || !r.Valid() {
		return GitKeepRequest{}, invalid("invalid Git retention request")
	}
	return r, nil
}

type GitKeepResult struct {
	GitRepository
	Operation string `json:"operation"`
	GuardID   string `json:"guard_id"`
}
