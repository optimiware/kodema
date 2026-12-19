package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
)

// Neither a local checkout nor a caller-supplied action name is evidence of
// admission. Match the mount against this workload's own execution, including
// the compiler's output mappings and the current, pre-staging action version.
type codingStep struct {
	ports                      Ports
	deps                       CommandDeps
	root, dir, origin, project string
	execution                  api.ExecutionInspectResult
	action                     api.ExecutionAction
	order                      *api.ExecutionWorkOrder
}

func loadCodingStep(ctx context.Context, ports Ports, deps CommandDeps, root, dir string) (*codingStep, error) {
	if ports.Client == nil {
		return nil, errors.New("coding requires an authenticated workload client")
	}
	env := resolveEnv(deps)
	raw, err := stepReadRegularFile(ports.Files, filepath.Join(root, "thread", "work_order.json"), api.MaxWorkOrderBytes+1)
	if err != nil {
		return nil, fmt.Errorf("read coding work order: %w", err)
	}
	var mounted api.ExecutionWorkOrder
	if len(raw) > api.MaxWorkOrderBytes || json.Unmarshal(raw, &mounted) != nil || mounted.Version != 2 || mounted.ThreadID != env("KODEMA_THREAD") {
		return nil, errors.New("missing, invalid or mismatched coding WorkOrder v2")
	}
	base, err := resolveStepGitBaseURL(deps)
	if err != nil {
		return nil, err
	}
	who, err := ports.Client.Invoke(ctx, api.Invocation{Operation: "principal.whoami", Request: api.Request{Input: json.RawMessage(`{}`)}})
	if err != nil {
		return nil, err
	}
	var principal api.PrincipalWhoamiResult
	if json.Unmarshal(who.Body, &principal) != nil || principal.ProjectID == "" || (principal.Kind != "workload" && principal.Kind != "execution") {
		return nil, errors.New("coding requires a project-scoped execution identity")
	}
	id := env("KODEMA_EXECUTION")
	inv, err := executionInvocation(id)
	if err != nil {
		return nil, err
	}
	res, err := ports.Client.Invoke(ctx, inv)
	if err != nil {
		return nil, fmt.Errorf("inspect coding execution: %w", err)
	}
	var ex api.ExecutionInspectResult
	if err := json.Unmarshal(res.Body, &ex); err != nil {
		return nil, fmt.Errorf("decode coding execution: %w", err)
	}
	if err := ex.Validate(); err != nil {
		return nil, fmt.Errorf("invalid coding execution: %w", err)
	}
	want, err := json.Marshal(ex.WorkOrder)
	got, mountErr := json.Marshal(mounted)
	if err != nil || mountErr != nil || !bytes.Equal(want, got) || ex.ExecutionID != id || ex.State != "running" || ex.CurrentAction < 0 || ex.CurrentAction >= len(ex.Actions) {
		return nil, errors.New("work order does not match running execution")
	}
	a := ex.Actions[ex.CurrentAction]
	if a.Name != env("KODEMA_ACTION") || a.State != "running" || a.Kind != "container" {
		return nil, errors.New("not the current running container action")
	}
	return &codingStep{ports: ports, deps: deps, root: root, dir: dir, origin: base + "/" + mounted.Repository, project: principal.ProjectID, execution: ex, action: a, order: ex.WorkOrder}, nil
}

func runCodingStep(ctx context.Context, ports Ports, deps CommandDeps, root, dir, op, from, option string) int {
	s, err := loadCodingStep(ctx, ports, deps, root, dir)
	if err != nil {
		return failure(ports.Err, err)
	}
	switch op {
	case "checkout":
		err = s.checkout(ctx, from)
	case "push-work":
		err = s.pushWork(ctx, option)
	case "merge":
		err = s.deliver(ctx, option)
	}
	if err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

func (s *codingStep) checkoutPin(from string) (string, error) {
	check := s.action.ChecksRevision
	for _, a := range s.execution.Actions[:s.action.Index] {
		if a.PublishesRevision == nil {
			continue
		}
		key := a.PublishesRevision.Commit
		if from != a.Name || a.State != "succeeded" || check != nil && check.From != a.Name+".outputs."+key {
			return "", errors.New("select the succeeded revision producer with --from")
		}
		oid := a.Outputs[key]
		data, err := stepReadRegularFile(s.ports.Files, filepath.Join(s.root, "outputs", a.Name, key), 65)
		if err != nil || string(data) != oid || !s.validOID(oid) {
			return "", errors.New("missing or mismatched producer commit output")
		}
		return oid, nil
	}
	if from != "" {
		return "", errors.New("--from must name an earlier revision producer")
	}
	return s.order.CheckoutCommit, nil
}

func (s *codingStep) validOID(oid string) bool {
	return len(oid) == len(s.order.BaseCommit) && strings.Trim(oid, "0") != "" && strings.ToLower(oid) == oid && validateStepCommit(oid) == nil
}

func (s *codingStep) git(ctx context.Context, args ...string) (string, error) {
	return runStepGit(ctx, s.deps, s.dir, append([]string{"--no-replace-objects", "-c", "core.hooksPath=/dev/null"}, args...)...)
}

func (s *codingStep) verifyOrigin(ctx context.Context) error {
	for _, args := range [][]string{{"remote", "get-url", "--all", "origin"}, {"remote", "get-url", "--push", "--all", "origin"}} {
		out, err := s.git(ctx, args...)
		if err != nil || out != s.origin+"\n" {
			return errors.New("coding repository origin does not match the admitted path")
		}
	}
	return nil
}

func (s *codingStep) cleanHead(ctx context.Context) (string, error) {
	if !isGitRepoRoot(ctx, s.deps, s.dir) {
		return "", errors.New("expected a coding repository root")
	}
	if err := s.verifyOrigin(ctx); err != nil {
		return "", err
	}
	head, err := s.git(ctx, "rev-parse", "--verify", "HEAD^{commit}")
	oid := strings.TrimSuffix(head, "\n")
	if err != nil || !s.validOID(oid) {
		return "", errors.New("invalid coding HEAD")
	}
	// A cached repository may disable mode checks. Losing the executable
	// bit changes what the next action runs even if the bytes are identical.
	status, err := s.git(ctx, "-c", "core.fileMode=true", "status", "--porcelain=v1", "--branch", "--untracked-files=all", "--ignored", "--ignore-submodules=none")
	if err != nil || status != "## HEAD (no branch)\n" {
		return "", errors.New("coding checkout must be detached and clean")
	}
	// status omits files marked assume-unchanged or skip-worktree. A cached
	// index with either flag cannot attest to the complete admitted tree.
	files, err := s.git(ctx, "ls-files", "-v", "-z")
	if err != nil {
		return "", err
	}
	for entry := range strings.SplitSeq(files, "\x00") {
		if entry != "" && !strings.HasPrefix(entry, "H ") {
			return "", errors.New("coding checkout has hidden or incomplete index entries")
		}
	}
	return oid, nil
}

func (s *codingStep) requireHead(ctx context.Context, oid string) error {
	got, err := s.cleanHead(ctx)
	if err != nil {
		return err
	}
	if got != oid {
		return fmt.Errorf("coding checkout HEAD differs from %s", oid)
	}
	return nil
}

func (s *codingStep) checkout(ctx context.Context, from string) error {
	oid, err := s.checkoutPin(from)
	if err != nil {
		return err
	}
	state, err := inspectStepGitDir(ctx, s.deps, s.dir, "coding checkout")
	if err != nil {
		return err
	}
	if state == stepDirEmpty {
		format := "sha1"
		if len(oid) == 64 {
			format = "sha256"
		}
		if _, err := runStepGit(ctx, s.deps, "", "init", "--object-format="+format, "--", s.dir); err != nil {
			return err
		}
		if _, err := s.git(ctx, "remote", "add", "origin", "--", s.origin); err != nil {
			return err
		}
		if err := s.verifyOrigin(ctx); err != nil {
			return err
		}
	} else if err := s.requireHead(ctx, oid); err != nil {
		return err
	}
	// Require the retained object from the bound remote even on a warm path.
	if _, err := s.git(ctx, "fetch", "--refetch", "--no-tags", "--no-recurse-submodules", "--", "origin", oid); err != nil {
		return fmt.Errorf("fetch retained commit %s: %w", oid, err)
	}
	if _, err := s.git(ctx, "checkout", "--detach", oid, "--"); err != nil {
		return err
	}
	return s.requireHead(ctx, oid)
}

func (s *codingStep) readKV(ctx context.Context, key string) ([]byte, error) {
	obj, err := client.KVGet(ctx, s.ports.Client, s.project, key)
	if err != nil {
		return nil, fmt.Errorf("read required coding reference: %w", err)
	}
	if obj.ProjectID != s.project || obj.Key != key || api.KVKeyPrefix+fmt.Sprintf("%x", sha256.Sum256(obj.Data)) != key {
		return nil, errors.New("coding reference scope or digest mismatch")
	}
	return obj.Data, nil
}

// Keep long text out of argv, environment values and the shared worktree.
// Only the admitted instruction is a task. Opaque handoff pointers are inert.
func (s *codingStep) writeContext(ctx context.Context) (string, error) {
	w := s.order
	if s.action.PublishesRevision == nil {
		return "", errors.New("coding harness requires the declared producer")
	}
	instruction := w.Instruction
	if instruction == "" {
		instruction = w.Description
	}
	type reference struct {
		Role string `json:"role"`
		Ref  string `json:"ref"`
		Text string `json:"text,omitempty"`
	}
	var refs []reference
	remaining := api.MaxWorkOrderBytes
	add := func(role, key string) error {
		if key == "" {
			return nil
		}
		r := reference{Role: role, Ref: key}
		if api.ValidKVKey(key) {
			data, err := s.readKV(ctx, key)
			if err != nil {
				return err
			}
			if len(data) > remaining || !utf8.Valid(data) {
				return errors.New("coding context references must be UTF-8 and total at most 256 KiB")
			}
			remaining -= len(data)
			r.Text = string(data)
		}
		refs = append(refs, r)
		return nil
	}
	if err := add("plan", w.PlanRef); err != nil {
		return "", err
	}
	if err := add("summary", w.SummaryRef); err != nil {
		return "", err
	}
	for _, key := range w.References {
		if err := add("reference", key); err != nil {
			return "", err
		}
	}
	data, err := json.Marshal(struct {
		Instruction   string                 `json:"instruction"`
		HandoffAnswer string                 `json:"handoff_answer,omitempty"`
		Feedback      []api.RevisionFeedback `json:"feedback_data,omitempty"`
		References    []reference            `json:"reference_data,omitempty"`
	}{instruction, w.HandoffAnswer, w.Feedback, refs})
	if err != nil {
		return "", err
	}
	if err := s.requireHead(ctx, w.CheckoutCommit); err != nil {
		return "", err
	}
	f, err := os.CreateTemp("", "kodema-context-*.json")
	if err != nil {
		return "", err
	}
	_, err = f.Write(data)
	if err = errors.Join(err, f.Close()); err != nil {
		os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// A checkpoint records the proposal, not Git evidence or a successful result.
// It must survive the container even if the receive response is lost.
func (s *codingStep) checkpoint(ctx context.Context, oid, old string) (string, error) {
	w := s.order
	attempt := api.WorkAttempt{ExecutionID: s.execution.ExecutionID, ActionID: s.action.ActionID, ExpectedActionVersion: s.action.Version}
	lease := api.VerifiedWorkPush{WorkAttempt: attempt, RepositoryBindingVersion: w.RepositoryBindingVersion, WorkRevision: w.WorkRevision, OldTip: old, CheckoutCommit: w.CheckoutCommit}
	if err := lease.Validate(); err != nil {
		return "", err
	}
	data, err := json.Marshal(struct {
		api.VerifiedWorkPush
		ThreadID  string `json:"thread_id"`
		Resource  string `json:"repository_resource_id"`
		WorkRef   string `json:"work_ref"`
		Candidate string `json:"candidate"`
	}{lease, w.ThreadID, w.RepositoryResourceID, w.WorkRef, oid})
	if err != nil {
		return "", err
	}
	result, err := client.KVPut(ctx, s.ports.Client, s.project, data, "application/json")
	if err != nil {
		return "", fmt.Errorf("checkpoint work attempt: %w", err)
	}
	if result.ProjectID != s.project || result.SizeBytes != int64(len(data)) || result.Key != api.KVKeyPrefix+fmt.Sprintf("%x", sha256.Sum256(data)) {
		return "", errors.New("work checkpoint scope or digest mismatch")
	}
	fmt.Fprintf(s.ports.Err, "kodema: work proposal %s\n", result.Key)
	return fmt.Sprintf("kodema.work=%s:%s:%d", attempt.ExecutionID, attempt.ActionID, attempt.ExpectedActionVersion), nil
}

func (s *codingStep) pushWork(ctx context.Context, summary string) error {
	w, m := s.order, s.action.PublishesRevision
	if w.Intent != api.IntentBuild || m == nil || summary != "" && m.Summary == "" {
		return errors.New("coding push requires a declared producer and mapped outputs")
	}
	oid, err := s.cleanHead(ctx)
	if err != nil {
		return err
	}
	old := w.WorkCommit
	if w.WorkRefUnborn {
		old = ""
	}
	if oid == w.CheckoutCommit {
		if oid != old || summary != "" {
			return errors.New("unchanged work requires a populated published tip and no summary")
		}
		out, err := s.git(ctx, "ls-remote", "--refs", "--", "origin", w.WorkRef)
		if err != nil || out != oid+"\t"+w.WorkRef+"\n" {
			return errors.New("unchanged work ref has drifted")
		}
	} else {
		if err := s.requireAncestor(ctx, w.CheckoutCommit, oid); err != nil {
			return err
		}
		if summary != "" {
			if _, err := s.readKV(ctx, summary); err != nil {
				return err
			}
		}
		locator, err := s.checkpoint(ctx, oid, old)
		if err != nil {
			return err
		}
		if err := s.push(ctx, oid, w.WorkRef, old, locator); err != nil {
			return err
		}
	}
	if summary != "" {
		if err := stepWriteOutput(s.ports.Files, s.root, s.action.Name, m.Summary, []byte(summary)); err != nil {
			return err
		}
	}
	return stepWriteOutput(s.ports.Files, s.root, s.action.Name, m.Commit, []byte(oid))
}

func (s *codingStep) deliver(ctx context.Context, decision string) error {
	w := s.order
	if w.Intent != api.IntentDelivery || w.ExpectedBase == "" {
		return errors.New("coding delivery requires an admitted target observation")
	}
	// Explicit flags were validated at parse time, including rejection of
	// empty values. Only an absent input may defer to implicit approval.
	if decision == "" {
		if admitted, supplied := s.execution.Inputs["decision_id"]; supplied {
			if err := validateStepDecisionID(admitted); err != nil {
				return errors.New("invalid admitted decision_id")
			}
			decision = admitted
		}
	}
	if err := s.requireHead(ctx, w.WorkCommit); err != nil {
		return err
	}
	option := ""
	if decision != "" {
		option = "kodema.decision_id=" + decision
	}
	if err := s.requireAncestor(ctx, w.ExpectedBase, w.WorkCommit); err != nil {
		return err
	}
	if err := s.push(ctx, w.WorkCommit, w.TargetRef, w.ExpectedBase, option); err != nil {
		return err
	}
	return stepWriteOutput(s.ports.Files, s.root, s.action.Name, "commit", []byte(w.WorkCommit))
}

func (s *codingStep) requireAncestor(ctx context.Context, ancestor, oid string) error {
	if _, err := s.git(ctx, "merge-base", "--is-ancestor", ancestor, oid); err != nil {
		return errors.New("candidate does not descend from the admitted commit")
	}
	return nil
}

func (s *codingStep) push(ctx context.Context, oid, ref, old, option string) error {
	if err := s.verifyOrigin(ctx); err != nil {
		return err
	}
	args := []string{"push", "--porcelain", "--no-follow-tags", "--recurse-submodules=no", "--force-with-lease=" + ref + ":" + old}
	if option != "" {
		args = append(args, "-o", option)
	}
	args = append(args, "--", "origin", oid+":"+ref)
	out, err := s.git(ctx, args...)
	if err != nil {
		return fmt.Errorf("push %s to %s failed or uncertain; do not repush: %w", oid, ref, err)
	}
	// Git exits zero for an up-to-date ref, even with a stale explicit lease.
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) >= 3 && fields[1] == oid+":"+ref && (fields[0] == " " && old != "" || fields[0] == "*" && old == "") {
			return nil
		}
	}
	return fmt.Errorf("no confirmed update of %s to %s; do not repush", ref, oid)
}
