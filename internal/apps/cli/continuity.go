package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
)

// Keep omission distinct from assertions of no publication, revision zero,
// and the empty reference list on a replacement.
type admissionFlags struct {
	api.ThreadRunOptions
	commit, revision        string
	stdin, clearRefs, watch bool
}

func (a *admissionFlags) bind(s *argSpec) {
	s.stringFlag(&a.Intent, "--intent")
	s.stringFlag(&a.Instruction, "--instruction")
	s.boolFlag(&a.stdin, "--stdin")
	s.listFlag(&a.References, "--reference", "--ref")
	s.boolFlag(&a.clearRefs, "--clear-references")
	s.stringFlag(&a.RepositoryResourceID, "--repository-resource-id")
	s.stringFlag(&a.TargetRef, "--target-ref")
	s.stringFlag(&a.AgentServiceID, "--agent-service-id", "--service")
	s.stringFlag(&a.commit, "--expected-work-commit", "--expected-candidate")
	s.stringFlag(&a.revision, "--expected-work-revision", "--expected-revision")
	s.boolFlag(&a.watch, "--watch")
}

func tipValue(s string) string {
	if s == "none" {
		return ""
	}
	return s
}

func (a *admissionFlags) resolve(seen map[string]bool, in io.Reader) error {
	if a.stdin {
		if seen["--instruction"] || in == nil {
			return fmt.Errorf("--stdin requires standard input and cannot accompany --instruction")
		}
		data, err := io.ReadAll(io.LimitReader(in, api.ThreadMaxBodyBytes+1))
		if err != nil {
			return err
		}
		a.Instruction = string(data)
	}
	if (a.stdin || seen["--instruction"]) && strings.TrimSpace(a.Instruction) == "" {
		return fmt.Errorf("instruction must not be blank")
	}
	if a.clearRefs {
		if len(a.References) > 0 {
			return fmt.Errorf("--clear-references conflicts with --reference")
		}
		a.References = []string{}
	}
	if seen["--expected-work-commit"] {
		v := tipValue(a.commit)
		a.ExpectedWorkCommit = &v
	}
	if seen["--expected-work-revision"] {
		v, err := strconv.ParseUint(a.revision, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid --expected-work-revision")
		}
		a.ExpectedWorkRevision = &v
	}
	if seen["--intent"] && a.Intent == "" ||
		seen["--agent-service-id"] && a.AgentServiceID == "" ||
		seen["--repository-resource-id"] && a.RepositoryResourceID == "" ||
		seen["--target-ref"] && a.TargetRef == "" {
		return fmt.Errorf("empty admission selector")
	}
	if (a.Intent != "" || a.ExpectedWorkCommit != nil || a.ExpectedWorkRevision != nil) && (seen["--input-from-output"] || seen["--expected-base-from-ref"]) {
		return fmt.Errorf("coding runs use thread bindings; --input-from-output and --expected-base-from-ref are generic only")
	}
	return nil
}

// Inspect only the lifecycle target to distinguish coding continuations from
// generic readers on a bound thread. Its admission pin may predate publication;
// the guard must come from thread.read, never from this WorkOrder.
func codingRestart(ctx context.Context, ports Ports, t api.ThreadReadResult) (bool, error) {
	target := t.CurrentExecution
	if t.WriterExecutionID != "" {
		target = t.WriterExecutionID
	}
	for target != "" {
		ex, err := fetchExecutionInspect(ctx, ports, target)
		if err != nil {
			return false, err
		}
		if ex.ExecutionID != target || ex.ThreadID != t.ThreadID || ex.effectiveState() == "" {
			return false, fmt.Errorf("cannot identify interrupted execution %q", target)
		}
		if target != t.CurrentExecution && isActionTerminal(ex.effectiveState()) {
			target = t.CurrentExecution
			continue
		}
		return ex.WorkOrder != nil && ex.WorkOrder.Intent != "", nil
	}
	return false, nil
}

// Fill only missing comparisons; an explicit lifecycle allows exact replay
// without refreshing either guard.
func (a *admissionFlags) guard(t api.ThreadReadResult) {
	if a.ExpectedWorkCommit == nil {
		a.ExpectedWorkCommit = &t.WorkCommit
	}
	if a.ExpectedWorkRevision == nil {
		var rev uint64
		if t.CodingRevision != nil {
			rev = t.WorkRevision
		}
		a.ExpectedWorkRevision = &rev
	}
}

func watchAdmission(ctx context.Context, config Config, ports Ports, deps CommandDeps, result api.Result, format OutputFormat, threadID string) int {
	// The first record is the committed receipt, even if the first poll fails.
	receipt := struct {
		ThreadID string `json:"thread_id"`
		api.ThreadRestartResult
	}{ThreadID: threadID}
	if json.Unmarshal(result.Body, &receipt) != nil || receipt.ExecutionID == "" || receipt.ThreadID == "" {
		return failure(ports.Err, fmt.Errorf("admission succeeded but returned incomplete identifiers; inspect the thread before resubmitting"))
	}
	var err error
	if format == OutputJSON {
		err = json.NewEncoder(ports.Out).Encode(receipt)
	} else {
		_, err = fmt.Fprintf(ports.Out, "thread_id\t%s\nexecution_id\t%s\nlifecycle_version\t%d\n", receipt.ThreadID, receipt.ExecutionID, receipt.LifecycleVersion)
		if err == nil && receipt.SupersededExecution != "" {
			_, err = fmt.Fprintf(ports.Out, "superseded_execution\t%s\n", receipt.SupersededExecution)
		}
	}
	if err != nil {
		return failure(ports.Err, fmt.Errorf("admitted thread %s execution %s; cannot print receipt: %w", receipt.ThreadID, receipt.ExecutionID, err))
	}
	status := runWatch(ctx, config, []string{receipt.ExecutionID, "--output", string(format), "--until", "request"}, ports, deps)
	if status != ExitSuccess {
		fmt.Fprintf(ports.Err, "watch failed after admission of thread %s execution %s; use 'kodema watch %s' instead of resubmitting\n", receipt.ThreadID, receipt.ExecutionID, receipt.ExecutionID)
	}
	return status
}

func continuityHint(err error) string {
	e, ok := errors.AsType[*api.Error](err)
	if !ok || e.Details == nil {
		return ""
	}
	d := e.Details
	var hint string
	switch d.Reason {
	case "missing_defaults":
		hint = "supply --pipeline <id> or ask an admin to set project coding-defaults"
	case "writer_active":
		hint = "wait for writer " + d.WriterExecutionID + "; only thread restart explicitly supersedes work"
	case "stale_candidate":
		hint = "inspect thread show and review the new candidate; --allow-stale cannot approve it"
	case "target_moved":
		hint = "review the moved target " + d.CurrentRefCommit + "; --allow-stale acknowledges target movement only"
	case "work_ref_mismatch":
		hint = "inspect the unpublished Git change before thread adopt-revision or reset-revision on a stopped, bound thread"
		if d.ObservedWorkCommit != nil && *d.ObservedWorkCommit == "" {
			hint = "work ref absent; inspect thread show and use reset-revision --observed-work-commit none only after confirming deletion"
		}
	case "stale_observation":
		hint = "inspect Git again before a new repair decision"
	default:
		hint = "inspect thread show before resubmitting"
	}
	details, _ := json.Marshal(d)
	return fmt.Sprintf("%s: %s. Use a new key for changed intent or guards.", details, hint)
}

func admissionFailure(out io.Writer, err error, envelope api.Request, options api.ThreadRunOptions) int {
	if envelope.ExpectedVersion != nil {
		fmt.Fprintf(out, "--expected-version %d ", *envelope.ExpectedVersion)
	}
	if options.ExpectedWorkCommit != nil {
		commit := *options.ExpectedWorkCommit
		if commit == "" {
			commit = "none"
		}
		fmt.Fprintf(out, "--expected-work-commit %s ", commit)
	}
	if options.ExpectedWorkRevision != nil {
		fmt.Fprintf(out, "--expected-work-revision %d ", *options.ExpectedWorkRevision)
	}
	fmt.Fprintf(out, "--idempotency-key %s; for uncertain delivery retry only the identical request and key\n", envelope.IdempotencyKey)
	return failure(out, err)
}

func renderRevision(out io.Writer, r *api.CodingPin) {
	if r == nil {
		return
	}
	fmt.Fprintf(out, "repository\t%s\nrepository_resource_id\t%s\nrepository_binding_version\t%d\n", r.Repository, r.RepositoryResourceID, r.RepositoryBindingVersion)
	fmt.Fprintf(out, "target_ref\t%s\nbase_commit\t%s\nwork_ref\t%s\nwork_ref_unborn\t%t\n", r.TargetRef, r.BaseCommit, r.WorkRef, r.WorkRefUnborn)
	fmt.Fprintf(out, "work_revision\t%d\nwork_commit\t%s\ncheckout_commit\t%s\nsummary_ref\t%s\n", r.WorkRevision, orDash(r.WorkCommit), r.CheckoutCommit, orDash(r.SummaryRef))
	if r.WorkActor != nil {
		fmt.Fprintf(out, "provenance\t%s %s/%s execution=%s action=%s at=%v\n", r.WorkOrigin, r.WorkActor.Kind, r.WorkActor.ID, orDash(r.WorkExecutionID), orDash(r.WorkActionName), r.WorkAt)
	}
}

func renderCodingThread(out io.Writer, t api.ThreadReadResult) {
	renderRevision(out, t.Pin())
	if t.CodingRevision != nil || t.WriterExecutionID != "" {
		fmt.Fprintf(out, "writer_execution_id\t%s\n", orDash(t.WriterExecutionID))
	}
	for _, c := range t.Checks {
		fmt.Fprintf(out, "%s\t%s current=%t revision=%d candidate=%s %s/%s", c.Kind, c.Status, c.Current, c.WorkRevision, c.WorkCommit, c.ExecutionID, c.ActionName)
		if c.StaleReason != "" {
			fmt.Fprintf(out, " stale=%s", c.StaleReason)
		}
		if c.TargetRef != "" {
			fmt.Fprintf(out, " target=%s expected_base=%s", c.TargetRef, c.ExpectedBase)
		}
		if c.ReviewedCandidate != "" || c.AppliedCandidate != "" {
			fmt.Fprintf(out, " reviewed=%s applied=%s", c.ReviewedCandidate, c.AppliedCandidate)
		}
		fmt.Fprintln(out)
	}
}

func runRevisionRepair(ctx context.Context, config Config, cmd string, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", cmd})
	}
	var req api.RevisionRepairRequest
	var version, binding, rev, key, output string
	s := newArgSpec()
	s.stringFlag(&version, "--expected-version")
	s.stringFlag(&binding, "--repository-binding-version")
	s.stringFlag(&req.RepositoryResourceID, "--repository-resource-id")
	s.stringFlag(&req.WorkRef, "--work-ref")
	s.stringFlag(&rev, "--expected-work-revision", "--expected-revision")
	s.stringFlag(&req.ExpectedWorkCommit, "--expected-work-commit", "--expected-candidate")
	s.stringFlag(&req.ObservedWorkCommit, "--observed-work-commit")
	s.stringFlag(&req.Reason, "--reason")
	s.stringFlag(&key, "--idempotency-key")
	s.stringFlag(&output, "--output")
	pos, seen, err := s.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(pos) != 1 || pos[0] == "" || !seen["--expected-work-commit"] || !seen["--observed-work-commit"] {
		return usage(ports.Err, "supply thread ID, recorded and observed commits (none for absence) and all guards; see --help")
	}
	req.ThreadID = pos[0]
	req.ExpectedWorkCommit = tipValue(req.ExpectedWorkCommit)
	req.ObservedWorkCommit = tipValue(req.ObservedWorkCommit)
	v, err := parsePositiveVersion(version, "--expected-version")
	if err != nil || v == nil || *v > api.MaxSafeRevision {
		return usage(ports.Err, "--expected-version is required and must be positive")
	}
	req.RepositoryBindingVersion, err = strconv.ParseUint(binding, 10, 64)
	if err != nil {
		return usage(ports.Err, "invalid --repository-binding-version")
	}
	req.ExpectedWorkRevision, err = strconv.ParseUint(rev, 10, 64)
	if err != nil {
		return usage(ports.Err, "invalid --expected-work-revision")
	}
	op, repair := api.OperationAdoptRevision, client.ThreadAdoptRevision
	if cmd == "reset-revision" {
		op, repair = api.OperationResetRevision, client.ThreadResetRevision
	}
	if err := req.ValidateFor(op); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	format, err := resolveOutputFormat(output, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	key, err = makeIdempotencyKey(key, op, deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	result, err := repair(ctx, ports.Client, req, *v, key)
	if err != nil {
		fmt.Fprintf(ports.Err, "idempotency_key=%s\n", key)
		if public, ok := errors.AsType[*api.Error](err); ok && public.Code == api.CodeForbidden {
			fmt.Fprintln(ports.Err, "Repair unavailable. Ask a repository or project administrator to check your access.")
		}
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := json.NewEncoder(ports.Out).Encode(result); err != nil {
			return failure(ports.Err, err)
		}
	} else {
		fmt.Fprintf(ports.Out, "thread_id\t%s\nlifecycle_version\t%d\n", result.ThreadID, result.LifecycleVersion)
		renderRevision(ports.Out, &result.CodingPin)
	}
	return ExitSuccess
}
