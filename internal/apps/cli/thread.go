package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"sort"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/fault"
)

const (
	// maxTaskCommentConflictRetries bounds optimistic-concurrency retries when
	// thread.comment encounters version_conflict on an auto-fetched ContentVersion.
	maxTaskCommentConflictRetries = 3
	// maxExpandedKVRefBytes caps inline KV body output for `task show --expand-refs`.
	maxExpandedKVRefBytes = 64 << 10
)

// runThread dispatches the ergonomic `kodema thread` subcommands.
func runThread(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if len(args) == 0 {
		return usage(ports.Err, "thread requires a subcommand (create|run|list|show|post|watch|comment|build|adopt-revision|reset-revision|start|restart|prompt|chat|ask|reply|cancel|complete)")
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		return runHelp(ports.Out, ports.Err, append([]string{"thread"}, args[1:]...))
	}
	switch args[0] {
	case "create":
		return runTaskCreate(ctx, config, args[1:], ports, deps, false)
	case "run":
		return runTaskCreate(ctx, config, args[1:], ports, deps, true)
	case "show", "read":
		return runTaskShow(ctx, config, args[1:], ports, deps)
	case "post":
		return runThreadPost(ctx, config, args[1:], ports, deps)
	case "watch":
		return runThreadWatch(ctx, config, args[1:], ports, deps)
	case "comment":
		return runTaskComment(ctx, config, args[1:], ports, deps)
	case "adopt-revision", "reset-revision":
		return runRevisionRepair(ctx, config, args[0], args[1:], ports, deps)
	case "build", "start", "restart":
		return runTaskStartOrRestart(ctx, config, args[1:], ports, deps, args[0])
	case "prompt":
		return runTaskPrompt(ctx, config, args[1:], ports, deps)
	case "chat":
		return runTaskChat(ctx, config, args[1:], ports, deps)
	case "ask":
		return runTaskAsk(ctx, config, args[1:], ports, deps)
	case "reply":
		return runTaskReply(ctx, config, args[1:], ports, deps)
	case "cancel":
		return runTaskCancel(ctx, config, args[1:], ports, deps)
	case "complete":
		return runTaskComplete(ctx, config, args[1:], ports, deps)
	case "list", "ls":
		return runTaskList(ctx, config, args[1:], ports, deps)
	default:
		return usage(ports.Err, fmt.Sprintf("unknown thread subcommand %q", args[0]))
	}
}

func runTaskCreate(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps, start bool) int {
	subcmd := "create"
	if start {
		subcmd = "run"
	}
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", subcmd})
	}
	var (
		projectFlag         string
		parentFlag          string
		titleFlag           string
		descFlag            string
		pipelineFlag        string
		outputFlag          string
		idempotencyKeyFlag  string
		inputPairs          []string
		expectedBaseFromRef string
		metaPairs           []string
		completesThreadFlag bool
		noCompleteFlag      bool
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&parentFlag, "--parent", "--parent-id")
	spec.stringFlag(&titleFlag, "--title", "-t")
	spec.stringFlag(&descFlag, "--description", "-d")
	spec.stringFlag(&pipelineFlag, "--pipeline")
	spec.listFlag(&inputPairs, "--input")
	spec.stringFlag(&expectedBaseFromRef, "--expected-base-from-ref")
	spec.listFlag(&metaPairs, "--meta", "--metadata")
	var admission admissionFlags
	if start {
		admission.bind(spec)
		spec.boolFlag(&completesThreadFlag, "--completes-thread")
		spec.boolFlag(&noCompleteFlag, "--no-complete")
	}
	spec.stringFlag(&outputFlag, "--output")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 0 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[0]))
	}
	completesThread, err := resolveCompletesThreadFlag(seen, completesThreadFlag, noCompleteFlag)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, fmt.Sprintf("thread %s requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'", subcmd))
	}
	if strings.TrimSpace(titleFlag) == "" {
		return usage(ports.Err, fmt.Sprintf("thread %s requires --title <text>", subcmd))
	}
	pipelineTarget := strings.TrimSpace(pipelineFlag)
	if err := admission.resolve(seen, ports.In); err != nil {
		return usage(ports.Err, err.Error())
	}
	if seen["--pipeline"] && pipelineTarget == "" {
		return usage(ports.Err, "empty --pipeline")
	}
	if start && pipelineTarget == "" && admission.Intent != api.IntentBuild {
		return usage(ports.Err, "thread run requires --pipeline <name|id>")
	}
	inputs, err := parseKeyValues(inputPairs, "input")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	inputs, err = applyExpectedBaseFromRef(seen, expectedBaseFromRef, inputs)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	metadata, err := parseKeyValues(metaPairs, "metadata")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	// Pipeline names may contain dots (e.g. "release.v1"), which are valid
	// pipeline names but not valid opaque IDs. Resolve those upfront.
	resolvedByName := false
	if pipelineTarget != "" && strings.Contains(pipelineTarget, ".") {
		resolved, found, lookupErr := resolvePipelineIDByName(ctx, ports, projectID, pipelineTarget)
		if lookupErr != nil {
			return failure(ports.Err, lookupErr)
		}
		if !found {
			return failure(ports.Err, fmt.Errorf("pipeline %q not found in project %q", pipelineTarget, projectID))
		}
		pipelineTarget = resolved
		resolvedByName = true
	}

	buildInvocation := func(pipelineID, explicitKey string) (api.Invocation, int) {
		var (
			operation string
			rawInput  []byte
			err       error
		)
		if start {
			operation = "thread.create_and_start"
			req := api.ThreadCreateAndStartRequest{
				ThreadRunOptions: admission.ThreadRunOptions,
				ProjectID:        projectID,
				ParentID:         strings.TrimSpace(parentFlag),
				Title:            titleFlag,
				Description:      descFlag,
				PipelineID:       pipelineID,
				Inputs:           inputs,
				Metadata:         metadata,
				CompletesThread:  completesThread,
			}
			if err := req.Validate(); err != nil {
				return api.Invocation{}, usage(ports.Err, publicMessage(err))
			}
			rawInput, err = json.Marshal(req)
			if err != nil {
				return api.Invocation{}, failure(ports.Err, err)
			}
		} else {
			operation = "thread.create"
			req := api.ThreadCreateRequest{
				ProjectID:   projectID,
				ParentID:    strings.TrimSpace(parentFlag),
				Title:       titleFlag,
				Description: descFlag,
				PipelineID:  pipelineID,
				Inputs:      inputs,
				Metadata:    metadata,
			}
			if err := req.Validate(); err != nil {
				return api.Invocation{}, usage(ports.Err, publicMessage(err))
			}
			rawInput, err = json.Marshal(req)
			if err != nil {
				return api.Invocation{}, failure(ports.Err, err)
			}
		}
		key, err := makeIdempotencyKey(explicitKey, operation, deps.Login.Random)
		if err != nil {
			return api.Invocation{}, failure(ports.Err, err)
		}
		invocation := api.Invocation{
			Operation: operation,
			Request: api.Request{
				Input:          rawInput,
				IdempotencyKey: key,
			},
		}
		if err := invocation.Validate(); err != nil {
			return api.Invocation{}, usage(ports.Err, publicMessage(err))
		}
		return invocation, ExitSuccess
	}

	invocation, status := buildInvocation(pipelineTarget, idempotencyKeyFlag)
	if status != ExitSuccess {
		return status
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil && !admission.HasRunOptions() && pipelineTarget != "" && !resolvedByName && isNotFoundError(err) {
		if resolved, found, lookupErr := resolvePipelineIDByName(ctx, ports, projectID, pipelineTarget); lookupErr == nil && found && resolved != pipelineTarget {
			retryInv, retryStatus := buildInvocation(resolved, idempotencyKeyFlag)
			if retryStatus != ExitSuccess {
				return retryStatus
			}
			result, err = ports.Client.Invoke(ctx, retryInv)
		}
	}
	if err != nil {
		if admission.HasRunOptions() {
			return admissionFailure(ports.Err, err, invocation.Request, admission.ThreadRunOptions)
		}
		return failure(ports.Err, err)
	}
	if admission.watch {
		return watchAdmission(ctx, config, ports, deps, result, format, "")
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}

	if start {
		var created api.ThreadCreateAndStartResult
		if err := json.Unmarshal(result.Body, &created); err != nil {
			return renderTableFallback(ports, result)
		}
		fmt.Fprintf(ports.Out, "thread_id\t%s\nexecution_id\t%s\nlifecycle_version\t%d\n",
			created.ThreadID, created.ExecutionID, created.LifecycleVersion)
		return ExitSuccess
	}
	var created api.ThreadCreateResult
	if err := json.Unmarshal(result.Body, &created); err != nil {
		return renderTableFallback(ports, result)
	}
	fmt.Fprintf(ports.Out, "thread_id\t%s\ncontent_version\t%d\nlifecycle_version\t%d\n",
		created.ThreadID, created.ContentVersion, created.LifecycleVersion)
	return ExitSuccess
}

func runTaskShow(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "show"})
	}
	var (
		outputFlag     string
		projectFlag    string
		expandRefsFlag bool
	)
	spec := newArgSpec()
	spec.stringFlag(&outputFlag, "--output")
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.boolFlag(&expandRefsFlag, "--expand-refs")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "thread show requires <thread-id>")
	}
	threadID := strings.TrimSpace(positionals[0])
	format, err := resolveTaskOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	req := api.ThreadReadRequest{ThreadID: threadID}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	rawResult, readView, err := fetchTaskRead(ctx, ports, threadID)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, rawResult); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	if readView.ThreadID == "" {
		return renderTableFallback(ports, rawResult)
	}
	fmt.Fprintf(ports.Out, "thread_id\t%s\ntitle\t%s\nstate\t%s\n", readView.ThreadID, readView.Title, readView.State)
	if readView.ParentID != "" {
		fmt.Fprintf(ports.Out, "parent_id\t%s\n", readView.ParentID)
	}
	if readView.Description != "" {
		fmt.Fprintf(ports.Out, "description\t%s\n", singleLine(readView.Description, 120))
	}
	if readView.SelectedPipeline != "" {
		fmt.Fprintf(ports.Out, "selected_pipeline\t%s\n", readView.SelectedPipeline)
	}
	if readView.CurrentExecution != "" {
		fmt.Fprintf(ports.Out, "current_execution\t%s\n", readView.CurrentExecution)
	}
	fmt.Fprintf(ports.Out, "content_version\t%d\nlifecycle_version\t%d\n", readView.ContentVersion, readView.LifecycleVersion)
	renderCodingThread(ports.Out, readView)
	if readView.CodingRevision != nil {
		if readView.CurrentExecution != "" {
			if ex, err := fetchExecutionInspect(ctx, ports, readView.CurrentExecution); err == nil && ex.WorkOrder != nil {
				fmt.Fprintf(ports.Out, "intent\t%s\n", ex.WorkOrder.Intent)
			}
		}
		renderExploreTurns(ctx, ports, ports.Out, threadID)
	}
	if readView.Question != nil {
		fmt.Fprintf(ports.Out, "question_id\t%s\nquestion_assignment\t%s\nquestion_version\t%d\nquestion\t%s\n",
			readView.Question.QuestionID, readView.Question.Assignment, readView.Question.Version, singleLine(readView.Question.Body, 160))
		if refs := formatReferences(readView.Question.References); refs != "" {
			fmt.Fprintf(ports.Out, "question_references\t%s\n", refs)
		}
	}
	if projectID := resolveProject(projectFlag, config, ports, deps); projectID != "" {
		if children, childErr := fetchThreadChildrenBestEffort(ctx, ports, projectID, threadID); childErr == nil && len(children) > 0 {
			fmt.Fprintln(ports.Out, "\nchildren:")
			tw := tabwriter.NewWriter(ports.Out, 0, 0, 2, ' ', 0)
			for _, child := range children {
				fmt.Fprintf(tw, "  %s\t%s\t%s\n", orDash(child.ThreadID), orDash(child.State), singleLine(child.Title, 80))
			}
			_ = tw.Flush()
		}
	}
	var expander *kvRefExpander
	if expandRefsFlag {
		expander = &kvRefExpander{
			ctx:         ctx,
			ports:       ports,
			projectFlag: projectFlag,
			config:      config,
			deps:        deps,
			cache:       make(map[string]kvRefFetchResult),
		}
	}
	if frames, ok := fetchThreadTimelineSnapshot(ctx, ports, projectFlag, config, deps, threadID); ok {
		renderThreadFrames(ports.Out, frames, expander)
	} else if len(readView.Messages) > 0 {
		renderLegacyThreadMessages(ports.Out, readView.Messages, expander)
	}
	return ExitSuccess
}

func runTaskComment(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "comment"})
	}
	var (
		refFlags           []string
		stdinFlag          bool
		projectFlag        string
		expectedVerRaw     string
		idempotencyKeyFlag string
		outputFlag         string
	)
	spec := newArgSpec()
	spec.listFlag(&refFlags, "--ref", "--reference")
	spec.boolFlag(&stdinFlag, "--stdin")
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&expectedVerRaw, "--expected-version")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) < 1 || len(positionals) > 2 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "thread comment requires <thread-id> [<body> | --stdin]")
	}
	threadID := strings.TrimSpace(positionals[0])
	if len(positionals) == 2 && stdinFlag {
		return usage(ports.Err, "specify only one of positional <body> or --stdin")
	}
	if len(positionals) == 1 && !stdinFlag {
		return usage(ports.Err, "thread comment requires <body> or --stdin")
	}
	expectedVer, err := parsePositiveVersion(expectedVerRaw, "--expected-version")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	format, err := resolveTaskOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}

	var body string
	if stdinFlag {
		if ports.In == nil {
			return failure(ports.Err, fmt.Errorf("stdin is not configured"))
		}
		data, readErr := io.ReadAll(io.LimitReader(ports.In, int64(api.MaxRequestBytes)+2))
		if readErr != nil {
			return failure(ports.Err, fmt.Errorf("cannot read comment body from stdin: %w", readErr))
		}
		if len(data) > api.MaxRequestBytes {
			return usage(ports.Err, fmt.Sprintf("thread comment body exceeds maximum allowed size of %d bytes", api.MaxRequestBytes))
		}
		body = trimSingleTrailingNewline(string(data))
	} else {
		body = positionals[1]
	}
	if strings.TrimSpace(body) == "" {
		return usage(ports.Err, "thread comment body is empty")
	}
	normalizedRefs := normalizeCLIReferences(refFlags)
	req := api.ThreadCommentRequest{
		ThreadID:   threadID,
		Body:       body,
		References: normalizedRefs,
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	if len(input) > api.MaxRequestBytes {
		return usage(ports.Err, fmt.Sprintf("thread comment request is %d bytes; at most %d are allowed", len(input), api.MaxRequestBytes))
	}
	key, err := makeIdempotencyKey(idempotencyKeyFlag, "thread.comment", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	checkInvocation := api.Invocation{
		Operation: "thread.comment",
		Request: api.Request{
			Input:           input,
			ExpectedVersion: expectedVer,
			IdempotencyKey:  key,
		},
	}
	if err := checkInvocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	result, commented, err := postTaskComment(ctx, ports, deps, threadID, body, normalizedRefs, expectedVer, key)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	if commented.ContentVersion == 0 {
		fmt.Fprintf(ports.Out, "commented on thread %s\n", threadID)
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "thread_id\t%s\ncontent_version\t%d\nlifecycle_version\t%d\n",
		threadID, commented.ContentVersion, commented.LifecycleVersion)
	return ExitSuccess
}

// postTaskComment appends a comment (with optional durable references) to threadID.
// When expectedVersion is nil, it reads the task's current ContentVersion via
// thread.read and retries up to maxTaskCommentConflictRetries times on version_conflict.
func postTaskComment(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	threadID string,
	body string,
	references []string,
	expectedVersion *uint64,
	idempotencyKey string,
) (api.Result, api.ThreadCommentResult, error) {
	result, commented, _, err := postTaskCommentWithSnapshot(
		ctx, ports, deps, threadID, body, references, expectedVersion, idempotencyKey, nil,
	)
	return result, commented, err
}

// postTaskCommentWithSnapshot posts one conversation comment to threadID using
// optimistic concurrency. When expectedVersion is nil, it uses initialTask on
// attempt 0 when provided (falling back to thread.read) and retries up to
// maxTaskCommentConflictRetries times on version_conflict with the same
// idempotency key. It returns the raw invoke result, decoded comment result,
// and the pre-comment task snapshot observed on the winning attempt.
func postTaskCommentWithSnapshot(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	threadID string,
	body string,
	references []string,
	expectedVersion *uint64,
	idempotencyKey string,
	initialTask *api.ThreadReadResult,
) (api.Result, api.ThreadCommentResult, api.ThreadReadResult, error) {
	req := api.ThreadCommentRequest{
		ThreadID:   threadID,
		Body:       body,
		References: append([]string(nil), references...),
	}
	if err := req.Validate(); err != nil {
		return api.Result{}, api.ThreadCommentResult{}, api.ThreadReadResult{}, err
	}
	input, err := json.Marshal(req)
	if err != nil {
		return api.Result{}, api.ThreadCommentResult{}, api.ThreadReadResult{}, err
	}
	key, err := makeIdempotencyKey(idempotencyKey, "thread.comment", deps.Login.Random)
	if err != nil {
		return api.Result{}, api.ThreadCommentResult{}, api.ThreadReadResult{}, err
	}

	maxAttempts := 1
	if expectedVersion == nil {
		maxAttempts = 1 + maxTaskCommentConflictRetries
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var taskView api.ThreadReadResult
		ver := expectedVersion
		if ver == nil {
			if attempt == 0 && initialTask != nil && initialTask.ThreadID == threadID {
				taskView = *initialTask
			} else {
				_, fetched, readErr := fetchTaskRead(ctx, ports, threadID)
				if readErr != nil {
					return api.Result{}, api.ThreadCommentResult{}, api.ThreadReadResult{}, readErr
				}
				taskView = fetched
			}
			if taskView.ContentVersion > 0 {
				v := taskView.ContentVersion
				ver = &v
			}
		}
		invocation := api.Invocation{
			Operation: "thread.comment",
			Request: api.Request{
				Input:           input,
				ExpectedVersion: ver,
				IdempotencyKey:  key,
			},
		}
		if err := invocation.Validate(); err != nil {
			return api.Result{}, api.ThreadCommentResult{}, api.ThreadReadResult{}, err
		}
		result, invokeErr := ports.Client.Invoke(ctx, invocation)
		if invokeErr == nil {
			var commented api.ThreadCommentResult
			if len(result.Body) > 0 {
				if err := json.Unmarshal(result.Body, &commented); err != nil {
					return result, api.ThreadCommentResult{}, taskView, fmt.Errorf("invalid thread.comment response: %w", err)
				}
			}
			return result, commented, taskView, nil
		}
		lastErr = invokeErr
		if expectedVersion == nil && isVersionConflictError(invokeErr) && attempt+1 < maxAttempts {
			continue
		}
		return api.Result{}, api.ThreadCommentResult{}, api.ThreadReadResult{}, invokeErr
	}
	return api.Result{}, api.ThreadCommentResult{}, api.ThreadReadResult{}, lastErr
}

func resolveTaskOutputFormat(flagValue string, config Config) (OutputFormat, error) {
	if strings.EqualFold(strings.TrimSpace(flagValue), "text") {
		flagValue = string(OutputTable)
	}
	return resolveOutputFormat(flagValue, config)
}

type kvRefFetchResult struct {
	obj client.KVObject
	err error
}

type kvRefExpander struct {
	ctx             context.Context
	ports           Ports
	projectFlag     string
	config          Config
	deps            CommandDeps
	projectResolved bool
	projectID       string
	projectErr      error
	cache           map[string]kvRefFetchResult
}

func (e *kvRefExpander) resolveProjectID() (string, error) {
	if e.projectResolved {
		return e.projectID, e.projectErr
	}
	e.projectResolved = true
	if projectID := resolveProject(e.projectFlag, e.config, e.ports, e.deps); projectID != "" {
		e.projectID = projectID
		return projectID, nil
	}
	if e.ports.Client == nil {
		e.projectErr = fmt.Errorf("project required to expand KV refs; pass --project <id> or set KODEMA_PROJECT")
		return "", e.projectErr
	}
	res, err := e.ports.Client.Invoke(e.ctx, api.Invocation{
		Operation: "principal.whoami",
		Request:   api.Request{Input: json.RawMessage(`{}`)},
	})
	if err == nil && len(res.Body) > 0 {
		var whoami api.PrincipalWhoamiResult
		if json.Unmarshal(res.Body, &whoami) == nil && strings.TrimSpace(whoami.ProjectID) != "" {
			e.projectID = strings.TrimSpace(whoami.ProjectID)
			return e.projectID, nil
		}
	}
	e.projectErr = fmt.Errorf("project required to expand KV refs; pass --project <id> or set KODEMA_PROJECT")
	return "", e.projectErr
}

func (e *kvRefExpander) fetch(key string) (client.KVObject, error) {
	if cached, ok := e.cache[key]; ok {
		return cached.obj, cached.err
	}
	projectID, err := e.resolveProjectID()
	if err != nil {
		e.cache[key] = kvRefFetchResult{err: err}
		return client.KVObject{}, err
	}
	obj, err := client.KVGet(e.ctx, e.ports.Client, projectID, key)
	e.cache[key] = kvRefFetchResult{obj: obj, err: err}
	return obj, err
}

// parseKVReference extracts a canonical kv:sha256:<hex> key from any supported
// KV reference (kv://sha256:<hex>, legacy kv://kv:sha256:<hex>, or bare
// kv:sha256:<hex>). The second return value reports whether ref had a kv://
// prefix (even if malformed).
func parseKVReference(ref string) (key string, isKVURI bool, ok bool) {
	trimmed := strings.TrimSpace(ref)
	isKVURI = strings.HasPrefix(trimmed, "kv://")
	key, _, ok = api.ParseKVRef(trimmed)
	return key, isKVURI, ok
}

func normalizeCLIReferences(refs []string) []string {
	if len(refs) == 0 {
		return nil
	}
	out := make([]string, len(refs))
	for i, ref := range refs {
		out[i] = api.NormalizeKVURI(ref)
	}
	return out
}

func renderLegacyThreadMessages(out io.Writer, messages []api.ThreadMessage, expander *kvRefExpander) {
	ordered := append([]api.ThreadMessage(nil), messages...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].At.Before(ordered[j].At)
	})
	fmt.Fprintln(out, "\nmessages:")
	for _, msg := range ordered {
		ts := "-"
		if !msg.At.IsZero() {
			ts = msg.At.UTC().Format(time.RFC3339)
		}
		author := msg.Author
		if author == "" {
			author = "unknown"
		}
		normalizedBody := strings.ReplaceAll(msg.Body, "\r\n", "\n")
		bodyLines := strings.Split(strings.TrimRight(normalizedBody, "\n"), "\n")
		fmt.Fprintf(out, "[%s] %s: %s\n", ts, author, bodyLines[0])
		for _, line := range bodyLines[1:] {
			fmt.Fprintf(out, "  %s\n", line)
		}
		if len(msg.References) > 0 {
			fmt.Fprintln(out, "  refs:")
			for _, ref := range msg.References {
				fmt.Fprintf(out, "    %s\n", ref)
				if expander == nil {
					continue
				}
				key, isKVURI, valid := parseKVReference(ref)
				if !valid {
					if isKVURI {
						fmt.Fprintln(out, "      [unavailable: invalid KV reference]")
					}
					continue
				}
				obj, err := expander.fetch(key)
				if err != nil {
					fmt.Fprintf(out, "      [unavailable: %s]\n", publicMessage(err))
					continue
				}
				renderExpandedKVObject(out, obj)
			}
		}
	}
}

func renderExpandedKVObject(out io.Writer, obj client.KVObject) {
	header := obj.Key
	if obj.ContentType != "" {
		header = fmt.Sprintf("%s (%s, %d bytes)", obj.Key, obj.ContentType, len(obj.Data))
	} else {
		header = fmt.Sprintf("%s (%d bytes)", obj.Key, len(obj.Data))
	}
	fmt.Fprintf(out, "      --- %s ---\n", header)
	if isBinaryKVObject(obj) {
		fmt.Fprintf(out, "      [binary content: %d bytes]\n", len(obj.Data))
		fmt.Fprintln(out, "      ---")
		return
	}
	content := string(obj.Data)
	truncated := false
	if len(content) > maxExpandedKVRefBytes {
		content = content[:maxExpandedKVRefBytes]
		for !utf8.ValidString(content) && len(content) > 0 {
			content = content[:len(content)-1]
		}
		truncated = true
	}
	content = sanitizeExpandedKVText(strings.ReplaceAll(content, "\r\n", "\n"))
	trimmed := strings.TrimRight(content, "\n")
	if trimmed == "" {
		fmt.Fprintln(out, "      (empty)")
	} else {
		for _, line := range strings.Split(trimmed, "\n") {
			fmt.Fprintf(out, "      %s\n", line)
		}
	}
	if truncated {
		fmt.Fprintf(out, "      ... (truncated, %d bytes total)\n", len(obj.Data))
	}
	fmt.Fprintln(out, "      ---")
}

func isBinaryKVObject(obj client.KVObject) bool {
	if !utf8.Valid(obj.Data) || bytes.IndexByte(obj.Data, 0) >= 0 {
		return true
	}
	return isBinaryMediaType(obj.ContentType)
}

func isBinaryMediaType(contentType string) bool {
	ct := strings.TrimSpace(contentType)
	if ct == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil {
		if idx := strings.IndexByte(ct, ';'); idx >= 0 {
			ct = ct[:idx]
		}
		mediaType = strings.ToLower(strings.TrimSpace(ct))
	}
	switch mediaType {
	case "application/octet-stream", "application/pdf", "application/zip", "application/gzip":
		return true
	}
	return strings.HasPrefix(mediaType, "image/") ||
		strings.HasPrefix(mediaType, "audio/") ||
		strings.HasPrefix(mediaType, "video/")
}

// sanitizeExpandedKVText escapes C0 control characters (other than \t and \n),
// DEL (0x7f), and C1 control characters (U+0080..U+009F) so terminal escape
// sequences such as ANSI CSI (\x1b[...) or bare \r cannot manipulate stdout.
func sanitizeExpandedKVText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r < 0x20 && r != '\t' && r != '\n':
			fmt.Fprintf(&b, `\x%02x`, r)
		case r == 0x7f:
			b.WriteString(`\x7f`)
		case r >= 0x80 && r <= 0x9f:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func runTaskStartOrRestart(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps, subcmd string) int {
	restart := subcmd == "restart"
	operation := "thread.start"
	if restart {
		operation = "thread.restart"
	}
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", subcmd})
	}
	var (
		reasonFlag          string
		projectFlag         string
		pipelineFlag        string
		inputPairs          []string
		outputInputPairs    []string
		expectedBaseFromRef string
		completesThreadFlag bool
		noCompleteFlag      bool
		expectedVerRaw      string
		outputFlag          string
		idempotencyKeyFlag  string
	)
	spec := newArgSpec()
	var admission admissionFlags
	admission.bind(spec)
	if restart {
		spec.stringFlag(&reasonFlag, "--reason")
	}
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&pipelineFlag, "--pipeline")
	spec.listFlag(&inputPairs, "--input")
	spec.listFlag(&outputInputPairs, "--input-from-output")
	spec.stringFlag(&expectedBaseFromRef, "--expected-base-from-ref")
	spec.boolFlag(&completesThreadFlag, "--completes-thread")
	spec.boolFlag(&noCompleteFlag, "--no-complete")
	spec.stringFlag(&expectedVerRaw, "--expected-version")
	spec.stringFlag(&outputFlag, "--output")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if subcmd == "build" {
		if seen["--intent"] {
			return usage(ports.Err, "thread build already specifies --intent build")
		}
		admission.Intent = api.IntentBuild
		if len(positionals) == 2 && !seen["--instruction"] {
			admission.Instruction = positionals[1]
			seen["--instruction"] = true
			positionals = positionals[:1]
		}
		if !seen["--instruction"] && !admission.stdin {
			return usage(ports.Err, "thread build requires <thread-id> <instruction> or --stdin")
		}
	}
	if err := admission.resolve(seen, ports.In); err != nil {
		return usage(ports.Err, err.Error())
	}
	if seen["--pipeline"] && strings.TrimSpace(pipelineFlag) == "" {
		return usage(ports.Err, "empty --pipeline")
	}
	if seen["--expected-version"] && expectedVerRaw == "" {
		return usage(ports.Err, "empty --expected-version")
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, fmt.Sprintf("thread %s requires <thread-id>", subcmd))
	}
	completesThread, err := resolveCompletesThreadFlag(seen, completesThreadFlag, noCompleteFlag)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	threadID := strings.TrimSpace(positionals[0])
	expectedVer, err := parsePositiveVersion(expectedVerRaw, "--expected-version")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if expectedVer != nil && *expectedVer > api.MaxSafeRevision && admission.HasRunOptions() {
		return usage(ports.Err, "--expected-version is outside the coding version range")
	}
	inputs, err := parseKeyValues(inputPairs, "input")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	outputRefs, err := parseOutputInputRefs(outputInputPairs)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := validateOutputInputRefCollisions(inputs, outputRefs); err != nil {
		return usage(ports.Err, err.Error())
	}
	var autoExpectedBase string
	if seen["--expected-base-from-ref"] {
		autoExpectedBase, err = normalizeExpectedBaseFromRef(expectedBaseFromRef)
		if err != nil {
			return usage(ports.Err, err.Error())
		}
		if _, conflict := inputs["expected_base"]; conflict {
			return usage(ports.Err, "--expected-base-from-ref cannot be combined with --input expected_base=...")
		}
		for _, ref := range outputRefs {
			if ref.inputKey == "expected_base" {
				return usage(ports.Err, "--expected-base-from-ref cannot be combined with --input-from-output expected_base=...")
			}
		}
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := (api.ThreadReadRequest{ThreadID: threadID}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	projectID := resolveProject(projectFlag, config, ports, deps)
	pipelineTarget, resolvedByName, resolveErr := resolveTaskPipelineTarget(ctx, ports, projectID, strings.TrimSpace(pipelineFlag))
	if resolveErr != nil {
		return failure(ports.Err, resolveErr)
	}

	var readView api.ThreadReadResult
	forwarding := len(outputRefs) > 0 || (seen["--expected-base-from-ref"] && len(inputPairs) == 0)
	if expectedVer == nil || forwarding {
		_, fetched, readErr := fetchTaskRead(ctx, ports, threadID)
		if readErr != nil {
			return failure(ports.Err, readErr)
		}
		readView = fetched
		guard := admission.Intent != "" || admission.ExpectedWorkCommit != nil || admission.ExpectedWorkRevision != nil
		if restart && readView.CodingRevision != nil && !guard {
			guard, err = codingRestart(ctx, ports, readView)
			if err != nil {
				return failure(ports.Err, err)
			}
		}
		// Only an explicit generic selection may forward outputs on a bound
		// thread. Control enforces the non-writing, non-completing policy.
		if readView.CodingRevision != nil && forwarding && (pipelineTarget == "" || guard) {
			return usage(ports.Err, "legacy forwarding requires an explicit generic pipeline, not a coding continuation")
		}
		if expectedVer == nil && guard {
			if readView.ThreadID != threadID || readView.LifecycleVersion == 0 || readView.LifecycleVersion > api.MaxSafeRevision {
				return failure(ports.Err, fmt.Errorf("missing or invalid admission snapshot"))
			}
			admission.guard(readView)
		}
		if expectedVer == nil && readView.LifecycleVersion > 0 {
			v := readView.LifecycleVersion
			expectedVer = &v
		}
	}
	if len(outputRefs) > 0 {
		resolvedInputs, refErr := resolveInputsFromLatestSucceeded(ctx, ports, threadID, readView, outputRefs, inputs)
		if refErr != nil {
			return failure(ports.Err, refErr)
		}
		inputs = resolvedInputs
	}
	if seen["--expected-base-from-ref"] {
		if len(inputPairs) == 0 && len(outputRefs) == 0 {
			merged := make(map[string]string, len(readView.Inputs)+1)
			for key, value := range readView.Inputs {
				merged[key] = value
			}
			inputs = merged
		} else if inputs == nil {
			inputs = make(map[string]string, 1)
		}
		inputs["expected_base"] = autoExpectedBase
	}

	buildInvocation := func(pipelineID string) (api.Invocation, int) {
		var (
			input []byte
			err   error
		)
		if restart {
			req := api.ThreadRestartRequest{
				ThreadRunOptions: admission.ThreadRunOptions,
				ThreadID:         threadID,
				Reason:           reasonFlag,
				PipelineID:       pipelineID,
				Inputs:           inputs,
				CompletesThread:  completesThread,
			}
			if err := req.Validate(); err != nil {
				return api.Invocation{}, usage(ports.Err, publicMessage(err))
			}
			input, err = json.Marshal(req)
		} else {
			req := api.ThreadStartRequest{
				ThreadRunOptions: admission.ThreadRunOptions,
				ThreadID:         threadID,
				PipelineID:       pipelineID,
				Inputs:           inputs,
				CompletesThread:  completesThread,
			}
			if err := req.Validate(); err != nil {
				return api.Invocation{}, usage(ports.Err, publicMessage(err))
			}
			input, err = json.Marshal(req)
		}
		if err != nil {
			return api.Invocation{}, failure(ports.Err, err)
		}
		key, err := makeIdempotencyKey(idempotencyKeyFlag, operation, deps.Login.Random)
		if err != nil {
			return api.Invocation{}, failure(ports.Err, err)
		}
		invocation := api.Invocation{
			Operation: operation,
			Request: api.Request{
				Input:           input,
				ExpectedVersion: expectedVer,
				IdempotencyKey:  key,
			},
		}
		if err := invocation.Validate(); err != nil {
			return api.Invocation{}, usage(ports.Err, publicMessage(err))
		}
		return invocation, ExitSuccess
	}

	invocation, status := buildInvocation(pipelineTarget)
	if status != ExitSuccess {
		return status
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil && !admission.HasRunOptions() && pipelineTarget != "" && !resolvedByName && projectID != "" && isNotFoundError(err) {
		if resolved, found, lookupErr := resolvePipelineIDByName(ctx, ports, projectID, pipelineTarget); lookupErr == nil && found && resolved != pipelineTarget {
			retryInv, retryStatus := buildInvocation(resolved)
			if retryStatus != ExitSuccess {
				return retryStatus
			}
			invocation = retryInv
			result, err = ports.Client.Invoke(ctx, invocation)
		}
	}
	if err != nil {
		if admission.HasRunOptions() || restart {
			return admissionFailure(ports.Err, err, invocation.Request, admission.ThreadRunOptions)
		}
		return failure(ports.Err, err)
	}
	if admission.watch {
		return watchAdmission(ctx, config, ports, deps, result, format, threadID)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	if restart {
		var restarted api.ThreadRestartResult
		if err := json.Unmarshal(result.Body, &restarted); err != nil || restarted.ExecutionID == "" {
			fmt.Fprintf(ports.Out, "restarted thread %s\n", threadID)
			return ExitSuccess
		}
		fmt.Fprintf(ports.Out, "thread_id\t%s\nexecution_id\t%s\n", threadID, restarted.ExecutionID)
		if restarted.SupersededExecution != "" {
			fmt.Fprintf(ports.Out, "superseded_execution\t%s\n", restarted.SupersededExecution)
		}
		fmt.Fprintf(ports.Out, "lifecycle_version\t%d\n", restarted.LifecycleVersion)
		return ExitSuccess
	}
	var started api.ThreadStartResult
	if err := json.Unmarshal(result.Body, &started); err != nil || started.ExecutionID == "" {
		fmt.Fprintf(ports.Out, "started thread %s\n", threadID)
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "thread_id\t%s\nexecution_id\t%s\nlifecycle_version\t%d\n",
		threadID, started.ExecutionID, started.LifecycleVersion)
	return ExitSuccess
}

type outputInputRef struct {
	inputKey   string
	actionName string
	outputKey  string
}

// resolveTaskPipelineTarget resolves dotted pipeline names upfront (dots are
// valid pipeline names but not valid opaque IDs). Other targets are sent as-is
// and retried via resolvePipelineIDByName if the server reports not_found.
func resolveTaskPipelineTarget(ctx context.Context, ports Ports, projectID, target string) (string, bool, error) {
	if target == "" || !strings.Contains(target, ".") {
		return target, false, nil
	}
	if projectID == "" {
		return "", false, fmt.Errorf("resolving pipeline name %q requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'", target)
	}
	resolved, found, err := resolvePipelineIDByName(ctx, ports, projectID, target)
	if err != nil {
		return "", false, err
	}
	if !found {
		return "", false, fmt.Errorf("pipeline %q not found in project %q", target, projectID)
	}
	return resolved, true, nil
}

// parseOutputInputRefs parses repeatable `<input-key>=<action>.<output-key>`
// flags used to populate task inputs from the task's latest succeeded execution.
func parseOutputInputRefs(entries []string) ([]outputInputRef, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	seen := make(map[string]bool, len(entries))
	refs := make([]outputInputRef, 0, len(entries))
	for _, entry := range entries {
		inputKey, rhs, ok := strings.Cut(entry, "=")
		if !ok || strings.TrimSpace(inputKey) == "" || inputKey != strings.TrimSpace(inputKey) {
			return nil, fmt.Errorf("input-from-output %q must be <input-key>=<action>.<output-key>", entry)
		}
		if seen[inputKey] {
			return nil, fmt.Errorf("input-from-output key %q is repeated", inputKey)
		}
		actionName, outputKey, dotOK := strings.Cut(rhs, ".")
		if !dotOK || actionName == "" || outputKey == "" || strings.Contains(outputKey, ".") ||
			actionName != strings.TrimSpace(actionName) || outputKey != strings.TrimSpace(outputKey) {
			return nil, fmt.Errorf("input-from-output %q must reference <action>.<output-key>", entry)
		}
		seen[inputKey] = true
		refs = append(refs, outputInputRef{
			inputKey:   inputKey,
			actionName: actionName,
			outputKey:  outputKey,
		})
	}
	return refs, nil
}

func validateOutputInputRefCollisions(inputs map[string]string, refs []outputInputRef) error {
	for _, ref := range refs {
		if _, exists := inputs[ref.inputKey]; exists {
			return fmt.Errorf("input key %q is specified by both --input and --input-from-output", ref.inputKey)
		}
	}
	return nil
}

// resolveInputsFromLatestSucceeded inspects executions in reverse history order
// to locate the task's latest succeeded execution and resolves each declared
// output reference into the outgoing inputs map.
func resolveInputsFromLatestSucceeded(
	ctx context.Context,
	ports Ports,
	threadID string,
	readView api.ThreadReadResult,
	refs []outputInputRef,
	base map[string]string,
) (map[string]string, error) {
	if err := validateOutputInputRefCollisions(base, refs); err != nil {
		return nil, err
	}
	merged := make(map[string]string, len(base)+len(refs))
	for k, v := range base {
		merged[k] = v
	}
	var latest *api.ExecutionInspectResult
	for i := len(readView.ExecutionHistory) - 1; i >= 0; i-- {
		execID := readView.ExecutionHistory[i]
		reqBytes, err := json.Marshal(api.ExecutionInspectRequest{ExecutionID: execID})
		if err != nil {
			return nil, err
		}
		res, err := ports.Client.Invoke(ctx, api.Invocation{
			Operation: "execution.inspect",
			Request:   api.Request{Input: reqBytes},
		})
		if err != nil {
			return nil, err
		}
		var inspected api.ExecutionInspectResult
		if err := json.Unmarshal(res.Body, &inspected); err != nil {
			return nil, fmt.Errorf("invalid execution.inspect response for %q: %w", execID, err)
		}
		if inspected.State == "succeeded" {
			latest = &inspected
			break
		}
	}
	if latest == nil {
		return nil, fmt.Errorf("thread %q has no succeeded execution to read outputs from", threadID)
	}
	for _, ref := range refs {
		foundAction := false
		for _, action := range latest.Actions {
			if action.Name != ref.actionName {
				continue
			}
			foundAction = true
			if action.State != "succeeded" {
				return nil, fmt.Errorf("action %q in execution %q has state %q, not succeeded", ref.actionName, latest.ExecutionID, action.State)
			}
			val, ok := action.Outputs[ref.outputKey]
			if !ok {
				return nil, fmt.Errorf("action %q in execution %q has no output %q", ref.actionName, latest.ExecutionID, ref.outputKey)
			}
			merged[ref.inputKey] = val
			break
		}
		if !foundAction {
			return nil, fmt.Errorf("execution %q has no action named %q", latest.ExecutionID, ref.actionName)
		}
	}
	return merged, nil
}

func isNotFoundError(err error) bool {
	if public, ok := errors.AsType[*api.Error](err); ok && public.Code == api.CodeNotFound {
		return true
	}
	if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
		return true
	}
	return false
}

// runTaskAsk pauses a running task with an assigned question and optional
// durable restoration references via thread.ask. When <task-id> is omitted,
// $KODEMA_THREAD is used; when --expected-version is omitted, thread.read is
// queried automatically.
func runTaskAsk(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "ask"})
	}
	var (
		questionFlag       string
		assignmentFlag     string
		refFlags           []string
		expectedVerRaw     string
		outputFlag         string
		idempotencyKeyFlag string
	)
	spec := newArgSpec()
	spec.stringFlag(&questionFlag, "--question", "-q")
	spec.stringFlag(&assignmentFlag, "--to", "--assignment")
	spec.listFlag(&refFlags, "--ref", "--reference")
	spec.stringFlag(&expectedVerRaw, "--expected-version")
	spec.stringFlag(&outputFlag, "--output")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	threadID := ""
	if len(positionals) == 1 {
		threadID = strings.TrimSpace(positionals[0])
	}
	if threadID == "" {
		threadID = strings.TrimSpace(resolveEnv(deps)("KODEMA_THREAD"))
	}
	if threadID == "" {
		return usage(ports.Err, "thread ask requires <thread-id> or KODEMA_THREAD")
	}
	if strings.TrimSpace(questionFlag) == "" {
		return usage(ports.Err, "thread ask requires --question <text>")
	}
	if strings.TrimSpace(assignmentFlag) == "" {
		return usage(ports.Err, "thread ask requires --to <role/<role>|service/<id>>")
	}
	expectedVer, err := parsePositiveVersion(expectedVerRaw, "--expected-version")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	req := api.ThreadAskRequest{
		ThreadID:   threadID,
		Question:   questionFlag,
		Assignment: strings.TrimSpace(assignmentFlag),
		References: normalizeCLIReferences(refFlags),
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	if expectedVer == nil {
		_, readView, readErr := fetchTaskRead(ctx, ports, threadID)
		if readErr != nil {
			return failure(ports.Err, readErr)
		}
		if readView.LifecycleVersion > 0 {
			v := readView.LifecycleVersion
			expectedVer = &v
		}
	}

	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	key, err := makeIdempotencyKey(idempotencyKeyFlag, "thread.ask", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	invocation := api.Invocation{
		Operation: "thread.ask",
		Request: api.Request{
			Input:           input,
			ExpectedVersion: expectedVer,
			IdempotencyKey:  key,
		},
	}
	if err := invocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var asked api.ThreadAskResult
	if err := json.Unmarshal(result.Body, &asked); err != nil || asked.LifecycleVersion == 0 {
		fmt.Fprintf(ports.Out, "asked question on thread %s\n", threadID)
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "thread_id\t%s\n", threadID)
	if asked.QuestionID != "" {
		fmt.Fprintf(ports.Out, "question_id\t%s\n", asked.QuestionID)
	}
	fmt.Fprintf(ports.Out, "lifecycle_version\t%d\nquestion_version\t%d\n", asked.LifecycleVersion, asked.QuestionVersion)
	return ExitSuccess
}

func runTaskReply(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "reply"})
	}
	var (
		answerFlag         string
		questionFlag       string
		expectedVerRaw     string
		expectedQVerRaw    string
		outputFlag         string
		idempotencyKeyFlag string
	)
	spec := newArgSpec()
	spec.stringFlag(&answerFlag, "--answer", "-a")
	spec.stringFlag(&questionFlag, "--question", "--question-id")
	spec.stringFlag(&expectedVerRaw, "--expected-version")
	spec.stringFlag(&expectedQVerRaw, "--expected-question-version")
	spec.stringFlag(&outputFlag, "--output")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "thread reply requires <thread-id>")
	}
	threadID := strings.TrimSpace(positionals[0])
	if strings.TrimSpace(answerFlag) == "" {
		return usage(ports.Err, "thread reply requires --answer <text>")
	}
	expectedVer, err := parsePositiveVersion(expectedVerRaw, "--expected-version")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	expectedQVer, err := parsePositiveVersion(expectedQVerRaw, "--expected-question-version")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := (api.ThreadReadRequest{ThreadID: threadID}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	questionID := strings.TrimSpace(questionFlag)
	var questionVersion uint64
	if expectedQVer != nil {
		questionVersion = *expectedQVer
	}

	if questionID == "" || questionVersion == 0 || expectedVer == nil {
		_, readView, readErr := fetchTaskRead(ctx, ports, threadID)
		if readErr != nil {
			return failure(ports.Err, readErr)
		}
		if expectedVer == nil && readView.LifecycleVersion > 0 {
			v := readView.LifecycleVersion
			expectedVer = &v
		}
		if questionID == "" || questionVersion == 0 {
			if readView.Question == nil {
				return failure(ports.Err, fmt.Errorf("thread %q has no outstanding question", threadID))
			}
			if questionID == "" {
				questionID = readView.Question.QuestionID
			}
			if questionVersion == 0 {
				questionVersion = readView.Question.Version
			}
		}
	}

	req := api.ThreadReplyRequest{
		ThreadID:                threadID,
		QuestionID:              questionID,
		ExpectedQuestionVersion: questionVersion,
		Answer:                  answerFlag,
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	key, err := makeIdempotencyKey(idempotencyKeyFlag, "thread.reply", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	invocation := api.Invocation{
		Operation: "thread.reply",
		Request: api.Request{
			Input:           input,
			ExpectedVersion: expectedVer,
			IdempotencyKey:  key,
		},
	}
	if err := invocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var replied api.ThreadReplyResult
	if err := json.Unmarshal(result.Body, &replied); err != nil || replied.ExecutionID == "" {
		fmt.Fprintf(ports.Out, "replied to thread %s\n", threadID)
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "thread_id\t%s\nexecution_id\t%s\nlifecycle_version\t%d\nquestion_version\t%d\n",
		threadID, replied.ExecutionID, replied.LifecycleVersion, replied.QuestionVersion)
	return ExitSuccess
}

func runTaskCancel(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "cancel"})
	}
	var (
		expectedVerRaw     string
		outputFlag         string
		idempotencyKeyFlag string
	)
	spec := newArgSpec()
	spec.stringFlag(&expectedVerRaw, "--expected-version")
	spec.stringFlag(&outputFlag, "--output")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "thread cancel requires <thread-id>")
	}
	threadID := strings.TrimSpace(positionals[0])
	expectedVer, err := parsePositiveVersion(expectedVerRaw, "--expected-version")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	req := api.ThreadCancelRequest{ThreadID: threadID}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	if expectedVer == nil {
		_, readView, readErr := fetchTaskRead(ctx, ports, threadID)
		if readErr != nil {
			return failure(ports.Err, readErr)
		}
		if readView.LifecycleVersion > 0 {
			v := readView.LifecycleVersion
			expectedVer = &v
		}
	}

	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	key, err := makeIdempotencyKey(idempotencyKeyFlag, "thread.cancel", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	invocation := api.Invocation{
		Operation: "thread.cancel",
		Request: api.Request{
			Input:           input,
			ExpectedVersion: expectedVer,
			IdempotencyKey:  key,
		},
	}
	if err := invocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var cancelled api.ThreadCancelResult
	_ = json.Unmarshal(result.Body, &cancelled)
	fmt.Fprintf(ports.Out, "cancelled thread %s (lifecycle_version=%d)\n", threadID, cancelled.LifecycleVersion)
	return ExitSuccess
}

func runTaskComplete(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "complete"})
	}
	var (
		reasonFlag         string
		expectedVerRaw     string
		outputFlag         string
		idempotencyKeyFlag string
	)
	spec := newArgSpec()
	spec.stringFlag(&reasonFlag, "--reason")
	spec.stringFlag(&expectedVerRaw, "--expected-version", "--version")
	spec.stringFlag(&outputFlag, "--output")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "thread complete requires <thread-id>")
	}
	threadID := strings.TrimSpace(positionals[0])
	expectedVer, err := parsePositiveVersion(expectedVerRaw, "--expected-version")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	req := api.ThreadCompleteRequest{ThreadID: threadID, Reason: reasonFlag}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	if expectedVer == nil {
		_, readView, readErr := fetchTaskRead(ctx, ports, threadID)
		if readErr != nil {
			return failure(ports.Err, readErr)
		}
		if readView.LifecycleVersion > 0 {
			v := readView.LifecycleVersion
			expectedVer = &v
		}
	}

	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	key, err := makeIdempotencyKey(idempotencyKeyFlag, "thread.complete", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	invocation := api.Invocation{
		Operation: "thread.complete",
		Request: api.Request{
			Input:           input,
			ExpectedVersion: expectedVer,
			IdempotencyKey:  key,
		},
	}
	if err := invocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var completed api.ThreadCompleteResult
	_ = json.Unmarshal(result.Body, &completed)
	fmt.Fprintf(ports.Out, "completed thread %s (lifecycle_version=%d)\n", threadID, completed.LifecycleVersion)
	return ExitSuccess
}

func resolveCompletesThreadFlag(seen map[string]bool, completesThreadFlag, noCompleteFlag bool) (*bool, error) {
	if seen["--completes-thread"] && seen["--no-complete"] {
		return nil, fmt.Errorf("specify only one of --completes-thread or --no-complete")
	}
	if seen["--no-complete"] {
		v := !noCompleteFlag
		return &v, nil
	}
	if seen["--completes-thread"] {
		v := completesThreadFlag
		return &v, nil
	}
	return nil, nil
}

func runTaskList(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "list"})
	}
	var (
		projectFlag string
		stateFlag   string
		parentFlag  string
		outputFlag  string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&stateFlag, "--state", "--status")
	spec.stringFlag(&parentFlag, "--parent", "--parent-id")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 0 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[0]))
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "thread list requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	req := api.ThreadListRequest{
		ProjectID: projectID,
		Status:    stateFlag,
		ParentID:  strings.TrimSpace(parentFlag),
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	tasks, firstBody, pages, err := fetchAllPages(ctx, ports, "thread.list",
		func(cursor string) any {
			pageReq := req
			if cursor != "" {
				pageReq.Page = &api.Page{Cursor: cursor}
			}
			return pageReq
		},
		func(page api.ThreadListResult) ([]api.ThreadSummaryView, string) {
			return page.Threads, page.NextCursor
		},
	)
	if err != nil {
		return failure(ports.Err, err)
	}
	if tasks == nil {
		tasks = []api.ThreadSummaryView{}
	}
	if format == OutputJSON {
		body, err := json.Marshal(api.ThreadListResult{Threads: tasks})
		if err != nil {
			return failure(ports.Err, err)
		}
		if err := renderResult(ports.Out, OutputJSON, api.Result{Operation: "thread.list", Body: body}); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	body := firstBody
	if pages != 1 {
		body, err = json.Marshal(api.ThreadListResult{Threads: tasks})
		if err != nil {
			return failure(ports.Err, err)
		}
	}
	return renderTaskListTable(ports, api.Result{Operation: "thread.list", Body: body})
}

func fetchThreadChildrenBestEffort(ctx context.Context, ports Ports, projectID, parentID string) ([]api.ThreadSummaryView, error) {
	if ports.Client == nil || strings.TrimSpace(projectID) == "" || strings.TrimSpace(parentID) == "" {
		return nil, nil
	}
	input, err := json.Marshal(api.ThreadListRequest{
		ProjectID: projectID,
		ParentID:  parentID,
	})
	if err != nil {
		return nil, err
	}
	res, err := ports.Client.Invoke(ctx, api.Invocation{
		Operation: "thread.list",
		Request:   api.Request{Input: input},
	})
	if err != nil {
		return nil, err
	}
	var listed api.ThreadListResult
	if err := json.Unmarshal(res.Body, &listed); err != nil {
		return nil, err
	}
	return listed.Threads, nil
}

func renderTaskListTable(ports Ports, result api.Result) int {
	type listRow struct {
		ThreadID         string `json:"thread_id"`
		ID               string `json:"id"`
		ParentID         string `json:"parent_id"`
		Title            string `json:"title"`
		State            string `json:"state"`
		SelectedPipeline string `json:"selected_pipeline"`
		PipelineID       string `json:"pipeline_id"`
		CurrentExecution string `json:"current_execution"`
		LifecycleVersion uint64 `json:"lifecycle_version"`
	}
	var body struct {
		Tasks []listRow `json:"threads"`
	}
	if len(result.Body) > 0 {
		if err := json.Unmarshal(result.Body, &body); err != nil {
			return renderTableFallback(ports, result)
		}
	}
	// Group 1-level parent_id hierarchy so parents appear before their children.
	idSet := make(map[string]struct{}, len(body.Tasks))
	for _, item := range body.Tasks {
		tid := item.ThreadID
		if tid == "" {
			tid = item.ID
		}
		if tid != "" {
			idSet[tid] = struct{}{}
		}
	}
	childrenByParent := make(map[string][]listRow)
	var roots []listRow
	for _, item := range body.Tasks {
		tid := item.ThreadID
		if tid == "" {
			tid = item.ID
		}
		parent := strings.TrimSpace(item.ParentID)
		if parent != "" && parent != tid {
			if _, ok := idSet[parent]; ok {
				childrenByParent[parent] = append(childrenByParent[parent], item)
				continue
			}
		}
		roots = append(roots, item)
	}
	type orderedRow struct {
		row   listRow
		child bool
	}
	ordered := make([]orderedRow, 0, len(body.Tasks))
	for _, root := range roots {
		ordered = append(ordered, orderedRow{row: root})
		tid := root.ThreadID
		if tid == "" {
			tid = root.ID
		}
		for _, child := range childrenByParent[tid] {
			ordered = append(ordered, orderedRow{row: child, child: true})
		}
	}

	tw := tabwriter.NewWriter(ports.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "THREAD\tPARENT\tSTATE\tPIPELINE\tEXECUTION\tTITLE")
	for _, entry := range ordered {
		item := entry.row
		id := item.ThreadID
		if id == "" {
			id = item.ID
		}
		displayID := orDash(id)
		if entry.child {
			displayID = "  " + displayID
		}
		pipeline := item.SelectedPipeline
		if pipeline == "" {
			pipeline = item.PipelineID
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			displayID,
			orDash(item.ParentID),
			orDash(item.State),
			orDash(pipeline),
			orDash(item.CurrentExecution),
			singleLine(item.Title, 80),
		)
	}
	if err := tw.Flush(); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

func fetchTaskRead(ctx context.Context, ports Ports, threadID string) (api.Result, api.ThreadReadResult, error) {
	input, err := json.Marshal(api.ThreadReadRequest{ThreadID: threadID})
	if err != nil {
		return api.Result{}, api.ThreadReadResult{}, err
	}
	invocation := api.Invocation{
		Operation: "thread.read",
		Request:   api.Request{Input: input},
	}
	if err := invocation.Validate(); err != nil {
		return api.Result{}, api.ThreadReadResult{}, err
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return api.Result{}, api.ThreadReadResult{}, err
	}
	var readView api.ThreadReadResult
	if len(result.Body) > 0 {
		if err := json.Unmarshal(result.Body, &readView); err != nil {
			return result, api.ThreadReadResult{}, fmt.Errorf("invalid thread.read response: %w", err)
		}
	}
	return result, readView, nil
}

func renderTableFallback(ports Ports, result api.Result) int {
	if err := renderTable(ports.Out, result); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}
