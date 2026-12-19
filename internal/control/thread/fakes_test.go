package thread_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type fixedClock struct{ now time.Time }

func (clock fixedClock) Now() time.Time { return clock.now }

type sequentialIDs struct {
	mu     sync.Mutex
	counts map[string]int
}

func (source *sequentialIDs) next(kind string) string {
	source.mu.Lock()
	defer source.mu.Unlock()
	if source.counts == nil {
		source.counts = make(map[string]int)
	}
	source.counts[kind]++
	return fmt.Sprintf("%s-%d", kind, source.counts[kind])
}

func (source *sequentialIDs) NewThreadID() (id.ThreadID, error) {
	return id.ThreadID(source.next("task")), nil
}

func (source *sequentialIDs) NewQuestionID() (thread.QuestionID, error) {
	return thread.QuestionID(source.next("question")), nil
}

func (source *sequentialIDs) NewExecutionID() (id.ExecutionID, error) {
	return id.ExecutionID(source.next("execution")), nil
}

func (source *sequentialIDs) NewPrincipalID() (id.PrincipalID, error) {
	return id.PrincipalID(source.next("principal")), nil
}

func (source *sequentialIDs) NewEventID() (id.EventID, error) {
	return id.EventID(source.next("event")), nil
}

func (source *sequentialIDs) NewReceiptID() (id.ReceiptID, error) {
	return id.ReceiptID(source.next("receipt")), nil
}

// fakeAdmission records every admission request.
type fakeAdmission struct {
	mu       sync.Mutex
	requests []pipeline.AdmitRequest
	admit    func(pipeline.AdmitRequest) (pipeline.AdmissionResult, error)
}

func (admission *fakeAdmission) Admit(_ context.Context, request pipeline.AdmitRequest) (pipeline.AdmissionResult, error) {
	admission.mu.Lock()
	admission.requests = append(admission.requests, request)
	callback := admission.admit
	admission.mu.Unlock()
	if callback != nil {
		return callback(request)
	}
	return defaultAdmission(request)
}

func defaultAdmission(request pipeline.AdmitRequest) (pipeline.AdmissionResult, error) {
	selected := request.Definition.ID
	if selected == "" {
		selected = pipelineID
	}
	var metadata map[string]string
	if len(request.Thread.Metadata) > 0 {
		if err := json.Unmarshal(request.Thread.Metadata, &metadata); err != nil {
			return pipeline.AdmissionResult{}, err
		}
	}
	snapshot, err := pipeline.NewSnapshot(pipeline.SnapshotInput{
		YAML:         testPipelineYAML,
		Inputs:       request.Inputs,
		ThreadID:     request.Thread.ThreadID,
		Title:        request.Thread.Title,
		Description:  request.Thread.Description,
		Conversation: request.Thread.Conversation,
		References:   request.Thread.References,
		Metadata:     metadata,
	})
	if err != nil {
		return pipeline.AdmissionResult{}, err
	}
	container := definition.Container{Image: "registry.example.com/run@sha256:1111111111111111111111111111111111111111111111111111111111111111"}
	return pipeline.AdmissionResult{
		PipelineID:      selected,
		PipelineVersion: 7,
		Snapshot:        snapshot,
		Actions: []thread.AdmittedAction{{
			Index:     0,
			Name:      id.ActionName("run"),
			Kind:      definition.ActionKindContainer,
			Timeout:   time.Minute,
			Container: &container,
		}},
	}, nil
}

func (admission *fakeAdmission) requestsSnapshot() []pipeline.AdmitRequest {
	admission.mu.Lock()
	defer admission.mu.Unlock()
	return append([]pipeline.AdmitRequest(nil), admission.requests...)
}

func (admission *fakeAdmission) callCount() int {
	admission.mu.Lock()
	defer admission.mu.Unlock()
	return len(admission.requests)
}

type fakePipelineReader struct {
	mu    sync.Mutex
	calls []pipeline.PipelineID
	get   func(context.Context, tenancy.Scope, pipeline.PipelineID) (pipeline.Definition, error)
}

func (reader *fakePipelineReader) calledIDs() []pipeline.PipelineID {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return append([]pipeline.PipelineID(nil), reader.calls...)
}

func (reader *fakePipelineReader) callCount() int {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return len(reader.calls)
}

func (reader *fakePipelineReader) Get(ctx context.Context, scope tenancy.Scope, pipelineID pipeline.PipelineID) (pipeline.Definition, error) {
	reader.mu.Lock()
	reader.calls = append(reader.calls, pipelineID)
	callback := reader.get
	reader.mu.Unlock()
	if callback != nil {
		return callback(ctx, scope, pipelineID)
	}
	if scope != projectScope() {
		return pipeline.Definition{}, fault.New(fault.NotFound, "pipeline is not present in this scope")
	}
	return pipeline.Definition{ID: pipelineID, Name: "release", YAML: testPipelineYAML, Version: 3}, nil
}

type fakeExecutionReader struct {
	mu         sync.Mutex
	views      map[id.ExecutionID]thread.ExecutionView
	aggregates map[id.ExecutionID]engine.Execution
	calls      []id.ExecutionID
	loads      []id.ExecutionID
	loadScopes []tenancy.Scope
	get        func(context.Context, tenancy.Scope, id.ExecutionID) (thread.ExecutionView, error)
	load       func(context.Context, tenancy.Scope, id.ExecutionID) (engine.Execution, error)
}

var _ thread.ExecutionAggregateReader = (*fakeExecutionReader)(nil)

func (reader *fakeExecutionReader) Get(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID) (thread.ExecutionView, error) {
	reader.mu.Lock()
	reader.calls = append(reader.calls, executionID)
	callback := reader.get
	view, ok := reader.views[executionID]
	reader.mu.Unlock()
	if callback != nil {
		return callback(ctx, scope, executionID)
	}
	if scope != projectScope() {
		return thread.ExecutionView{}, fault.New(fault.NotFound, "execution is not present in this scope")
	}
	if !ok {
		return thread.ExecutionView{}, fault.New(fault.NotFound, "execution is not present")
	}
	return view, nil
}

func (reader *fakeExecutionReader) put(view thread.ExecutionView) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	if reader.views == nil {
		reader.views = make(map[id.ExecutionID]thread.ExecutionView)
	}
	reader.views[view.ID] = view
	// Mechanical fixture bridge: a predecessor view also seeds the minimal
	// aggregate so existing task fixtures keep exercising the cancellation
	// path. Dedicated aggregate fixtures overwrite it with the full row.
	if reader.aggregates == nil {
		reader.aggregates = make(map[id.ExecutionID]engine.Execution)
	}
	if _, ok := reader.aggregates[view.ID]; !ok {
		reader.aggregates[view.ID] = engine.Execution{ID: view.ID, Version: view.Version, State: view.State}
	}
}

func (reader *fakeExecutionReader) putAggregate(aggregate engine.Execution) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	if reader.aggregates == nil {
		reader.aggregates = make(map[id.ExecutionID]engine.Execution)
	}
	reader.aggregates[aggregate.ID] = aggregate
}

func (reader *fakeExecutionReader) removeAggregate(executionID id.ExecutionID) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	delete(reader.aggregates, executionID)
}

func (reader *fakeExecutionReader) setLoad(fn func(context.Context, tenancy.Scope, id.ExecutionID) (engine.Execution, error)) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	reader.load = fn
}

// Load implements thread.ExecutionAggregateReader. The scoped read is the
// version-guarded aggregate; an out-of-scope or unknown execution is the
// uniform not_found.
func (reader *fakeExecutionReader) Load(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID) (engine.Execution, error) {
	reader.mu.Lock()
	reader.loads = append(reader.loads, executionID)
	reader.loadScopes = append(reader.loadScopes, scope)
	callback := reader.load
	aggregate, ok := reader.aggregates[executionID]
	reader.mu.Unlock()
	if callback != nil {
		return callback(ctx, scope, executionID)
	}
	if scope != projectScope() {
		return engine.Execution{}, fault.New(fault.NotFound, "execution is not present in this scope")
	}
	if !ok {
		return engine.Execution{}, fault.New(fault.NotFound, "execution is not present")
	}
	return aggregate, nil
}

func (reader *fakeExecutionReader) loadCalls() []id.ExecutionID {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return append([]id.ExecutionID(nil), reader.loads...)
}

func (reader *fakeExecutionReader) loadedScopes() []tenancy.Scope {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return append([]tenancy.Scope(nil), reader.loadScopes...)
}

func (reader *fakeExecutionReader) callCount() int {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return len(reader.calls)
}

func (reader *fakeExecutionReader) calledIDs() []id.ExecutionID {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return append([]id.ExecutionID(nil), reader.calls...)
}

type fakePrincipals struct {
	mu         sync.Mutex
	principals map[id.PrincipalID]identity.Principal
	calls      []id.PrincipalID
	read       func(context.Context, identity.PrincipalRequest) (identity.Principal, error)
}

func (reader *fakePrincipals) ReadPrincipal(ctx context.Context, request identity.PrincipalRequest) (identity.Principal, error) {
	reader.mu.Lock()
	reader.calls = append(reader.calls, request.PrincipalID)
	callback := reader.read
	principal, ok := reader.principals[request.PrincipalID]
	reader.mu.Unlock()
	if callback != nil {
		return callback(ctx, request)
	}
	if !ok {
		return identity.Principal{}, fault.New(fault.NotFound, "principal is not present")
	}
	return principal, nil
}

func (reader *fakePrincipals) put(principal identity.Principal) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	if reader.principals == nil {
		reader.principals = make(map[id.PrincipalID]identity.Principal)
	}
	reader.principals[principal.ID] = principal
}

func (reader *fakePrincipals) calledIDs() []id.PrincipalID {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return append([]id.PrincipalID(nil), reader.calls...)
}

func (reader *fakePrincipals) called(principalID id.PrincipalID) bool {
	return slices.Contains(reader.calledIDs(), principalID)
}

type fakeReader struct {
	receipt     func(receipt.Key, receipt.Content) ([]byte, error)
	mu          sync.Mutex
	tasks       map[id.ThreadID]thread.Thread
	getCalls    []id.ThreadID
	historyCall []thread.HistoryQuery
	get         func(context.Context, tenancy.Scope, id.ThreadID) (thread.Thread, error)
	history     func(context.Context, tenancy.Scope, id.ThreadID, thread.HistoryQuery) (thread.HistoryPage, error)
}

func (reader *fakeReader) ReadThreadReceipt(_ context.Context, key receipt.Key, content receipt.Content, _ identity.PrincipalKind) ([]byte, error) {
	if reader.receipt != nil {
		return reader.receipt(key, content)
	}
	return nil, nil
}

func (*fakeReader) Evidence(context.Context, thread.Thread, bool) (thread.Evidence, error) {
	return thread.Evidence{}, nil
}

func (reader *fakeReader) Get(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) (thread.Thread, error) {
	reader.mu.Lock()
	reader.getCalls = append(reader.getCalls, threadID)
	callback := reader.get
	value, ok := reader.tasks[threadID]
	reader.mu.Unlock()
	if callback != nil {
		return callback(ctx, scope, threadID)
	}
	if !ok {
		return thread.Thread{}, fault.New(fault.NotFound, "task is not present")
	}
	if value.Scope != scope {
		return thread.Thread{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	return cloneTask(value), nil
}

func (reader *fakeReader) History(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, query thread.HistoryQuery) (thread.HistoryPage, error) {
	reader.mu.Lock()
	reader.historyCall = append(reader.historyCall, query)
	callback := reader.history
	value, ok := reader.tasks[threadID]
	reader.mu.Unlock()
	if callback != nil {
		return callback(ctx, scope, threadID, query)
	}
	if !ok || value.Scope != scope {
		return thread.HistoryPage{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	return thread.HistoryPage{}, nil
}

func (reader *fakeReader) put(value thread.Thread) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	if reader.tasks == nil {
		reader.tasks = make(map[id.ThreadID]thread.Thread)
	}
	reader.tasks[value.ID] = cloneTask(value)
}

func (reader *fakeReader) getCallCount() int {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return len(reader.getCalls)
}

func (reader *fakeReader) historyQueries() []thread.HistoryQuery {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return append([]thread.HistoryQuery(nil), reader.historyCall...)
}

type authorizeCall struct {
	Principal authorize.Principal
	Operation authorize.OperationName
	Scope     tenancy.Scope
}

type fakeAuthorizer struct {
	mu        sync.Mutex
	calls     []authorizeCall
	authorize func(context.Context, authorize.Principal, authorize.OperationName, tenancy.Scope) (authorize.Decision, error)
}

func (authorizer *fakeAuthorizer) Authorize(ctx context.Context, principal authorize.Principal, operation authorize.OperationName, scope tenancy.Scope) (authorize.Decision, error) {
	authorizer.mu.Lock()
	authorizer.calls = append(authorizer.calls, authorizeCall{Principal: principal, Operation: operation, Scope: scope})
	callback := authorizer.authorize
	authorizer.mu.Unlock()
	if callback != nil {
		return callback(ctx, principal, operation, scope)
	}
	return registryDecision(principal, operation), nil
}

func (authorizer *fakeAuthorizer) callCount() int {
	authorizer.mu.Lock()
	defer authorizer.mu.Unlock()
	return len(authorizer.calls)
}

func (authorizer *fakeAuthorizer) captured() []authorizeCall {
	authorizer.mu.Lock()
	defer authorizer.mu.Unlock()
	return append([]authorizeCall(nil), authorizer.calls...)
}

func registryDecision(principal authorize.Principal, operation authorize.OperationName) authorize.Decision {
	registered, ok := authorize.LookupOperation(operation)
	if !ok {
		return authorize.DecisionDeny
	}
	switch principal.Kind {
	case identity.KindHuman, identity.KindService:
		if registered.Requires.Allows(principal) {
			return authorize.DecisionAllow
		}
	case identity.KindExecution:
		if principal.Enabled && registered.Requires.Execution != authorize.ExecNone {
			return authorize.DecisionAllow
		}
	}
	return authorize.DecisionDeny
}

// fakeAuthority answers every read in order. By default the current fact holds
// and reports the requested expected version; tests override read to model a
// removed role or a revoked initiator.
type fakeAuthority struct {
	mu    sync.Mutex
	calls [][]authorize.AuthorityRead
	read  func([]authorize.AuthorityRead) ([]authorize.AuthorityFact, error)
}

func (authority *fakeAuthority) Read(ctx context.Context, reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
	authority.mu.Lock()
	authority.calls = append(authority.calls, append([]authorize.AuthorityRead(nil), reads...))
	callback := authority.read
	authority.mu.Unlock()
	if callback != nil {
		return callback(reads)
	}
	return allowFacts(reads, nil), nil
}

func allowFacts(reads []authorize.AuthorityRead, deny func(authorize.AuthorityRead) bool) []authorize.AuthorityFact {
	facts := make([]authorize.AuthorityFact, 0, len(reads))
	for _, read := range reads {
		allowed := true
		if deny != nil {
			allowed = !deny(read)
		}
		facts = append(facts, authorize.AuthorityFact{
			Check:       read.Check,
			Scope:       read.Scope,
			PrincipalID: read.PrincipalID,
			TargetID:    read.TargetID,
			Version:     read.ExpectedVersion,
			Allowed:     allowed,
		})
	}
	return facts
}

func (authority *fakeAuthority) lastReads() []authorize.AuthorityRead {
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if len(authority.calls) == 0 {
		return nil
	}
	return append([]authorize.AuthorityRead(nil), authority.calls[len(authority.calls)-1]...)
}

// fakePorts implements every task commit port in one deterministic recorder.
type fakePorts struct {
	mu         sync.Mutex
	creates    []thread.CreateUnit
	edits      []thread.EditUnit
	starts     []thread.StartUnit
	asks       []thread.AskUnit
	replies    []thread.ReplyUnit
	cancels    []thread.CancelUnit
	completes  []thread.CompleteUnit
	progresses []thread.ProgressUnit

	createFn   func(thread.CreateUnit) (thread.CreateResult, error)
	editFn     func(thread.EditUnit) (thread.EditResult, error)
	startFn    func(thread.StartUnit) (thread.StartResult, error)
	askFn      func(thread.AskUnit) (thread.AskResult, error)
	cancelFn   func(thread.CancelUnit) (thread.CancelResult, error)
	completeFn func(thread.CompleteUnit) (thread.CompleteResult, error)
	progressFn func(thread.ProgressUnit) (thread.ProgressResult, error)
}

func (ports *fakePorts) Create(_ context.Context, unit thread.CreateUnit) (thread.CreateResult, error) {
	ports.mu.Lock()
	ports.creates = append(ports.creates, unit)
	callback := ports.createFn
	ports.mu.Unlock()
	if callback != nil {
		return callback(unit)
	}
	executionID := id.ExecutionID("")
	if unit.Start != nil {
		executionID = unit.Start.NewExecutionID
	}
	return thread.CreateResult{
		ThreadID:         unit.ThreadID,
		ExecutionID:      executionID,
		ContentVersion:   1,
		LifecycleVersion: 1,
	}, nil
}

func (ports *fakePorts) Edit(_ context.Context, unit thread.EditUnit) (thread.EditResult, error) {
	ports.mu.Lock()
	ports.edits = append(ports.edits, unit)
	callback := ports.editFn
	ports.mu.Unlock()
	if callback != nil {
		return callback(unit)
	}
	result := thread.EditResult{ContentVersion: unit.ExpectedContentVersion + 1}
	if unit.Kind == thread.EditSelectPipeline {
		result.ContentVersion = 0
		result.LifecycleVersion = unit.ExpectedLifecycleVersion + 1
	}
	return result, nil
}

func (ports *fakePorts) Start(_ context.Context, unit thread.StartUnit) (thread.StartResult, error) {
	ports.mu.Lock()
	ports.starts = append(ports.starts, unit)
	callback := ports.startFn
	ports.mu.Unlock()
	if callback != nil {
		return callback(unit)
	}
	result := thread.StartResult{ExecutionID: unit.NewExecutionID, LifecycleVersion: unit.ExpectedLifecycleVersion + 1}
	if unit.CancelCommit != nil {
		result.SupersededExecution = unit.CancelCommit.ExecutionID
	}
	return result, nil
}

func (ports *fakePorts) Ask(_ context.Context, unit thread.AskUnit) (thread.AskResult, error) {
	ports.mu.Lock()
	ports.asks = append(ports.asks, unit)
	callback := ports.askFn
	ports.mu.Unlock()
	if callback != nil {
		return callback(unit)
	}
	return thread.AskResult{LifecycleVersion: unit.ExpectedLifecycleVersion + 1, QuestionVersion: 1}, nil
}

func (ports *fakePorts) Reply(_ context.Context, unit thread.ReplyUnit) (thread.ReplyResult, error) {
	ports.mu.Lock()
	ports.replies = append(ports.replies, unit)
	ports.mu.Unlock()
	return thread.ReplyResult{
		ExecutionID:      unit.NewExecutionID,
		LifecycleVersion: unit.ExpectedLifecycleVersion + 1,
		QuestionVersion:  unit.ExpectedQuestionVersion + 1,
	}, nil
}

func (ports *fakePorts) Cancel(_ context.Context, unit thread.CancelUnit) (thread.CancelResult, error) {
	ports.mu.Lock()
	ports.cancels = append(ports.cancels, unit)
	callback := ports.cancelFn
	ports.mu.Unlock()
	if callback != nil {
		return callback(unit)
	}
	return thread.CancelResult{LifecycleVersion: unit.ExpectedLifecycleVersion + 1}, nil
}

func (ports *fakePorts) Complete(_ context.Context, unit thread.CompleteUnit) (thread.CompleteResult, error) {
	ports.mu.Lock()
	ports.completes = append(ports.completes, unit)
	callback := ports.completeFn
	ports.mu.Unlock()
	if callback != nil {
		return callback(unit)
	}
	return thread.CompleteResult{LifecycleVersion: unit.ExpectedLifecycleVersion + 1}, nil
}

func (ports *fakePorts) Apply(_ context.Context, unit thread.ProgressUnit) (thread.ProgressResult, error) {
	ports.mu.Lock()
	ports.progresses = append(ports.progresses, unit)
	callback := ports.progressFn
	ports.mu.Unlock()
	if callback != nil {
		return callback(unit)
	}
	return thread.ProgressResult{LifecycleVersion: unit.ExpectedLifecycleVersion + 1}, nil
}

func (ports *fakePorts) totalCalls() int {
	ports.mu.Lock()
	defer ports.mu.Unlock()
	return len(ports.creates) + len(ports.edits) + len(ports.starts) + len(ports.asks) +
		len(ports.replies) + len(ports.cancels) + len(ports.completes) + len(ports.progresses)
}

func (ports *fakePorts) lastCreate(t *testing.T) thread.CreateUnit {
	t.Helper()
	ports.mu.Lock()
	defer ports.mu.Unlock()
	if len(ports.creates) == 0 {
		t.Fatal("no create unit was committed")
	}
	return ports.creates[len(ports.creates)-1]
}

func (ports *fakePorts) lastEdit(t *testing.T) thread.EditUnit {
	t.Helper()
	ports.mu.Lock()
	defer ports.mu.Unlock()
	if len(ports.edits) == 0 {
		t.Fatal("no edit unit was committed")
	}
	return ports.edits[len(ports.edits)-1]
}

func (ports *fakePorts) lastStart(t *testing.T) thread.StartUnit {
	t.Helper()
	ports.mu.Lock()
	defer ports.mu.Unlock()
	if len(ports.starts) == 0 {
		t.Fatal("no start unit was committed")
	}
	return ports.starts[len(ports.starts)-1]
}

func (ports *fakePorts) lastAsk(t *testing.T) thread.AskUnit {
	t.Helper()
	ports.mu.Lock()
	defer ports.mu.Unlock()
	if len(ports.asks) == 0 {
		t.Fatal("no ask unit was committed")
	}
	return ports.asks[len(ports.asks)-1]
}

func (ports *fakePorts) lastReply(t *testing.T) thread.ReplyUnit {
	t.Helper()
	ports.mu.Lock()
	defer ports.mu.Unlock()
	if len(ports.replies) == 0 {
		t.Fatal("no reply unit was committed")
	}
	return ports.replies[len(ports.replies)-1]
}

func (ports *fakePorts) lastCancel(t *testing.T) thread.CancelUnit {
	t.Helper()
	ports.mu.Lock()
	defer ports.mu.Unlock()
	if len(ports.cancels) == 0 {
		t.Fatal("no cancel unit was committed")
	}
	return ports.cancels[len(ports.cancels)-1]
}

func (ports *fakePorts) lastProgress(t *testing.T) thread.ProgressUnit {
	t.Helper()
	ports.mu.Lock()
	defer ports.mu.Unlock()
	if len(ports.progresses) == 0 {
		t.Fatal("no progress unit was committed")
	}
	return ports.progresses[len(ports.progresses)-1]
}

func (ports *fakePorts) setCreate(fn func(thread.CreateUnit) (thread.CreateResult, error)) {
	ports.mu.Lock()
	defer ports.mu.Unlock()
	ports.createFn = fn
}

func (ports *fakePorts) setEdit(fn func(thread.EditUnit) (thread.EditResult, error)) {
	ports.mu.Lock()
	defer ports.mu.Unlock()
	ports.editFn = fn
}

func (ports *fakePorts) setStart(fn func(thread.StartUnit) (thread.StartResult, error)) {
	ports.mu.Lock()
	defer ports.mu.Unlock()
	ports.startFn = fn
}

func (ports *fakePorts) setProgress(fn func(thread.ProgressUnit) (thread.ProgressResult, error)) {
	ports.mu.Lock()
	defer ports.mu.Unlock()
	ports.progressFn = fn
}

func (ports *fakePorts) setAsk(fn func(thread.AskUnit) (thread.AskResult, error)) {
	ports.mu.Lock()
	defer ports.mu.Unlock()
	ports.askFn = fn
}

func (ports *fakePorts) setCancel(fn func(thread.CancelUnit) (thread.CancelResult, error)) {
	ports.mu.Lock()
	defer ports.mu.Unlock()
	ports.cancelFn = fn
}

func (ports *fakePorts) setComplete(fn func(thread.CompleteUnit) (thread.CompleteResult, error)) {
	ports.mu.Lock()
	defer ports.mu.Unlock()
	ports.completeFn = fn
}

func cloneTask(value thread.Thread) thread.Thread {
	cloned := value
	if value.Metadata != nil {
		cloned.Metadata = make(map[string]string, len(value.Metadata))
		maps.Copy(cloned.Metadata, value.Metadata)
	}
	if value.Inputs != nil {
		cloned.Inputs = make(map[id.InputKey]string, len(value.Inputs))
		maps.Copy(cloned.Inputs, value.Inputs)
	}
	cloned.Messages = append([]thread.Message(nil), value.Messages...)
	cloned.ExecutionHistory = append([]id.ExecutionID(nil), value.ExecutionHistory...)
	if value.Question != nil {
		question := *value.Question
		question.References = append([]string(nil), value.Question.References...)
		cloned.Question = &question
	}
	return cloned
}

var _ = engine.ExecutionQueued
