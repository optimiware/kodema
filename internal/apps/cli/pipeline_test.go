package cli_test

import (
	"context"
	"encoding/json"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/fault"
)

// pipelineInput is the decoded pipeline.apply input.
type pipelineInput struct {
	ProjectID string `json:"project_id"`
	Name      string `json:"name"`
	YAML      []byte `json:"yaml"`
}

// pipelineKeys maps pipeline name to the caller key used for it.
func pipelineKeys(t *testing.T, invocations []api.Invocation) map[string]string {
	t.Helper()
	keys := make(map[string]string, len(invocations))
	for _, invocation := range invocations {
		var input pipelineInput
		if err := json.Unmarshal(invocation.Request.Input, &input); err != nil {
			t.Fatalf("pipeline.apply input is not an object: %v", err)
		}
		if _, duplicate := keys[input.Name]; duplicate {
			t.Fatalf("pipeline %q was applied twice", input.Name)
		}
		keys[input.Name] = invocation.Request.IdempotencyKey
	}
	return keys
}

// TestRunPipelineApply pins deterministic enumeration, exact YAML bytes, the
// filename mapping and stable per-pipeline caller keys.
func TestRunPipelineApply(t *testing.T) {
	directory := "/repo/.kodema"
	filesystem := newFakeFS()
	filesystem.entries[directory] = []cli.DirEntry{
		{Name: "z.yaml"},
		{Name: "notes.txt"},
		{Name: "sub", IsDir: true},
		{Name: "a.yml"},
		{Name: ".hidden.yaml"},
		{Name: "b.yaml"},
	}
	contents := map[string]string{
		"a.yml":  "name: a\n# exact bytes\n",
		"b.yaml": "name: b\r\ninputs:\r\n  - key: value\r\n",
		"z.yaml": "name: z\n",
	}
	for name, content := range contents {
		filesystem.files[directory+"/"+name] = []byte(content)
	}

	transport := &scriptedTransport{respond: func(_ context.Context, _ int, invocation api.Invocation) (api.Result, error) {
		return api.Result{Operation: invocation.Operation, Body: json.RawMessage(`{}`)}, nil
	}}
	ports, out, errOut := testPorts(transport)
	ports.Files = filesystem
	tableCfg := testConfig()
	tableCfg.Output = cli.OutputTable
	code := cli.Run(context.Background(), tableCfg, []string{"pipeline", "apply", directory}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("exit code = %d; want %d (stderr: %s)", code, cli.ExitSuccess, errOut.String())
	}
	if errOut.Len() != 0 {
		t.Fatalf("stderr = %q; want empty", errOut.String())
	}
	recorded := transport.recorded()
	if len(recorded) != 3 {
		t.Fatalf("invocations = %d; want 3", len(recorded))
	}
	wantOrder := []string{"a", "b", "z"}
	for index, invocation := range recorded {
		if invocation.Operation != "pipeline.apply" {
			t.Errorf("invocation %d operation = %q", index, invocation.Operation)
		}
		var input pipelineInput
		if err := json.Unmarshal(invocation.Request.Input, &input); err != nil {
			t.Fatalf("invocation %d input: %v", index, err)
		}
		if input.Name != wantOrder[index] {
			t.Errorf("invocation %d name = %q; want %q", index, input.Name, wantOrder[index])
		}
		if input.ProjectID != "shop" {
			t.Errorf("invocation %d project_id = %q; want shop", index, input.ProjectID)
		}
		extension := ".yml"
		if wantOrder[index] != "a" {
			extension = ".yaml"
		}
		if string(input.YAML) != contents[wantOrder[index]+extension] {
			t.Errorf("invocation %d yaml = %q; want exact bytes %q", index, input.YAML, contents[wantOrder[index]+extension])
		}
		if invocation.Request.ExpectedVersion != nil {
			t.Errorf("invocation %d expected version = %v; want none", index, invocation.Request.ExpectedVersion)
		}
		if err := invocation.Validate(); err != nil {
			t.Errorf("invocation %d is invalid: %v", index, err)
		}
	}
	if !strings.Contains(out.String(), "applied a") || !strings.Contains(out.String(), "applied z") {
		t.Fatalf("stdout = %q; want applied lines", out.String())
	}
	firstKeys := pipelineKeys(t, recorded)
	if len(firstKeys) != 3 {
		t.Fatalf("keys = %v; want one per pipeline", firstKeys)
	}

	// Re-applying the same directory mints fresh per-invocation idempotency keys
	// so applying after pipeline.delete or rolling back YAML never replays a
	// stale historical receipt (issue #164).
	replay := &scriptedTransport{respond: func(_ context.Context, _ int, invocation api.Invocation) (api.Result, error) {
		return api.Result{Operation: invocation.Operation, Body: json.RawMessage(`{}`)}, nil
	}}
	replayPorts, _, replayErr := testPorts(replay)
	replayPorts.Files = filesystem
	if code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "apply", directory}, replayPorts); code != cli.ExitSuccess {
		t.Fatalf("replay exit code = %d (stderr: %s)", code, replayErr.String())
	}
	secondKeys := pipelineKeys(t, replay.recorded())
	for pipeline, key := range firstKeys {
		if secondKeys[pipeline] == "" {
			t.Errorf("pipeline %q missing idempotency key on re-apply", pipeline)
		}
		if secondKeys[pipeline] == key {
			t.Errorf("pipeline %q reused historical idempotency key %q across separate invocations", pipeline, key)
		}
	}

	// One file applies only that pipeline and prints the id task run needs.
	single := &scriptedTransport{respond: func(_ context.Context, _ int, invocation api.Invocation) (api.Result, error) {
		return api.Result{Operation: invocation.Operation, Body: json.RawMessage(`{"pipeline_id":"pipeline-z1","version":1}`)}, nil
	}}
	singlePorts, singleOut, singleErr := testPorts(single)
	singlePorts.Files = filesystem
	if code := cli.Run(context.Background(), tableCfg, []string{"pipeline", "apply", directory + "/z.yaml"}, singlePorts); code != cli.ExitSuccess {
		t.Fatalf("single file exit code = %d (stderr: %s)", code, singleErr.String())
	}
	if keys := pipelineKeys(t, single.recorded()); len(keys) != 1 || keys["z"] == "" || keys["z"] == firstKeys["z"] {
		t.Fatalf("single file keys = %v; want only z with a fresh key distinct from %q", keys, firstKeys["z"])
	}
	if singleOut.String() != "applied z (pipeline_id=pipeline-z1)\n" {
		t.Fatalf("single file stdout = %q", singleOut.String())
	}

	// Explicit --idempotency-key is honored for a single file and refused for a directory.
	explicit := &scriptedTransport{respond: func(_ context.Context, _ int, invocation api.Invocation) (api.Result, error) {
		return api.Result{Operation: invocation.Operation, Body: json.RawMessage(`{"pipeline_id":"pipeline-z1","version":1}`)}, nil
	}}
	explicitPorts, _, explicitErr := testPorts(explicit)
	explicitPorts.Files = filesystem
	if code := cli.Run(context.Background(), tableCfg, []string{"pipeline", "apply", "--idempotency-key", "caller-apply-z", directory + "/z.yaml"}, explicitPorts); code != cli.ExitSuccess {
		t.Fatalf("explicit key exit code = %d (stderr: %s)", code, explicitErr.String())
	}
	if keys := pipelineKeys(t, explicit.recorded()); keys["z"] != "caller-apply-z" {
		t.Fatalf("explicit key = %q; want caller-apply-z", keys["z"])
	}
	dirKeyPorts, _, dirKeyErr := testPorts(explicit)
	dirKeyPorts.Files = filesystem
	if code := cli.Run(context.Background(), tableCfg, []string{"pipeline", "apply", "--idempotency-key", "caller-dir", directory}, dirKeyPorts); code != cli.ExitUsage {
		t.Fatalf("directory with --idempotency-key exit code = %d; want %d (stderr: %s)", code, cli.ExitUsage, dirKeyErr.String())
	}

	// With --output json, applying one file emits valid JSON with pipeline_id and version.
	jsonPorts, jsonOut, jsonErr := testPorts(single)
	jsonPorts.Files = filesystem
	if code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "apply", directory + "/z.yaml"}, jsonPorts); code != cli.ExitSuccess {
		t.Fatalf("single file json exit code = %d (stderr: %s)", code, jsonErr.String())
	}
	var appliedJSON struct {
		Name       string `json:"name"`
		PipelineID string `json:"pipeline_id"`
		Version    uint64 `json:"version"`
	}
	if err := json.Unmarshal(jsonOut.Bytes(), &appliedJSON); err != nil {
		t.Fatalf("single file json invalid (%q): %v", jsonOut.String(), err)
	}
	if appliedJSON.Name != "z" || appliedJSON.PipelineID != "pipeline-z1" || appliedJSON.Version != 1 {
		t.Fatalf("appliedJSON = %+v; want name=z pipeline_id=pipeline-z1 version=1", appliedJSON)
	}
}

// TestRunPipelineApplyPartialFailure pins visible partial failure: every file
// is attempted in order and prior successes are not rolled back.
func TestRunPipelineApplyPartialFailure(t *testing.T) {
	directory := "/repo/.kodema"
	filesystem := newFakeFS()
	filesystem.entries[directory] = []cli.DirEntry{{Name: "a.yaml"}, {Name: "b.yaml"}, {Name: "z.yaml"}}
	for _, name := range []string{"a.yaml", "b.yaml", "z.yaml"} {
		filesystem.files[directory+"/"+name] = []byte("name: " + strings.TrimSuffix(name, ".yaml") + "\n")
	}
	transport := &scriptedTransport{respond: func(_ context.Context, _ int, invocation api.Invocation) (api.Result, error) {
		var input pipelineInput
		if err := json.Unmarshal(invocation.Request.Input, &input); err != nil {
			t.Fatalf("input: %v", err)
		}
		if input.Name == "b" {
			return api.Result{}, fault.New(fault.Forbidden, "pipeline denied")
		}
		return api.Result{Operation: invocation.Operation, Body: json.RawMessage(`{}`)}, nil
	}}
	ports, out, errOut := testPorts(transport)
	ports.Files = filesystem
	tableCfg := testConfig()
	tableCfg.Output = cli.OutputTable
	code := cli.Run(context.Background(), tableCfg, []string{"pipeline", "apply", directory}, ports)
	if code != cli.ExitFailure {
		t.Fatalf("exit code = %d; want %d", code, cli.ExitFailure)
	}
	if got := len(transport.recorded()); got != 3 {
		t.Fatalf("invocations = %d; want all 3 files attempted", got)
	}
	if !strings.Contains(out.String(), "applied a") || !strings.Contains(out.String(), "applied z") {
		t.Fatalf("stdout = %q; want the successful pipelines", out.String())
	}
	if !strings.Contains(errOut.String(), "failed b") || !strings.Contains(errOut.String(), "pipeline denied") {
		t.Fatalf("stderr = %q; want the visible pipeline failure", errOut.String())
	}
	if strings.Contains(out.String()+errOut.String(), "kodex.") {
		t.Fatalf("pipeline output leaked a credential-looking token")
	}
}

// TestRunPipelineApplyDuplicateMapping pins that a .yaml and .yml with the same
// base name are a visible mapping failure and are not sent.
func TestRunPipelineApplyDuplicateMapping(t *testing.T) {
	directory := "/repo/.kodema"
	filesystem := newFakeFS()
	filesystem.entries[directory] = []cli.DirEntry{{Name: "dup.yaml"}, {Name: "dup.yml"}, {Name: "ok.yaml"}}
	filesystem.files[directory+"/dup.yaml"] = []byte("name: dup-yaml\n")
	filesystem.files[directory+"/dup.yml"] = []byte("name: dup-yml\n")
	filesystem.files[directory+"/ok.yaml"] = []byte("name: ok\n")
	transport := &scriptedTransport{respond: func(_ context.Context, _ int, invocation api.Invocation) (api.Result, error) {
		return api.Result{Operation: invocation.Operation, Body: json.RawMessage(`{}`)}, nil
	}}
	ports, _, errOut := testPorts(transport)
	ports.Files = filesystem
	code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "apply", directory}, ports)
	if code != cli.ExitFailure {
		t.Fatalf("exit code = %d; want %d", code, cli.ExitFailure)
	}
	recorded := transport.recorded()
	if len(recorded) != 1 {
		t.Fatalf("invocations = %d; want only ok.yaml", len(recorded))
	}
	var input pipelineInput
	if err := json.Unmarshal(recorded[0].Request.Input, &input); err != nil {
		t.Fatalf("input: %v", err)
	}
	if input.Name != "ok" {
		t.Fatalf("applied pipeline = %q; want ok", input.Name)
	}
	if !strings.Contains(errOut.String(), "dup") {
		t.Fatalf("stderr = %q; want the duplicate mapping failure", errOut.String())
	}
}

// TestRunPipelineApplyFileFailures pins visible per-file failures while the
// remaining files are still attempted.
func TestRunPipelineApplyFileFailures(t *testing.T) {
	directory := "/repo/.kodema"
	cases := []struct {
		name      string
		setup     func(*fakeFS)
		wantCalls int
		wantName  string
	}{
		{
			name: "read failure",
			setup: func(filesystem *fakeFS) {
				filesystem.readErr[directory+"/a.yaml"] = fs.ErrPermission
			},
			wantCalls: 1,
			wantName:  "a",
		},
		{
			name: "invalid utf8",
			setup: func(filesystem *fakeFS) {
				filesystem.files[directory+"/a.yaml"] = []byte{0xff, 0xfe, 0x00}
			},
			wantCalls: 1,
			wantName:  "a",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			filesystem := newFakeFS()
			filesystem.entries[directory] = []cli.DirEntry{{Name: "a.yaml"}, {Name: "b.yaml"}}
			filesystem.files[directory+"/a.yaml"] = []byte("name: a\n")
			filesystem.files[directory+"/b.yaml"] = []byte("name: b\n")
			testCase.setup(filesystem)
			transport := &scriptedTransport{respond: func(_ context.Context, _ int, invocation api.Invocation) (api.Result, error) {
				return api.Result{Operation: invocation.Operation, Body: json.RawMessage(`{}`)}, nil
			}}
			ports, _, errOut := testPorts(transport)
			ports.Files = filesystem
			code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "apply", directory}, ports)
			if code != cli.ExitFailure {
				t.Fatalf("exit code = %d; want %d", code, cli.ExitFailure)
			}
			recorded := transport.recorded()
			if len(recorded) != testCase.wantCalls {
				t.Fatalf("invocations = %d; want %d", len(recorded), testCase.wantCalls)
			}
			var input pipelineInput
			if err := json.Unmarshal(recorded[0].Request.Input, &input); err != nil {
				t.Fatalf("input: %v", err)
			}
			if input.Name != "b" {
				t.Fatalf("applied pipeline = %q; want b", input.Name)
			}
			if !strings.Contains(errOut.String(), testCase.wantName) {
				t.Fatalf("stderr = %q; want the failing file %q", errOut.String(), testCase.wantName)
			}
		})
	}
}

// TestRunPipelineApplyDirectoryFailures pins the directory boundary.
func TestRunPipelineApplyDirectoryFailures(t *testing.T) {
	directory := "/repo/.kodema"

	t.Run("read dir failure", func(t *testing.T) {
		filesystem := newFakeFS()
		filesystem.dirErr[directory] = fs.ErrPermission
		transport := &scriptedTransport{}
		ports, _, errOut := testPorts(transport)
		ports.Files = filesystem
		if code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "apply", directory}, ports); code != cli.ExitFailure {
			t.Fatalf("exit code = %d; want %d", code, cli.ExitFailure)
		}
		if got := len(transport.recorded()); got != 0 {
			t.Fatalf("invocations = %d; want 0", got)
		}
		if errOut.Len() == 0 {
			t.Fatal("stderr is empty; want a directory diagnostic")
		}
	})

	t.Run("empty directory", func(t *testing.T) {
		filesystem := newFakeFS()
		filesystem.entries[directory] = nil
		transport := &scriptedTransport{}
		ports, _, errOut := testPorts(transport)
		ports.Files = filesystem
		if code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "apply", directory}, ports); code != cli.ExitSuccess {
			t.Fatalf("exit code = %d; want %d (stderr: %s)", code, cli.ExitSuccess, errOut.String())
		}
		if got := len(transport.recorded()); got != 0 {
			t.Fatalf("invocations = %d; want 0", got)
		}
	})

	t.Run("unsupported names", func(t *testing.T) {
		filesystem := newFakeFS()
		filesystem.entries[directory] = []cli.DirEntry{
			{Name: "README.md"},
			{Name: "build.YAML"},
			{Name: "sub", IsDir: true},
			{Name: ".hidden.yaml"},
		}
		transport := &scriptedTransport{}
		ports, _, errOut := testPorts(transport)
		ports.Files = filesystem
		if code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "apply", directory}, ports); code != cli.ExitSuccess {
			t.Fatalf("exit code = %d; want %d (stderr: %s)", code, cli.ExitSuccess, errOut.String())
		}
		if got := len(transport.recorded()); got != 0 {
			t.Fatalf("invocations = %d; want 0", got)
		}
	})
}

// TestRunFile pins `kodema run <file>`: the inline pipeline.start input, the
// container stdout in action order, action progress, failed container stderr
// surfacing, --detach, and the exit code and stderr per outcome.
func TestRunFile(t *testing.T) {
	const path = "/repo/hello.yaml"
	document := []byte("actions:\n  - name: hello\n")
	cases := []struct {
		name string
		// inspections are the successive execution.inspect bodies; the last repeats.
		inspections []string
		// logs are the successive stdout chunks of each action.
		logs map[string][]string
		// stderrLogs are the successive stderr chunks of each action.
		stderrLogs map[string][]string
		// stderrErr simulates a failure reading the stderr stream.
		stderrErr error
		// stderrTruncated simulates server-side truncation on stderr.
		stderrTruncated bool
		wantCode        int
		wantOut         string
		wantErr         []string
		wantNotErr      []string
		wantErrCounts   map[string]int
		wantSleeps      int
	}{
		{
			name: "succeeded prints every container action in order with action transitions on stderr",
			inspections: []string{
				`{"state":"queued","actions":[
					{"action_id":"act-1","kind":"container","state":"pending"},
					{"action_id":"act-2","kind":"request","state":"pending","assignment":"service/git-service"},
					{"action_id":"act-3","kind":"container","state":"pending"}]}`,
				`{"state":"running","actions":[
					{"action_id":"act-1","kind":"container","state":"running"},
					{"action_id":"act-2","kind":"request","state":"pending","assignment":"service/git-service"},
					{"action_id":"act-3","kind":"container","state":"pending"}]}`,
				`{"state":"running","actions":[
					{"action_id":"act-1","kind":"container","state":"succeeded"},
					{"action_id":"act-2","kind":"request","state":"running","assignment":"service/git-service"},
					{"action_id":"act-3","kind":"container","state":"pending"}]}`,
				`{"state":"succeeded","cleanup":{"state":"pending"},"actions":[
					{"action_id":"act-1","kind":"container","state":"succeeded"},
					{"action_id":"act-2","kind":"request","state":"succeeded","assignment":"service/git-service","decision":"pass"},
					{"action_id":"act-3","kind":"container","state":"succeeded"}]}`,
				`{"state":"succeeded","cleanup":{"state":"complete"},"actions":[
					{"action_id":"act-1","kind":"container","state":"succeeded"},
					{"action_id":"act-2","kind":"request","state":"succeeded","assignment":"service/git-service","decision":"pass"},
					{"action_id":"act-3","kind":"container","state":"succeeded"}]}`,
			},
			logs:     map[string][]string{"act-1": {"one\n", "two\n"}, "act-3": {"three\n"}},
			wantCode: cli.ExitSuccess,
			wantOut:  "one\ntwo\nthree\n",
			wantErr: []string{
				"execution exec-1 started\n",
				"action act-1: running\n",
				"action act-1: succeeded\n",
				`execution exec-1 is waiting for service/git-service to answer request "act-2"` + "\n",
				"action act-2: succeeded (pass)\n",
				"action act-3: succeeded\n",
				"execution exec-1 succeeded\n",
			},
			wantSleeps: 4,
		},
		{
			name: "service request waiting notice is emitted once across polls",
			inspections: []string{
				`{"state":"running","actions":[
					{"action_id":"act-1","name":"qa-gate","kind":"request","state":"running","assignment":"service/uc09-qa-bot"}]}`,
				`{"state":"running","actions":[
					{"action_id":"act-1","name":"qa-gate","kind":"request","state":"running","assignment":"service/uc09-qa-bot"}]}`,
				`{"state":"running","actions":[
					{"action_id":"act-1","name":"qa-gate","kind":"request","state":"running","assignment":"service/uc09-qa-bot"}]}`,
				`{"state":"succeeded","actions":[
					{"action_id":"act-1","name":"qa-gate","kind":"request","state":"succeeded","assignment":"service/uc09-qa-bot","decision":"pass"}]}`,
			},
			wantCode: cli.ExitSuccess,
			wantOut:  "",
			wantErr: []string{
				"execution exec-1 started\n",
				`execution exec-1 is waiting for service/uc09-qa-bot to answer request "qa-gate"` + "\n",
				"action qa-gate: succeeded (pass)\n",
				"execution exec-1 succeeded\n",
			},
			wantErrCounts: map[string]int{
				`execution exec-1 is waiting for service/uc09-qa-bot to answer request "qa-gate"`: 1,
			},
			wantSleeps: 3,
		},
		{
			name: "failed surfaces container stderr on stderr while keeping stdout clean",
			inspections: []string{
				`{"state":"failed","actions":[
					{"action_id":"act-1","name":"build","kind":"container","state":"failed"},
					{"action_id":"act-2","name":"deploy","kind":"container","state":"cancelled"}],
				"failure":{"kind":"runtime","reason":"exit_code","detail":"workload exited with status 17"}}`,
			},
			logs:       map[string][]string{"act-1": {"partial stdout\n"}},
			stderrLogs: map[string][]string{"act-1": {"fatal: missing dependency\n", "exiting with 17\n"}},
			wantCode:   cli.ExitFailure,
			wantOut:    "partial stdout\n",
			wantErr: []string{
				"execution exec-1 started\n",
				"action build: failed\n",
				"--- stderr (action build) ---\n",
				"fatal: missing dependency\nexiting with 17\n",
				"---\n",
				"execution exec-1 failed: runtime: exit_code: workload exited with status 17\n",
			},
			wantNotErr: []string{"stderr truncated"},
		},
		{
			name: "failed with empty stderr reports logs inspection hint",
			inspections: []string{
				`{"state":"failed","actions":[
					{"action_id":"act-1","kind":"container","state":"failed"},
					{"action_id":"act-2","kind":"container","state":"cancelled"}],
				"failure":{"kind":"runtime","reason":"exit_code","detail":"container exited 3"}}`,
			},
			logs:     map[string][]string{"act-1": {"boom\n"}},
			wantCode: cli.ExitFailure,
			wantOut:  "boom\n",
			wantErr: []string{
				"kodema logs exec-1 --action act-1 --stream stdout",
				"kodema logs exec-1 --action act-1 --stream stderr",
				"execution exec-1 failed: runtime: exit_code: container exited 3\n",
			},
		},
		{
			name: "failed truncates oversized stderr tail and prints full logs hint",
			inspections: []string{
				`{"state":"failed","actions":[
					{"action_id":"act-1","name":"test","kind":"container","state":"failed"}],
				"failure":{"kind":"runtime","reason":"exit_code","detail":"workload exited with status 1"}}`,
			},
			stderrLogs: map[string][]string{"act-1": {numberedLines(80)}},
			wantCode:   cli.ExitFailure,
			wantErr: []string{
				"--- stderr (action test) ---\n",
				"line 31\n",
				"line 80\n",
				"stderr truncated; run 'kodema logs exec-1 --action test --stream stderr' for full logs\n",
				"execution exec-1 failed: runtime: exit_code: workload exited with status 1\n",
			},
			wantNotErr: []string{"line 30\n", "line 1\n"},
		},
		{
			name: "failed with byte-oversized UTF-8 stderr keeps valid UTF-8 tail and prints hint",
			inspections: []string{
				`{"state":"failed","actions":[
					{"action_id":"act-1","name":"compile","kind":"container","state":"failed"}],
				"failure":{"kind":"runtime","reason":"exit_code","detail":"workload exited with status 2"}}`,
			},
			stderrLogs: map[string][]string{"act-1": {strings.Repeat("é", 5000) + "\nfinal compile error\n"}},
			wantCode:   cli.ExitFailure,
			wantErr: []string{
				"--- stderr (action compile) ---\n",
				"final compile error\n",
				"stderr truncated; run 'kodema logs exec-1 --action compile --stream stderr' for full logs\n",
			},
		},
		{
			name: "failed with server-truncated short stderr prints full logs hint",
			inspections: []string{
				`{"state":"failed","actions":[
					{"action_id":"act-1","name":"lint","kind":"container","state":"failed"}],
				"failure":{"kind":"runtime","reason":"exit_code","detail":"workload exited with status 1"}}`,
			},
			stderrLogs:      map[string][]string{"act-1": {"lint error: unused var\n"}},
			stderrTruncated: true,
			wantCode:        cli.ExitFailure,
			wantErr: []string{
				"--- stderr (action lint) ---\n",
				"lint error: unused var\n",
				"stderr truncated; run 'kodema logs exec-1 --action lint --stream stderr' for full logs\n",
			},
		},
		{
			name: "failed stderr read error still reports execution failure and logs hint",
			inspections: []string{
				`{"state":"failed","actions":[
					{"action_id":"act-1","name":"build","kind":"container","state":"failed"}],
				"failure":{"kind":"runtime","reason":"exit_code","detail":"workload exited with status 17"}}`,
			},
			stderrErr: fault.New(fault.Forbidden, "logs denied"),
			wantCode:  cli.ExitFailure,
			wantErr: []string{
				"stderr (action build) unavailable",
				"kodema logs exec-1 --action build --stream stderr",
				"execution exec-1 failed: runtime: exit_code: workload exited with status 17\n",
			},
		},
		{
			name: "failed request action does not fetch container stderr",
			inspections: []string{
				`{"state":"failed","actions":[
					{"action_id":"act-1","name":"qa-gate","kind":"request","state":"failed","assignment":"service/qa","decision":"fail"}],
				"failure":{"kind":"request","reason":"rejected","detail":"request action was answered with a failing decision"}}`,
			},
			stderrErr: fault.New(fault.InvalidInput, "must not fetch stderr for request action"),
			wantCode:  cli.ExitFailure,
			wantErr: []string{
				"action qa-gate: failed (fail)\n",
				"execution exec-1 failed: request: rejected: request action was answered with a failing decision\n",
			},
		},
		{
			name: "preparation failure reports the cause without logs or a logs hint",
			inspections: []string{
				`{"state":"failed","actions":[
					{"action_id":"act-1","name":"use-secret","kind":"container","state":"failed"},
					{"action_id":"act-2","name":"next-step","kind":"container","state":"cancelled"}],
				"failure":{"kind":"preparation","reason":"preparation_failed","detail":"not_found: secret \"DEMO_TOKEN\" is not stored in scope"}}`,
			},
			// The server stores this marker for an action that never started.
			logs:      map[string][]string{"act-1": {"[logs unavailable]\n"}},
			stderrErr: fault.New(fault.InvalidInput, "must not fetch stderr for an action that never started"),
			wantCode:  cli.ExitFailure,
			wantOut:   "",
			wantErr: []string{
				"action use-secret: failed\n",
				"action next-step: cancelled\n",
				`execution exec-1 failed: preparation: preparation_failed: not_found: secret "DEMO_TOKEN" is not stored in scope` + "\n",
			},
			wantNotErr: []string{"hint:", "kodema logs", "stderr (action", "[logs unavailable]"},
		},
		{
			name: "cancelled exits 1",
			inspections: []string{
				`{"state":"cancelled","actions":[{"action_id":"act-1","kind":"container","state":"cancelled"}],
				"failure":{"kind":"cancelled"}}`,
			},
			wantCode: cli.ExitFailure,
			wantErr:  []string{"execution exec-1 cancelled: cancelled\n"},
		},
		{
			name: "oom-killed execution reports OOMKilled and memory limit",
			inspections: []string{
				`{"state":"failed","actions":[{"action_id":"act-1","kind":"container","state":"failed"}],
				"failure":{"kind":"runtime","reason":"oom_killed","detail":"OOMKilled: workload exceeded its 2 GiB memory limit (exit 137)"}}`,
			},
			wantCode: cli.ExitFailure,
			wantErr:  []string{"execution exec-1 failed: runtime: oom_killed: OOMKilled: workload exceeded its 2 GiB memory limit (exit 137)\n"},
		},
		{
			name: "a request waiting for a human stops the follow",
			inspections: []string{
				`{"state":"running","actions":[
					{"action_id":"act-1","kind":"container","state":"succeeded"},
					{"action_id":"act-2","name":"approve","kind":"request","state":"running","assignment":"role/reviewer"},
					{"action_id":"act-3","kind":"container","state":"pending"}]}`,
			},
			logs:     map[string][]string{"act-1": {"built\n"}},
			wantCode: cli.ExitFailure,
			wantErr:  []string{"execution exec-1 is waiting for role/reviewer", `"approve"`, "kodema inbox", "kodema approve exec-1"},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			inspects := 0
			transport := &scriptedTransport{respond: func(_ context.Context, index int, invocation api.Invocation) (api.Result, error) {
				if index > 25 {
					t.Fatalf("call %d: run did not stop following", index)
				}
				body := json.RawMessage(`{"execution_id":"exec-1","version":1}`)
				switch invocation.Operation {
				case "pipeline.start":
				case "execution.inspect":
					body = json.RawMessage(testCase.inspections[min(inspects, len(testCase.inspections)-1)])
					inspects++
				case "execution.logs.read":
					var request api.ExecutionLogsReadRequest
					if err := json.Unmarshal(invocation.Request.Input, &request); err != nil || (request.Stream != "stdout" && request.Stream != "stderr") {
						t.Fatalf("logs request = %s (%v)", invocation.Request.Input, err)
					}
					var page api.ExecutionLogsReadResult
					switch request.Stream {
					case "stdout":
						for idx, chunk := range testCase.logs[request.ActionID] {
							page.Chunks = append(page.Chunks, api.LogChunk{ActionID: request.ActionID, Stream: "stdout", Offset: uint64(idx), Sequence: uint64(idx + 1), Data: []byte(chunk)})
						}
					case "stderr":
						if testCase.stderrErr != nil {
							return api.Result{}, testCase.stderrErr
						}
						for idx, chunk := range testCase.stderrLogs[request.ActionID] {
							page.Chunks = append(page.Chunks, api.LogChunk{ActionID: request.ActionID, Stream: "stderr", Offset: uint64(idx), Sequence: uint64(idx + 1), Data: []byte(chunk)})
						}
						page.Truncated = testCase.stderrTruncated
					}
					body, _ = json.Marshal(page)
				default:
					t.Fatalf("unexpected operation %s", invocation.Operation)
				}
				return api.Result{Operation: invocation.Operation, Body: body}, nil
			}}
			ports, out, errOut := testPorts(transport)
			ports.Files.(*fakeFS).files[path] = document
			sleeps := 0
			ports.Sleep = func(time.Duration) { sleeps++ }
			code := cli.Run(context.Background(), testConfig(), []string{"run", path, "--input", "branch=main"}, ports)
			if code != testCase.wantCode {
				t.Fatalf("exit code = %d; want %d (stderr: %s)", code, testCase.wantCode, errOut.String())
			}
			if out.String() != testCase.wantOut {
				t.Fatalf("stdout = %q; want %q", out.String(), testCase.wantOut)
			}
			if !utf8.ValidString(errOut.String()) {
				t.Fatalf("stderr is not valid UTF-8: %q", errOut.String())
			}
			for _, want := range testCase.wantErr {
				if !strings.Contains(errOut.String(), want) {
					t.Fatalf("stderr = %q; want %q", errOut.String(), want)
				}
			}
			for _, unwanted := range testCase.wantNotErr {
				if strings.Contains(errOut.String(), unwanted) {
					t.Fatalf("stderr = %q; did not want %q", errOut.String(), unwanted)
				}
			}
			for substr, wantCount := range testCase.wantErrCounts {
				if got := strings.Count(errOut.String(), substr); got != wantCount {
					t.Fatalf("stderr count(%q) = %d; want %d (stderr: %q)", substr, got, wantCount, errOut.String())
				}
			}
			if sleeps != testCase.wantSleeps {
				t.Fatalf("sleeps = %d; want %d", sleeps, testCase.wantSleeps)
			}
			start := transport.recorded()[0]
			var input api.PipelineStartRequest
			if err := json.Unmarshal(start.Request.Input, &input); err != nil {
				t.Fatalf("pipeline.start input: %v", err)
			}
			if start.Operation != "pipeline.start" || start.Request.IdempotencyKey == "" || input.ProjectID != "shop" ||
				input.PipelineID != "" || string(input.YAML) != string(document) || input.Inputs["branch"] != "main" {
				t.Fatalf("start = %s %+v (key %q)", start.Operation, input, start.Request.IdempotencyKey)
			}
		})
	}

	t.Run("detach prints execution id and exits 0 immediately", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			args    []string
			output  cli.OutputFormat
			wantOut string
		}{
			{
				name:    "table mode --detach",
				args:    []string{"run", "--detach", path},
				output:  cli.OutputTable,
				wantOut: "exec-detach-1\n",
			},
			{
				name:    "table mode -d after file",
				args:    []string{"run", path, "-d"},
				output:  cli.OutputTable,
				wantOut: "exec-detach-1\n",
			},
			{
				name:    "json mode --detach",
				args:    []string{"run", "--detach", path},
				output:  cli.OutputJSON,
				wantOut: "{\"execution_id\":\"exec-detach-1\",\"version\":1}\n",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				transport := &scriptedTransport{respond: func(_ context.Context, _ int, invocation api.Invocation) (api.Result, error) {
					if invocation.Operation != "pipeline.start" {
						t.Fatalf("unexpected operation %s; --detach must not poll", invocation.Operation)
					}
					return api.Result{
						Operation: invocation.Operation,
						Body:      json.RawMessage(`{"execution_id":"exec-detach-1","version":1}`),
					}, nil
				}}
				ports, out, errOut := testPorts(transport)
				ports.Files.(*fakeFS).files[path] = document
				sleeps := 0
				ports.Sleep = func(time.Duration) { sleeps++ }
				cfg := testConfig()
				cfg.Output = tc.output
				if code := cli.Run(context.Background(), cfg, tc.args, ports); code != cli.ExitSuccess {
					t.Fatalf("exit code = %d; want %d (stderr: %s)", code, cli.ExitSuccess, errOut.String())
				}
				if out.String() != tc.wantOut {
					t.Fatalf("stdout = %q; want %q", out.String(), tc.wantOut)
				}
				if errOut.Len() != 0 {
					t.Fatalf("stderr = %q; want empty", errOut.String())
				}
				if sleeps != 0 {
					t.Fatalf("sleeps = %d; want 0", sleeps)
				}
				if got := len(transport.recorded()); got != 1 {
					t.Fatalf("invocations = %d; want 1", got)
				}
			})
		}
	})

	t.Run("interrupt names the execution left running", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		transport := &scriptedTransport{respond: func(ctx context.Context, _ int, invocation api.Invocation) (api.Result, error) {
			if invocation.Operation == "execution.inspect" {
				cancel()
				return api.Result{}, ctx.Err()
			}
			return api.Result{Operation: invocation.Operation, Body: json.RawMessage(`{"execution_id":"exec-1","version":1}`)}, nil
		}}
		ports, _, errOut := testPorts(transport)
		ports.Files.(*fakeFS).files[path] = document
		if code := cli.Run(ctx, testConfig(), []string{"run", path}, ports); code != cli.ExitFailure {
			t.Fatalf("exit code = %d; want %d", code, cli.ExitFailure)
		}
		if !strings.Contains(errOut.String(), "run interrupted: execution exec-1 is still running") {
			t.Fatalf("stderr = %q; want the interrupted execution", errOut.String())
		}
	})

	t.Run("missing file starts nothing", func(t *testing.T) {
		transport := &scriptedTransport{}
		ports, out, errOut := testPorts(transport)
		if code := cli.Run(context.Background(), testConfig(), []string{"run", path}, ports); code != cli.ExitFailure {
			t.Fatalf("exit code = %d; want %d", code, cli.ExitFailure)
		}
		if got := len(transport.recorded()); got != 0 {
			t.Fatalf("invocations = %d; want 0", got)
		}
		if out.Len() != 0 || !strings.Contains(errOut.String(), "cannot read pipeline file") {
			t.Fatalf("stdout = %q, stderr = %q; want only a file diagnostic", out.String(), errOut.String())
		}
	})
}

func numberedLines(count int) string {
	var builder strings.Builder
	for i := 1; i <= count; i++ {
		builder.WriteString("line ")
		builder.WriteString(strconv.Itoa(i))
		builder.WriteByte('\n')
	}
	return builder.String()
}

// preparationFailedBody is an execution.inspect body whose first container
// action failed activation preparation, so it never started, and whose second
// action was cancelled.
func preparationFailedBody(executionID string) string {
	return `{"execution_id":"` + executionID + `","state":"failed","version":5,"current_action":-1,"actions":[
		{"action_id":"act-1","index":0,"name":"use-secret","kind":"container","state":"failed","version":4},
		{"action_id":"act-2","index":1,"name":"next-step","kind":"container","state":"cancelled","version":2}],
	"failure":{"kind":"preparation","reason":"preparation_failed","detail":"not_found: secret \"DEMO_TOKEN\" is not stored in scope"},
	"cleanup":{"state":"complete"}}`
}

var _ client.Transport = (*scriptedTransport)(nil)

func TestRunPipelineRenderAndTemplates(t *testing.T) {
	fs := newFakeFS()
	fs.files["/repo/ci/verify.yaml"] = []byte("actions:\n  - name: verify\n    uses: kodema/verify-go@v1\n")

	sampleTemplates := []cli.PipelineTemplateSummary{
		{
			Ref:         "kodema/verify-go@v1",
			Name:        "kodema/verify-go@v1",
			Description: "Run Go verification via kodema step capture.",
			Kind:        "single",
			Params: []cli.PipelineTemplateParam{
				{Name: "image", Type: "string", Required: true, Description: "Digest-pinned Go image"},
				{Name: "command", Type: "string", Required: false, Default: "go test ./...", Description: "Verification command"},
			},
		},
	}
	sampleDetail := cli.PipelineTemplateDetail{
		Ref:         "kodema/verify-go@v1",
		Name:        "kodema/verify-go@v1",
		Description: "Run Go verification via kodema step capture.",
		Kind:        "single",
		Params:      sampleTemplates[0].Params,
		RawYAML:     "kind: template\nname: kodema/verify-go@v1\n",
	}

	var gotBaseDir string
	deps := cli.CommandDeps{
		RenderPipelineYAML: func(data []byte, localBaseDir string) ([]byte, error) {
			gotBaseDir = localBaseDir
			if strings.Contains(string(data), "bad-template") {
				return nil, fault.New(fault.InvalidInput, "unknown built-in pipeline template")
			}
			return []byte("actions:\n  - name: verify\n    image: registry.example.com/go@sha256:1111\n    commands:\n      - go test ./...\n"), nil
		},
		ListPipelineTemplates: func() []cli.PipelineTemplateSummary {
			return sampleTemplates
		},
		ShowPipelineTemplate: func(ref string) (cli.PipelineTemplateDetail, bool) {
			if ref == sampleDetail.Ref {
				return sampleDetail, true
			}
			return cli.PipelineTemplateDetail{}, false
		},
	}

	// 1. pipeline render succeeds offline (no client, no server config).
	t.Run("render offline", func(t *testing.T) {
		ports, out, errOut := testPorts(nil)
		ports.Files = fs
		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "render", "/repo/ci/verify.yaml"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; want 0 (stderr=%q)", code, errOut.String())
		}
		if gotBaseDir != "/repo/ci" {
			t.Errorf("localBaseDir = %q; want /repo/ci", gotBaseDir)
		}
		if !strings.Contains(out.String(), "go test ./...") {
			t.Errorf("stdout = %q; want rendered YAML", out.String())
		}
	})

	// 2. pipeline render surfaces renderer errors.
	t.Run("render error", func(t *testing.T) {
		fs.files["/repo/ci/bad.yaml"] = []byte("actions:\n  - name: verify\n    uses: bad-template\n")
		ports, _, errOut := testPorts(nil)
		ports.Files = fs
		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "render", "/repo/ci/bad.yaml"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want 1", code)
		}
		if !strings.Contains(errOut.String(), "unknown built-in pipeline template") {
			t.Fatalf("stderr = %q", errOut.String())
		}
	})

	// 3. pipeline templates table & json.
	t.Run("templates list table and json", func(t *testing.T) {
		ports, out, errOut := testPorts(nil)
		code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"pipeline", "templates"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("table exit = %d (stderr=%q)", code, errOut.String())
		}
		if !strings.Contains(out.String(), "kodema/verify-go@v1") || !strings.Contains(out.String(), "image") {
			t.Fatalf("table stdout = %q", out.String())
		}

		ports, out, errOut = testPorts(nil)
		code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "templates", "--output", "json"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("json exit = %d (stderr=%q)", code, errOut.String())
		}
		var payload struct {
			Templates []cli.PipelineTemplateSummary `json:"templates"`
		}
		if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
			t.Fatalf("decode templates json: %v\n%s", err, out.String())
		}
		if len(payload.Templates) != 1 || payload.Templates[0].Ref != "kodema/verify-go@v1" {
			t.Fatalf("templates json = %+v", payload.Templates)
		}
	})

	// 4. pipeline templates show table, --yaml, json, and not found.
	t.Run("templates show", func(t *testing.T) {
		ports, out, errOut := testPorts(nil)
		code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"pipeline", "templates", "show", "kodema/verify-go@v1"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("show table exit = %d (stderr=%q)", code, errOut.String())
		}
		if !strings.Contains(out.String(), "kodema/verify-go@v1") || !strings.Contains(out.String(), "PARAM") {
			t.Fatalf("show table stdout = %q", out.String())
		}

		ports, out, errOut = testPorts(nil)
		code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "templates", "show", "kodema/verify-go@v1", "--yaml"}, ports, deps)
		if code != cli.ExitSuccess || out.String() != sampleDetail.RawYAML {
			t.Fatalf("show --yaml = (%d, %q, %q)", code, out.String(), errOut.String())
		}

		ports, out, errOut = testPorts(nil)
		code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "templates", "show", "kodema/verify-go@v1", "--output", "json"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("show json exit = %d (stderr=%q)", code, errOut.String())
		}
		var detail cli.PipelineTemplateDetail
		if err := json.Unmarshal(out.Bytes(), &detail); err != nil || detail.Ref != "kodema/verify-go@v1" {
			t.Fatalf("show json = %+v (err=%v)", detail, err)
		}

		ports, _, errOut = testPorts(nil)
		code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "templates", "show", "kodema/missing@v1"}, ports, deps)
		if code != cli.ExitFailure || !strings.Contains(errOut.String(), "not found") {
			t.Fatalf("show missing = (%d, %q)", code, errOut.String())
		}
	})

	// 5. pipeline apply pre-renders templates before invoking pipeline.apply.
	t.Run("apply pre-renders templates", func(t *testing.T) {
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"pipeline_id":"pipe-1","version":1}`)}, nil
		}}
		ports, out, errOut := testPorts(transport)
		ports.Files = fs
		gotBaseDir = ""
		code := cli.RunWithDeps(context.Background(), testConfig(), []string{"pipeline", "apply", "/repo/ci/verify.yaml"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("apply exit = %d (stderr=%q, stdout=%q)", code, errOut.String(), out.String())
		}
		if gotBaseDir != "/repo/ci" {
			t.Errorf("apply localBaseDir = %q; want /repo/ci", gotBaseDir)
		}
		recorded := transport.recorded()
		if len(recorded) != 1 {
			t.Fatalf("invocations = %d; want 1", len(recorded))
		}
		var input pipelineInput
		if err := json.Unmarshal(recorded[0].Request.Input, &input); err != nil {
			t.Fatalf("decode apply input: %v", err)
		}
		if strings.Contains(string(input.YAML), "uses:") || !strings.Contains(string(input.YAML), "go test ./...") {
			t.Fatalf("applied YAML was not pre-rendered: %q", string(input.YAML))
		}
	})

	// 6. pipeline apply fails cleanly when pre-render fails without calling server.
	t.Run("apply pre-render failure skips server call", func(t *testing.T) {
		transport := &scriptedTransport{}
		ports, _, errOut := testPorts(transport)
		ports.Files = fs
		code := cli.RunWithDeps(context.Background(), testConfig(), []string{"pipeline", "apply", "/repo/ci/bad.yaml"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want 1", code)
		}
		if len(transport.recorded()) != 0 {
			t.Fatalf("server was called despite pre-render failure")
		}
		if !strings.Contains(errOut.String(), "unknown built-in pipeline template") {
			t.Fatalf("stderr = %q", errOut.String())
		}
	})

	// 7. kodema run pre-renders templates before invoking pipeline.start.
	t.Run("run pre-renders templates", func(t *testing.T) {
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"execution_id":"exec-run-tpl-1","version":1}`)}, nil
		}}
		ports, out, errOut := testPorts(transport)
		ports.Files = fs
		gotBaseDir = ""
		tableCfg := testConfig()
		tableCfg.Output = cli.OutputTable
		code := cli.RunWithDeps(context.Background(), tableCfg, []string{"run", "--detach", "/repo/ci/verify.yaml"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("run exit = %d (stderr=%q, stdout=%q)", code, errOut.String(), out.String())
		}
		if gotBaseDir != "/repo/ci" {
			t.Errorf("run localBaseDir = %q; want /repo/ci", gotBaseDir)
		}
		if strings.TrimSpace(out.String()) != "exec-run-tpl-1" {
			t.Errorf("run stdout = %q; want exec-run-tpl-1", out.String())
		}
		recorded := transport.recorded()
		if len(recorded) != 1 || recorded[0].Operation != "pipeline.start" {
			t.Fatalf("invocations = %+v; want single pipeline.start", recorded)
		}
		var req api.PipelineStartRequest
		if err := json.Unmarshal(recorded[0].Request.Input, &req); err != nil {
			t.Fatalf("decode pipeline.start input: %v", err)
		}
		if strings.Contains(string(req.YAML), "uses:") || !strings.Contains(string(req.YAML), "go test ./...") {
			t.Fatalf("run YAML was not pre-rendered: %q", string(req.YAML))
		}
	})

	// 8. kodema run fails cleanly when pre-render fails without calling server.
	t.Run("run pre-render failure skips server call", func(t *testing.T) {
		transport := &scriptedTransport{}
		ports, _, errOut := testPorts(transport)
		ports.Files = fs
		code := cli.RunWithDeps(context.Background(), testConfig(), []string{"run", "--detach", "/repo/ci/bad.yaml"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want 1", code)
		}
		if len(transport.recorded()) != 0 {
			t.Fatalf("server was called despite run pre-render failure")
		}
		if !strings.Contains(errOut.String(), "unknown built-in pipeline template") {
			t.Fatalf("stderr = %q", errOut.String())
		}
	})
}

// TestRunPipelineApplyAfterDeleteAndRollback pins issue #164: with a server
// enforcing durable idempotency receipts, deleting a pipeline and re-applying
// the identical YAML (or rolling back A -> B -> A) must commit fresh mutations
// rather than replaying historical receipts.
func TestRunPipelineApplyAfterDeleteAndRollback(t *testing.T) {
	type storedPipeline struct {
		id      string
		name    string
		yaml    string
		version uint64
	}
	receipts := make(map[string]api.Result)
	active := make(map[string]storedPipeline)
	nextID := 0

	transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		if inv.Request.IdempotencyKey != "" {
			if cached, ok := receipts[inv.Operation+":"+inv.Request.IdempotencyKey]; ok {
				return cached, nil
			}
		}
		switch inv.Operation {
		case "pipeline.apply":
			var in pipelineInput
			if err := json.Unmarshal(inv.Request.Input, &in); err != nil {
				return api.Result{}, err
			}
			cur, exists := active[in.Name]
			if !exists {
				nextID++
				cur = storedPipeline{
					id:      "pipeline-" + strconv.Itoa(nextID),
					name:    in.Name,
					yaml:    string(in.YAML),
					version: 1,
				}
			} else {
				cur.yaml = string(in.YAML)
				cur.version++
			}
			active[in.Name] = cur
			body, _ := json.Marshal(api.PipelineApplyResult{
				PipelineID: cur.id,
				Version:    cur.version,
			})
			res := api.Result{Operation: inv.Operation, Body: body}
			receipts[inv.Operation+":"+inv.Request.IdempotencyKey] = res
			return res, nil
		case "pipeline.delete":
			var req api.PipelineDeleteRequest
			if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
				return api.Result{}, err
			}
			for name, p := range active {
				if p.id == req.PipelineID {
					delete(active, name)
					body, _ := json.Marshal(api.PipelineDeleteResult{
						Version: p.version + 1,
					})
					res := api.Result{Operation: inv.Operation, Body: body}
					receipts[inv.Operation+":"+inv.Request.IdempotencyKey] = res
					return res, nil
				}
			}
			return api.Result{}, fault.New(fault.NotFound, "pipeline not found")
		case "pipeline.read":
			var req api.PipelineReadRequest
			if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
				return api.Result{}, err
			}
			for _, p := range active {
				if p.id == req.PipelineID {
					body, _ := json.Marshal(api.PipelineReadResult{
						PipelineID: p.id,
						Name:       p.name,
						Version:    p.version,
						YAML:       []byte(p.yaml),
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				}
			}
			return api.Result{}, fault.New(fault.NotFound, "pipeline not found")
		case "pipeline.list":
			items := make([]api.PipelineSummaryView, 0, len(active))
			for _, p := range active {
				items = append(items, api.PipelineSummaryView{
					PipelineID: p.id,
					Name:       p.name,
					Version:    p.version,
				})
			}
			body, _ := json.Marshal(api.PipelineListResult{Pipelines: items})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		default:
			t.Fatalf("unexpected operation %q", inv.Operation)
			return api.Result{}, nil
		}
	}}

	fs := newFakeFS()
	const filePath = "/repo/uc04-push-ci.yaml"
	fs.files[filePath] = []byte("version: v1\n")

	runApply := func() (string, uint64) {
		ports, out, errOut := testPorts(transport)
		ports.Files = fs
		code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "apply", filePath}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("pipeline apply exit = %d (stderr=%q)", code, errOut.String())
		}
		var res struct {
			PipelineID string `json:"pipeline_id"`
			Version    uint64 `json:"version"`
		}
		if err := json.Unmarshal(out.Bytes(), &res); err != nil {
			t.Fatalf("decode apply output %q: %v", out.String(), err)
		}
		return res.PipelineID, res.Version
	}

	// 1. Apply -> Delete -> Re-apply exact same file must recreate the pipeline.
	firstID, firstVer := runApply()
	if firstID != "pipeline-1" || firstVer != 1 {
		t.Fatalf("first apply = (%q, %d); want (pipeline-1, 1)", firstID, firstVer)
	}

	delPorts, _, delErr := testPorts(transport)
	if code := cli.Run(context.Background(), testConfig(), []string{"pipeline", "delete", firstID}, delPorts); code != cli.ExitSuccess {
		t.Fatalf("pipeline delete exit = %d (stderr=%q)", code, delErr.String())
	}
	if _, exists := active["uc04-push-ci"]; exists {
		t.Fatal("pipeline still active after delete")
	}

	secondID, secondVer := runApply()
	if secondID == firstID || secondID != "pipeline-2" || secondVer != 1 {
		t.Fatalf("re-apply after delete = (%q, %d); want recreated (pipeline-2, 1)", secondID, secondVer)
	}
	if cur, exists := active["uc04-push-ci"]; !exists || cur.id != secondID {
		t.Fatalf("active pipeline after re-apply = (%+v, %v); want %q", cur, exists, secondID)
	}

	// 2. Rollback A -> B -> A must restore A as version 3 instead of replaying version 1.
	fs.files[filePath] = []byte("version: v2\n")
	v2ID, v2Ver := runApply()
	if v2ID != secondID || v2Ver != 2 {
		t.Fatalf("apply v2 = (%q, %d); want (%q, 2)", v2ID, v2Ver, secondID)
	}
	fs.files[filePath] = []byte("version: v1\n")
	v3ID, v3Ver := runApply()
	if v3ID != secondID || v3Ver != 3 {
		t.Fatalf("rollback apply v1 = (%q, %d); want (%q, 3)", v3ID, v3Ver, secondID)
	}
	if got := active["uc04-push-ci"].yaml; got != "version: v1\n" {
		t.Fatalf("active YAML after rollback = %q; want version: v1\\n", got)
	}
}

func TestPipelineInit(t *testing.T) {
	t.Run("defaults offline with no server or project", func(t *testing.T) {
		fs := newFakeFS()
		ports, out, errOut := testPorts(nil)
		ports.Files = fs
		deps := cli.CommandDeps{
			Env: func(string) string { return "" },
		}

		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "init"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; want 0 (stderr=%q)", code, errOut.String())
		}
		for _, name := range []string{"coding-build.yaml", "coding-verify.yaml", "coding-delivery.yaml", "implement.yaml", "verify-and-merge.yaml", "build-and-publish.yaml", "README.md"} {
			p := filepath.Join(".kodema/pipelines", name)
			if len(fs.files[p]) == 0 {
				t.Fatalf("missing generated file %s (got keys=%v)", p, fs.files)
			}
		}
		if !strings.Contains(string(fs.files[filepath.Join(".kodema/pipelines", "implement.yaml")]), "  - repository\n") {
			t.Fatalf("default implement.yaml should keep repository required")
		}
		if !strings.Contains(out.String(), "kodema pipeline apply .kodema/pipelines") {
			t.Fatalf("stdout missing next-step hint:\n%s", out.String())
		}
	})

	t.Run("parameterized json output and conflict protection", func(t *testing.T) {
		fs := newFakeFS()
		ports, out, errOut := testPorts(nil)
		ports.Files = fs
		deps := cli.CommandDeps{
			Env: func(string) string { return "" },
		}

		customImg := "registry.example.com/tools/git@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{
			"pipeline", "init",
			"--dir", "ci/sdlc",
			"--project", "shop",
			"--repo", "shop/web",
			"--branch", "trunk",
			"--image", customImg,
			"--output", "json",
		}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; want 0 (stderr=%q)", code, errOut.String())
		}
		var payload struct {
			Dir        string   `json:"dir"`
			Project    string   `json:"project"`
			Repository string   `json:"repository"`
			ResourceID string   `json:"resource_id"`
			TargetRef  string   `json:"target_ref"`
			Image      string   `json:"image"`
			Files      []string `json:"files"`
		}
		if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
			t.Fatalf("decode json: %v\n%s", err, out.String())
		}
		if payload.Dir != "ci/sdlc" || payload.Project != "shop" || payload.Repository != "shop/web" ||
			payload.ResourceID != "git-shop-web" || payload.TargetRef != "refs/heads/trunk" ||
			payload.Image != customImg || len(payload.Files) != 7 {
			t.Fatalf("unexpected json payload: %+v", payload)
		}

		// Re-running without --force refuses to overwrite and leaves existing bytes untouched.
		sentinel := []byte("# user customized\n")
		fs.files["ci/sdlc/implement.yaml"] = sentinel
		ports, _, errOut = testPorts(nil)
		ports.Files = fs
		code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "init", "--dir", "ci/sdlc"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("expected conflict refusal exit 1, got %d", code)
		}
		if !strings.Contains(errOut.String(), "refusing to overwrite") || !strings.Contains(errOut.String(), "--force") {
			t.Fatalf("unexpected conflict stderr: %q", errOut.String())
		}
		if string(fs.files["ci/sdlc/implement.yaml"]) != string(sentinel) {
			t.Fatalf("existing file was overwritten despite refusal")
		}

		// Re-running with --force overwrites cleanly.
		ports, _, errOut = testPorts(nil)
		ports.Files = fs
		code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "init", "--dir", "ci/sdlc", "--force"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("--force exit = %d; want 0 (stderr=%q)", code, errOut.String())
		}
		if string(fs.files["ci/sdlc/implement.yaml"]) == string(sentinel) {
			t.Fatalf("--force did not overwrite existing file")
		}
	})

	t.Run("picks up active project from kodema use context file", func(t *testing.T) {
		fs := newFakeFS()
		fs.files["/cfg/context.json"] = []byte(`{"project":"payments"}`)
		ports, out, errOut := testPorts(nil)
		ports.Files = fs
		deps := cli.CommandDeps{
			ContextFile: "/cfg/context.json",
			Env:         func(string) string { return "" },
		}

		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "init", "--dir", "out", "--output", "json"}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		var payload struct {
			Project    string `json:"project"`
			Repository string `json:"repository"`
			ResourceID string `json:"resource_id"`
		}
		if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
			t.Fatalf("decode json: %v", err)
		}
		if payload.Project != "payments" || payload.Repository != "payments" || payload.ResourceID != "git-payments" {
			t.Fatalf("context-derived defaults = %+v; want payments/payments/git-payments", payload)
		}
	})

	t.Run("usage validation errors and help", func(t *testing.T) {
		fs := newFakeFS()
		deps := cli.CommandDeps{Env: func(string) string { return "" }}

		for _, tc := range []struct {
			name string
			args []string
		}{
			{name: "both dir and positional", args: []string{"pipeline", "init", "--dir", "a", "b"}},
			{name: "invalid branch ref", args: []string{"pipeline", "init", "--branch", "refs/tags/v1"}},
			{name: "invalid repo path", args: []string{"pipeline", "init", "--repo", "../escape"}},
			{name: "empty image flag", args: []string{"pipeline", "init", "--image", ""}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ports, _, _ := testPorts(nil)
				ports.Files = fs
				code := cli.RunWithDeps(context.Background(), cli.Config{}, tc.args, ports, deps)
				if code != cli.ExitUsage {
					t.Fatalf("args %v exit = %d; want %d", tc.args, code, cli.ExitUsage)
				}
			})
		}

		ports, out, errOut := testPorts(nil)
		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"pipeline", "init", "--help"}, ports, deps)
		if code != cli.ExitSuccess || !strings.Contains(out.String(), "kodema pipeline init") {
			t.Fatalf("help = (%d, %q, %q)", code, out.String(), errOut.String())
		}
	})
}
