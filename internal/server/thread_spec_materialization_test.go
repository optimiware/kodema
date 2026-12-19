package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/workspace"
	kernelengine "github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/id"
)

// Generic create-and-start predates the smaller execution.inspect field
// bounds. Neither storage nor a container's v1 file is a public projection.
func TestGenericCreateAndStartOutsideInspectBounds(t *testing.T) {
	for _, tc := range []struct {
		name, title, description, instruction, resource string
	}{
		{"long-title", strings.Repeat("t", 4097), "description", "task", ""},
		{"opaque-resource", "title", "description", "task", "org/repo"},
		{"long-body", "title", strings.Repeat("d", api.ThreadMaxBodyBytes+1), strings.Repeat("i", api.ThreadMaxBodyBytes+1), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newActivationFixture(t, nil)
			handler := fixture.environment.startApp(t).Handler()
			grantProjectEngineer(t, handler, "dev-admin-token")
			yaml := append([]byte("inputs: [instruction]\n"), activationPipeline(activationAction{name: "work"})...)
			applied := applyActivationPipeline(t, handler, "dev-project-token", yaml, "legacy")
			req := api.ThreadCreateAndStartRequest{
				Title: tc.title, Description: tc.description, PipelineID: applied.PipelineID,
				Inputs: map[string]string{"instruction": tc.instruction},
			}
			if tc.resource != "" {
				req.Metadata = map[string]string{"repository_resource_id": tc.resource}
			}
			rec, body, publicErr := restCall(t, handler, http.MethodPost,
				"/api/v1/projects/project-1/threads/create-and-start", "dev-project-token", req, nil, "legacy-start")
			if rec.Code != api.HTTPStatusSuccess {
				t.Fatalf("thread.create_and_start status=%d error=%+v", rec.Code, publicErr)
			}
			started := decodeBody[api.ThreadCreateAndStartResult](t, body)
			prepare := waitForActivationPrepares(t, fixture.runtime, 1)[0]
			mat, err := workspace.BuildMaterialization(t.Context(), prepare, workspace.MaterializationConfig{
				Scope: tenancy.Scope{TenantID: "dev-tenant", ProjectID: "project-1"},
			})
			if err != nil {
				t.Fatal(err)
			}
			var order workspace.TaskWorkOrder
			var input string
			for _, file := range mat.Files {
				if file.Path == workspace.InputRoot+"/instruction" {
					input = string(file.Data)
				}
				if file.Path == workspace.TaskWorkOrderPath {
					if err := json.Unmarshal(file.Data, &order); err != nil {
						t.Fatal(err)
					}
				}
			}
			if order.Version != 1 || order.ThreadID != started.ThreadID || order.Title != tc.title ||
				order.Description != tc.description || order.Instruction != tc.description ||
				order.RepositoryResourceID != "" || order.Metadata["repository_resource_id"] != tc.resource ||
				input != tc.instruction {
				t.Fatal("v1 materialization lost or promoted an ordinary input or metadata field")
			}
		})
	}
}

// TestTaskSpecMaterializationEndToEnd proves that task title, description, and
// metadata are snapshotted at admission and materialized under /kodema/thread/
// alongside /kodema/thread.json, stay pinned across later task edits, reflect
// edits on a subsequent reply's fresh execution, and stay completely absent
// for thread-free executions.
func TestTaskSpecMaterializationEndToEnd(t *testing.T) {
	t.Run("create_and_start materializes task spec and pins snapshot across edits", func(t *testing.T) {
		fixture := newActivationFixture(t, nil, "first")
		fixture.runtime.pauseExits()
		application := fixture.environment.startApp(t)
		handler := application.Handler()
		grantProjectEngineer(t, handler, "dev-admin-token")

		applied := applyActivationPipeline(t, handler, "dev-project-token", activationPipeline(
			activationAction{name: "first"},
			activationAction{name: "second"},
		), "task-spec-pipeline")

		recorder, result, publicError := restCall(t, handler, http.MethodPost,
			"/api/v1/projects/project-1/threads/create-and-start", "dev-project-token",
			api.ThreadCreateAndStartRequest{
				Title:       "Fix login race",
				Description: "Reproduce under -race -> stabilize token refresh.",
				Metadata:    map[string]string{"z": "last", "a": "first"},
				PipelineID:  applied.PipelineID,
			}, nil, "task-spec-create-and-start")
		if recorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("thread.create_and_start status=%d error=%+v", recorder.Code, publicError)
		}
		started := decodeBody[api.ThreadCreateAndStartResult](t, result)

		prepares := waitForActivationPrepares(t, fixture.runtime, 1)
		assertMaterializedTaskSpec(t, prepares[0], started.ThreadID,
			"Fix login race",
			"Reproduce under -race -> stabilize token refresh.",
			`{"a":"first","z":"last"}`,
			"[]",
		)

		// Mutate the task after admission; the already-admitted execution's
		// next action must still observe the admitted snapshot.
		expectedContent := uint64(1)
		editRecorder, _, editErr := restCall(t, handler, http.MethodPatch,
			"/api/v1/threads/"+started.ThreadID, "dev-project-token",
			api.ThreadEditRequest{
				Title:       "Mutated title after admission",
				Description: "Mutated description after admission",
				Metadata:    map[string]string{"mutated": "yes"},
			}, &expectedContent, "task-spec-edit-after-admission")
		if editRecorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("thread.edit status=%d error=%+v", editRecorder.Code, editErr)
		}

		fixture.runtime.releaseExits()
		prepares = waitForActivationPrepares(t, fixture.runtime, 2)
		if prepares[1].ActionName != "second" {
			t.Fatalf("second prepare action = %q; want second", prepares[1].ActionName)
		}
		assertMaterializedTaskSpec(t, prepares[1], started.ThreadID,
			"Fix login race",
			"Reproduce under -race -> stabilize token refresh.",
			`{"a":"first","z":"last"}`,
			"[]",
		)
		if !bytes.Equal(prepares[0].TaskFiles[workspace.TaskWorkOrderFile], prepares[1].TaskFiles[workspace.TaskWorkOrderFile]) {
			t.Fatal("editing the thread changed the legacy work order between actions")
		}
		rec, res, publicErr := restCall(t, handler, http.MethodGet, "/api/v1/executions/"+started.ExecutionID, "dev-project-token", nil, nil, "")
		if rec.Code != api.HTTPStatusSuccess {
			t.Fatalf("execution.inspect: %v", publicErr)
		}
		inspected := decodeBody[api.ExecutionInspectResult](t, res)
		if inspected.WorkOrder == nil || inspected.WorkOrder.Version != 0 || inspected.WorkOrder.Title != "Fix login race" ||
			inspected.WorkOrder.Pin() != nil || len(inspected.InputBindings) != 0 {
			t.Fatalf("legacy inspection changed: %+v", inspected.WorkOrder)
		}
	})

	t.Run("start with empty metadata/description and reply picks up edited task spec", func(t *testing.T) {
		fixture := newActivationFixture(t, nil)
		application := fixture.environment.startApp(t)
		handler := application.Handler()
		grantRecorder, _, grantErr := restCall(t, handler, http.MethodPut,
			"/api/v1/projects/project-1/memberships/admin-1", "dev-admin-token",
			api.MembershipGrantRequest{Roles: []string{"admin", "engineer", "reviewer"}}, nil, "membership-bootstrap-reviewer")
		if grantRecorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("membership.grant status=%d error=%+v", grantRecorder.Code, grantErr)
		}

		applied := applyActivationPipeline(t, handler, "dev-project-token", activationPipeline(
			activationAction{name: "work"},
		), "task-spec-handoff-pipeline")

		createRecorder, createResult, createErr := restCall(t, handler, http.MethodPost,
			"/api/v1/projects/project-1/threads", "dev-project-token",
			api.ThreadCreateRequest{
				Title:      "Minimal task",
				PipelineID: applied.PipelineID,
			}, nil, "task-spec-create")
		if createRecorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("thread.create status=%d error=%+v", createRecorder.Code, createErr)
		}
		created := decodeBody[api.ThreadCreateResult](t, createResult)

		expectedLifecycle := uint64(1)
		startRecorder, startResult, startErr := restCall(t, handler, http.MethodPost,
			"/api/v1/threads/"+created.ThreadID+"/start", "dev-project-token",
			api.ThreadStartRequest{}, &expectedLifecycle, "task-spec-start")
		if startRecorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("thread.start status=%d error=%+v", startRecorder.Code, startErr)
		}
		started := decodeBody[api.ThreadStartResult](t, startResult)

		prepares := waitForActivationPrepares(t, fixture.runtime, 1)
		assertMaterializedTaskSpec(t, prepares[0], created.ThreadID, "Minimal task", "", "{}", "[]")
		// Wait for the running observation to settle before thread.ask cancels
		// the execution so CheckExecutionVersion does not race startup.
		waitForStableExecutionVersion(t, handler, "dev-project-token", started.ExecutionID)

		// Ask a question (cancelling the first execution), then edit the task,
		// then reply so the fresh execution snapshots the edited title,
		// description, metadata, and the updated conversation.
		askVersion := started.LifecycleVersion
		askRecorder, askResult, askErr := restCall(t, handler, http.MethodPost,
			"/api/v1/threads/"+created.ThreadID+"/ask", "dev-project-token",
			api.ThreadAskRequest{
				Question:   "Which branch should we target?",
				Assignment: "role/reviewer",
			}, &askVersion, "task-spec-ask")
		if askRecorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("thread.ask status=%d error=%+v", askRecorder.Code, askErr)
		}
		asked := decodeBody[api.ThreadAskResult](t, askResult)

		// Confirm the cancelled predecessor execution is stopped AND its
		// cleanup transition has settled so thread.reply's CheckExecutionVersion
		// guard does not race background cleanup.
		eventually(t, 5*time.Second, func() bool {
			rec, res, _ := restCall(t, handler, http.MethodGet,
				"/api/v1/executions/"+started.ExecutionID, "dev-project-token", nil, nil, "")
			if rec.Code != api.HTTPStatusSuccess {
				return false
			}
			var inspected api.ExecutionInspectResult
			if err := json.Unmarshal(res.Body, &inspected); err != nil {
				return false
			}
			return inspected.State == "cancelled" && inspected.Cleanup.State != "pending"
		})
		waitForStableExecutionVersion(t, handler, "dev-project-token", started.ExecutionID)

		editVersion := uint64(1)
		editRecorder, _, editErr := restCall(t, handler, http.MethodPatch,
			"/api/v1/threads/"+created.ThreadID, "dev-project-token",
			api.ThreadEditRequest{
				Title:       "Targeted task",
				Description: "Target release-1 branch.",
				Metadata:    map[string]string{"branch": "release-1"},
			}, &editVersion, "task-spec-edit-before-reply")
		if editRecorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("thread.edit status=%d error=%+v", editRecorder.Code, editErr)
		}

		replyVersion := asked.LifecycleVersion
		replyRecorder, _, replyErr := restCall(t, handler, http.MethodPost,
			"/api/v1/threads/"+created.ThreadID+"/reply", "dev-project-token",
			api.ThreadReplyRequest{
				QuestionID:              asked.QuestionID,
				ExpectedQuestionVersion: 1,
				Answer:                  "Use release-1.",
			}, &replyVersion, "task-spec-reply")
		if replyRecorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("thread.reply status=%d error=%+v", replyRecorder.Code, replyErr)
		}

		prepares = waitForActivationPrepares(t, fixture.runtime, 2)
		assertMaterializedTaskSpec(t, prepares[1], created.ThreadID,
			"Targeted task",
			"Target release-1 branch.",
			`{"branch":"release-1"}`,
			"",
		)
		var messages []struct {
			Body string `json:"body"`
		}
		if err := json.Unmarshal(prepares[1].Task, &messages); err != nil {
			t.Fatalf("reply /kodema/thread.json is not valid JSON array: %v (%s)", err, prepares[1].Task)
		}
		if len(messages) != 2 || messages[0].Body != "Which branch should we target?" || messages[1].Body != "Use release-1." {
			t.Fatalf("reply /kodema/thread.json messages = %+v; want question + answer", messages)
		}
	})

	t.Run("thread-free pipeline.start omits task.json and /kodema/thread/", func(t *testing.T) {
		fixture := newActivationFixture(t, nil)
		application := fixture.environment.startApp(t)
		handler := application.Handler()
		grantProjectEngineer(t, handler, "dev-admin-token")

		applied := applyActivationPipeline(t, handler, "dev-project-token", activationPipeline(
			activationAction{name: "run"},
		), "thread-free-pipeline")

		version := applied.Version
		startRecorder, _, startErr := restCall(t, handler, http.MethodPost,
			"/api/v1/projects/project-1/pipelines/"+applied.PipelineID+"/start", "dev-project-token",
			api.PipelineStartRequest{}, &version, "thread-free-start")
		if startRecorder.Code != api.HTTPStatusSuccess {
			t.Fatalf("pipeline.start status=%d error=%+v", startRecorder.Code, startErr)
		}

		prepares := waitForActivationPrepares(t, fixture.runtime, 1)
		prepare := prepares[0]
		if prepare.ThreadID != "" || prepare.Task != nil || len(prepare.TaskFiles) != 0 {
			t.Fatalf("thread-free prepare carried task context: id=%q task=%v taskFiles=%v",
				prepare.ThreadID, prepare.Task, prepare.TaskFiles)
		}
		materialization, err := workspace.BuildMaterialization(context.Background(), prepare, workspace.MaterializationConfig{
			Scope: tenancy.Scope{TenantID: "dev-tenant", ProjectID: "project-1"},
		})
		if err != nil {
			t.Fatalf("BuildMaterialization thread-free: %v", err)
		}
		for _, file := range materialization.Files {
			if file.Path == workspace.TaskPath || strings.HasPrefix(file.Path, workspace.TaskRoot+"/") {
				t.Fatalf("thread-free materialization unexpectedly contains %q", file.Path)
			}
		}
	})
}

func assertMaterializedTaskSpec(
	t *testing.T,
	request kernelengine.PrepareRequest,
	wantThreadID, wantTitle, wantDescription, wantMetadataJSON, wantConversation string,
) {
	t.Helper()
	if request.ThreadID != id.ThreadID(wantThreadID) {
		t.Fatalf("prepare task id = %q; want %q", request.ThreadID, wantThreadID)
	}
	materialization, err := workspace.BuildMaterialization(context.Background(), request, workspace.MaterializationConfig{
		Scope: tenancy.Scope{TenantID: "dev-tenant", ProjectID: "project-1"},
	})
	if err != nil {
		t.Fatalf("BuildMaterialization: %v", err)
	}
	files := make(map[string]workspace.File, len(materialization.Files))
	for _, file := range materialization.Files {
		files[file.Path] = file
	}
	checkFile := func(path, want string) {
		t.Helper()
		file, ok := files[path]
		if !ok {
			t.Fatalf("materialization missing %q", path)
		}
		if file.Mode != 0o444 {
			t.Fatalf("%s mode = %#o; want 0444", path, file.Mode)
		}
		if string(file.Data) != want {
			t.Fatalf("%s = %q; want %q", path, file.Data, want)
		}
	}
	if wantConversation != "" {
		checkFile(workspace.TaskPath, wantConversation)
	} else if _, ok := files[workspace.TaskPath]; !ok {
		t.Fatalf("materialization missing %q", workspace.TaskPath)
	}
	checkFile(workspace.TaskTitlePath, wantTitle)
	checkFile(workspace.TaskDescriptionPath, wantDescription)
	checkFile(workspace.ThreadMetadataPath, wantMetadataJSON)
	legacy := files[workspace.TaskWorkOrderPath]
	var order api.ExecutionWorkOrder
	if err := json.Unmarshal(legacy.Data, &order); err != nil || legacy.Mode != 0o444 ||
		order.Version != 1 || order.ThreadID != wantThreadID || order.Title != wantTitle ||
		order.Description != wantDescription || order.Pin() != nil {
		t.Fatalf("legacy work order = %s, error = %v", legacy.Data, err)
	}

	specFile, ok := files[workspace.TaskSpecPath]
	if !ok {
		t.Fatalf("materialization missing %q", workspace.TaskSpecPath)
	}
	if specFile.Mode != 0o444 {
		t.Fatalf("%s mode = %#o; want 0444", workspace.TaskSpecPath, specFile.Mode)
	}
	var spec struct {
		ID          string            `json:"id"`
		Title       string            `json:"title"`
		Description string            `json:"description"`
		Metadata    map[string]string `json:"metadata"`
	}
	if err := json.Unmarshal(specFile.Data, &spec); err != nil {
		t.Fatalf("unmarshal %s: %v (%s)", workspace.TaskSpecPath, err, specFile.Data)
	}
	if spec.ID != wantThreadID || spec.Title != wantTitle || spec.Description != wantDescription {
		t.Fatalf("spec.json = %+v; want id=%q title=%q description=%q", spec, wantThreadID, wantTitle, wantDescription)
	}
	var wantMeta map[string]string
	if err := json.Unmarshal([]byte(wantMetadataJSON), &wantMeta); err != nil {
		t.Fatalf("unmarshal want metadata: %v", err)
	}
	if len(spec.Metadata) != len(wantMeta) {
		t.Fatalf("spec.json metadata = %+v; want %+v", spec.Metadata, wantMeta)
	}
	for k, v := range wantMeta {
		if spec.Metadata[k] != v {
			t.Fatalf("spec.json metadata[%q] = %q; want %q", k, spec.Metadata[k], v)
		}
	}
}
