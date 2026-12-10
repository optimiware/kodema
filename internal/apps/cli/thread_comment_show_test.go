package cli_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
)

func TestCLITaskComment(t *testing.T) {
	t.Run("positional body and repeatable refs in text and json output", func(t *testing.T) {
		const kvRef = "kv://kv:sha256:1111111111111111111111111111111111111111111111111111111111111111"
		const wantKVRef = "kv://sha256:1111111111111111111111111111111111111111111111111111111111111111"
		const branchRef = "branch://refs/heads/work/task-1"

		var gotReq api.ThreadCommentRequest
		var gotExpected *uint64
		var gotKey string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID:         "task-1",
					Title:            "Thread task",
					State:            "open",
					ContentVersion:   4,
					LifecycleVersion: 2,
					Initiator:        "oidc-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				_ = json.Unmarshal(inv.Request.Input, &gotReq)
				gotExpected = inv.Request.ExpectedVersion
				gotKey = inv.Request.IdempotencyKey
				body, _ := json.Marshal(api.ThreadCommentResult{
					ContentVersion:   5,
					LifecycleVersion: 2,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		cfg := testConfig()
		ports, out, errOut := testPorts(transport)
		code := cli.Run(context.Background(), cfg, []string{
			"thread", "comment", "task-1", "Looks good to ship",
			"--ref", kvRef,
			"--ref", branchRef,
			"-p", "demo",
			"--output", "text",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if gotReq.ThreadID != "task-1" || gotReq.Body != "Looks good to ship" {
			t.Fatalf("thread.comment request = %+v", gotReq)
		}
		if len(gotReq.References) != 2 || gotReq.References[0] != wantKVRef || gotReq.References[1] != branchRef {
			t.Fatalf("thread.comment refs = %v; want [%s %s]", gotReq.References, wantKVRef, branchRef)
		}
		if gotExpected == nil || *gotExpected != 4 {
			t.Fatalf("expected_version = %v; want 4", gotExpected)
		}
		if gotKey == "" {
			t.Fatal("expected auto-generated idempotency key")
		}
		if !strings.Contains(out.String(), "thread_id\ttask-1") || !strings.Contains(out.String(), "content_version\t5") {
			t.Fatalf("text output = %q; want thread_id and content_version", out.String())
		}

		// JSON output mode
		portsJSON, outJSON, errJSON := testPorts(transport)
		code = cli.Run(context.Background(), cfg, []string{
			"thread", "comment", "task-1", "JSON check", "--output", "json",
		}, portsJSON)
		if code != cli.ExitSuccess {
			t.Fatalf("json exit = %d; stderr=%q", code, errJSON.String())
		}
		var parsed api.ThreadCommentResult
		if err := json.Unmarshal([]byte(strings.TrimSpace(outJSON.String())), &parsed); err != nil {
			t.Fatalf("unmarshal json output %q: %v", outJSON.String(), err)
		}
		if parsed.ContentVersion != 5 || parsed.LifecycleVersion != 2 {
			t.Fatalf("parsed json = %+v; want content=5 lifecycle=2", parsed)
		}
	})

	t.Run("stdin body strips single trailing newline and preserves multiline content", func(t *testing.T) {
		var gotReq api.ThreadCommentRequest
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-2", Title: "T", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				_ = json.Unmarshal(inv.Request.Input, &gotReq)
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		cfg := testConfig()
		ports, _, errOut := testPorts(transport)
		ports.In = strings.NewReader("line one\nline two\n")
		code := cli.Run(context.Background(), cfg, []string{"thread", "comment", "task-2", "--stdin"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if gotReq.Body != "line one\nline two" {
			t.Fatalf("stdin body = %q; want %q", gotReq.Body, "line one\nline two")
		}
	})

	t.Run("retries up to 3 times on version_conflict using fresh ContentVersion", func(t *testing.T) {
		readCalls := 0
		commentCalls := 0
		var seenVersions []uint64
		var seenKeys []string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				readCalls++
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID:         "task-3",
					Title:            "Contended",
					State:            "open",
					ContentVersion:   uint64(readCalls),
					LifecycleVersion: 1,
					Initiator:        "oidc-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				commentCalls++
				if inv.Request.ExpectedVersion != nil {
					seenVersions = append(seenVersions, *inv.Request.ExpectedVersion)
				}
				seenKeys = append(seenKeys, inv.Request.IdempotencyKey)
				if commentCalls <= 3 {
					return api.Result{}, &api.Error{Code: api.CodeVersionConflict, Message: "stale content version"}
				}
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 5, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		cfg := testConfig()
		cfg.Output = cli.OutputTable
		ports, out, errOut := testPorts(transport)
		code := cli.Run(context.Background(), cfg, []string{"thread", "comment", "task-3", "retry me"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if readCalls != 4 || commentCalls != 4 {
			t.Fatalf("calls read=%d comment=%d; want 4 each (initial + 3 retries)", readCalls, commentCalls)
		}
		if len(seenVersions) != 4 || seenVersions[0] != 1 || seenVersions[1] != 2 || seenVersions[2] != 3 || seenVersions[3] != 4 {
			t.Fatalf("seen expected versions = %v; want [1 2 3 4]", seenVersions)
		}
		for i := 1; i < len(seenKeys); i++ {
			if seenKeys[i] != seenKeys[0] {
				t.Fatalf("idempotency key drifted across retries: %v", seenKeys)
			}
		}
		if !strings.Contains(out.String(), "content_version\t5") {
			t.Fatalf("output = %q; want content_version 5", out.String())
		}
	})

	t.Run("fails cleanly when version_conflict persists past 3 retries", func(t *testing.T) {
		commentCalls := 0
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-4", Title: "T", State: "open", ContentVersion: uint64(commentCalls + 1), LifecycleVersion: 1, Initiator: "oidc-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				commentCalls++
				return api.Result{}, &api.Error{Code: api.CodeVersionConflict, Message: "conflict"}
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		cfg := testConfig()
		ports, _, errOut := testPorts(transport)
		code := cli.Run(context.Background(), cfg, []string{"thread", "comment", "task-4", "still failing"}, ports)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want %d", code, cli.ExitFailure)
		}
		if commentCalls != 4 {
			t.Fatalf("commentCalls = %d; want 4", commentCalls)
		}
		if !strings.Contains(errOut.String(), "conflict") {
			t.Fatalf("stderr = %q; want conflict error", errOut.String())
		}
	})

	t.Run("rejects ambiguous, empty, or client-invalid comment usage with ExitUsage", func(t *testing.T) {
		cfg := testConfig()
		oversizedBody := strings.Repeat("a", api.MaxRequestBytes+10)
		for _, args := range [][]string{
			{"thread", "comment"},
			{"thread", "comment", "task-1"},
			{"thread", "comment", "task-1", "inline", "--stdin"},
			{"thread", "comment", "task-1", "   "},
			{"thread", "comment", "task-1", "hello", "--idempotency-key", "invalid key with spaces"},
			{"thread", "comment", "task-1", oversizedBody},
		} {
			ports, _, _ := testPorts(nil)
			if code := cli.Run(context.Background(), cfg, args, ports); code != cli.ExitUsage {
				t.Errorf("args %v exit = %d; want %d", args, code, cli.ExitUsage)
			}
		}
	})
}

func TestCLITaskShowThreadAndExpandRefs(t *testing.T) {
	transcriptPayload := `{"mode":"chat","status":"completed","response":"All clear"}`
	sum := sha256.Sum256([]byte(transcriptPayload))
	goodKey := api.KVKeyPrefix + hex.EncodeToString(sum[:])
	const missingKey = "kv:sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	t1 := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 8, 10, 5, 0, 0, time.UTC)

	taskBody, _ := json.Marshal(api.ThreadReadResult{
		ThreadID:         "task-thread-1",
		Title:            "Shared task thread",
		Description:      "Discuss and implement",
		State:            "open",
		ContentVersion:   3,
		LifecycleVersion: 1,
		Initiator:        "oidc-alice",
		// Deliberately out of chronological order to verify sorting.
		Messages: []api.ThreadMessage{
			{
				Author: "svc-opencode",
				At:     t2,
				Body:   "Implemented changes.\nAll tests pass.",
				References: []string{
					"kv://" + goodKey,
					"kv://" + missingKey,
					"kv://not-a-valid-key",
					"branch://refs/heads/work/task-thread-1",
					"commit://deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
				},
			},
			{
				Author: "oidc-alice",
				At:     t1,
				Body:   "Please inspect the auth middleware.",
			},
		},
	})

	kvGetBody, _ := json.Marshal(api.KVGetResult{
		Key:         goodKey,
		ProjectID:   "demo",
		SizeBytes:   int64(len(transcriptPayload)),
		ContentType: "application/json",
		CreatedBy:   "svc-opencode",
		DataBase64:  base64.StdEncoding.EncodeToString([]byte(transcriptPayload)),
		CreatedAt:   t2,
	})

	t.Run("renders chronological thread without fetching KV when --expand-refs is omitted", func(t *testing.T) {
		kvCalls := 0
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				return api.Result{Operation: inv.Operation, Body: taskBody}, nil
			case "thread.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"threads":[]}`)}, nil
			case "kv.get":
				kvCalls++
				return api.Result{Operation: inv.Operation, Body: kvGetBody}, nil
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		cfg := testConfig()
		cfg.Project = "demo"
		cfg.Output = cli.OutputTable
		ports, out, errOut := testPorts(transport)
		code := cli.Run(context.Background(), cfg, []string{"thread", "show", "task-thread-1"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if kvCalls != 0 {
			t.Fatalf("kv.get calls = %d; want 0 without --expand-refs", kvCalls)
		}
		rendered := out.String()
		idxFirst := strings.Index(rendered, "[2026-12-08T10:00:00Z] oidc-alice: Please inspect the auth middleware.")
		idxSecond := strings.Index(rendered, "[2026-12-08T10:05:00Z] svc-opencode: Implemented changes.")
		if idxFirst < 0 || idxSecond < 0 || idxFirst >= idxSecond {
			t.Fatalf("messages not rendered in chronological order:\n%s", rendered)
		}
		for _, want := range []string{
			"  All tests pass.",
			"  refs:",
			"    kv://" + goodKey,
			"    branch://refs/heads/work/task-thread-1",
			"    commit://deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
		} {
			if !strings.Contains(rendered, want) {
				t.Errorf("task show output missing %q:\n%s", want, rendered)
			}
		}
	})

	t.Run("expands kv:// refs inline and handles missing or invalid refs gracefully", func(t *testing.T) {
		var fetchedKeys []string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				return api.Result{Operation: inv.Operation, Body: taskBody}, nil
			case "thread.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"threads":[]}`)}, nil
			case "kv.get":
				var req api.KVGetRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				fetchedKeys = append(fetchedKeys, req.Key)
				if req.Key == goodKey {
					return api.Result{Operation: inv.Operation, Body: kvGetBody}, nil
				}
				return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "kv object not found"}
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		cfg := testConfig()
		cfg.Output = cli.OutputTable
		ports, out, errOut := testPorts(transport)
		code := cli.Run(context.Background(), cfg, []string{
			"thread", "show", "task-thread-1", "--expand-refs", "-p", "demo",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if len(fetchedKeys) != 2 {
			t.Fatalf("fetchedKeys = %v; want 2 valid KV keys", fetchedKeys)
		}
		rendered := out.String()
		for _, want := range []string{
			transcriptPayload,
			"[unavailable: kv object not found]",
			"[unavailable: invalid KV reference]",
			"branch://refs/heads/work/task-thread-1",
		} {
			if !strings.Contains(rendered, want) {
				t.Errorf("expanded task show missing %q:\n%s", want, rendered)
			}
		}
	})

	t.Run("binary guard, ANSI sanitization, and CRLF thread lines", func(t *testing.T) {
		nulData := []byte("prefix\x00suffix")
		nulSum := sha256.Sum256(nulData)
		nulKey := api.KVKeyPrefix + hex.EncodeToString(nulSum[:])

		octetData := []byte("looks-like-utf8-but-octet-stream")
		octetSum := sha256.Sum256(octetData)
		octetKey := api.KVKeyPrefix + hex.EncodeToString(octetSum[:])

		ansiData := []byte("status: \x1b[31mRED\x1b[0m\x07\tindented\r\nsecond line\r\n")
		ansiSum := sha256.Sum256(ansiData)
		ansiKey := api.KVKeyPrefix + hex.EncodeToString(ansiSum[:])

		crlfTaskBody, _ := json.Marshal(api.ThreadReadResult{
			ThreadID:         "task-guard-1",
			Title:            "Guard checks",
			State:            "open",
			ContentVersion:   2,
			LifecycleVersion: 1,
			Initiator:        "oidc-alice",
			Messages: []api.ThreadMessage{{
				Author: "oidc-alice",
				At:     t1,
				Body:   "first CRLF line\r\nsecond CRLF line\r\n",
				References: []string{
					"kv://" + nulKey,
					"kv://" + octetKey,
					"kv://" + ansiKey,
				},
			}},
		})

		kvResponses := map[string]api.KVGetResult{
			nulKey: {
				Key: nulKey, ProjectID: "demo", SizeBytes: int64(len(nulData)),
				ContentType: "text/plain", CreatedBy: "oidc-alice",
				DataBase64: base64.StdEncoding.EncodeToString(nulData), CreatedAt: t1,
			},
			octetKey: {
				Key: octetKey, ProjectID: "demo", SizeBytes: int64(len(octetData)),
				ContentType: "application/octet-stream", CreatedBy: "oidc-alice",
				DataBase64: base64.StdEncoding.EncodeToString(octetData), CreatedAt: t1,
			},
			ansiKey: {
				Key: ansiKey, ProjectID: "demo", SizeBytes: int64(len(ansiData)),
				ContentType: "text/plain; charset=utf-8", CreatedBy: "oidc-alice",
				DataBase64: base64.StdEncoding.EncodeToString(ansiData), CreatedAt: t1,
			},
		}

		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				return api.Result{Operation: inv.Operation, Body: crlfTaskBody}, nil
			case "kv.get":
				var req api.KVGetRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				res, ok := kvResponses[req.Key]
				if !ok {
					return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "missing"}
				}
				b, _ := json.Marshal(res)
				return api.Result{Operation: inv.Operation, Body: b}, nil
			case "thread.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"threads":[]}`)}, nil
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		cfg := testConfig()
		cfg.Output = cli.OutputTable
		ports, out, errOut := testPorts(transport)
		code := cli.Run(context.Background(), cfg, []string{
			"thread", "show", "task-guard-1", "--expand-refs", "-p", "demo",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		rendered := out.String()

		if strings.Contains(rendered, "\r") {
			t.Errorf("rendered output still contains raw CR bytes:\n%q", rendered)
		}
		if !strings.Contains(rendered, "oidc-alice: first CRLF line\n  second CRLF line\n") {
			t.Errorf("CRLF thread body not cleanly rendered:\n%q", rendered)
		}
		if strings.Contains(rendered, "prefix\x00suffix") || !strings.Contains(rendered, "[binary content: 13 bytes]") {
			t.Errorf("NUL-byte KV payload was not treated as binary:\n%s", rendered)
		}
		if strings.Contains(rendered, "looks-like-utf8-but-octet-stream") || !strings.Contains(rendered, "[binary content: 32 bytes]") {
			t.Errorf("application/octet-stream KV payload was not treated as binary:\n%s", rendered)
		}
		if strings.Contains(rendered, "\x1b") || strings.Contains(rendered, "\x07") {
			t.Errorf("ANSI/C0 control bytes leaked unsanitized to stdout:\n%q", rendered)
		}
		if !strings.Contains(rendered, `status: \x1b[31mRED\x1b[0m\x07`+"\tindented") {
			t.Errorf("ANSI/C0 sanitization did not escape controls while preserving tab:\n%q", rendered)
		}
	})

	t.Run("task comment and task show help topics render cleanly", func(t *testing.T) {
		for _, args := range [][]string{
			{"thread", "--help"},
			{"thread", "comment", "--help"},
			{"thread", "show", "--help"},
		} {
			ports, out, errOut := testPorts(nil)
			if code := cli.Run(context.Background(), cli.Config{}, args, ports); code != cli.ExitSuccess {
				t.Fatalf("%v exit=%d stderr=%q", args, code, errOut.String())
			}
			if strings.TrimSpace(out.String()) == "" {
				t.Fatalf("%v produced empty help", args)
			}
		}
	})
}
