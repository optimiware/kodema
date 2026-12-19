package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestReconcileManagedReceiveDispatch(t *testing.T) {
	r := &dispatchRecorder{}
	var stdout, stderr bytes.Buffer
	args := []string{"git", "reconcile-managed-receive", "--help"}
	if code := run(t.Context(), args, &stdout, &stderr, deps{gitReconcileManaged: r.runner("offline")}); code != 0 ||
		!reflect.DeepEqual(r.calls, []string{"offline"}) {
		t.Fatalf("dispatch: %d %v", code, r.calls)
	}
	if code := run(t.Context(), args, &stdout, &stderr, defaultDeps()); code != 0 || !strings.Contains(stderr.String(), "confirmed-stopped") {
		t.Fatal(stderr.String())
	}
	if code := run(t.Context(), args[:2], &stdout, &stderr, defaultDeps()); code != 2 {
		t.Fatalf("missing confirmation: %d", code)
	}
}
