package nats_test

import (
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/adapter/integration/nats"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
)

// TestSubjectScopeCommandAndWildcardRefusal pins the scope-qualified subject
// grammar: exactly one scope per subject, no wildcard, no command-style suffix,
// and an injective project encoding.
func TestSubjectScopeCommandAndWildcardRefusal(t *testing.T) {
	project := testScope()
	tenant := tenancy.Scope{TenantID: project.TenantID}

	projectEvents, err := nats.EventSubject(project)
	if err != nil {
		t.Fatalf("EventSubject(project): %v", err)
	}
	if got, want := string(projectEvents), "kodema.v1.tenant-a.project-1.events"; got != want {
		t.Fatalf("project event subject = %q; want %q", got, want)
	}
	tenantEvents, err := nats.EventSubject(tenant)
	if err != nil {
		t.Fatalf("EventSubject(tenant): %v", err)
	}
	if got, want := string(tenantEvents), "kodema.v1.tenant-a._.events"; got != want {
		t.Fatalf("tenant event subject = %q; want %q", got, want)
	}
	if projectEvents == tenantEvents {
		t.Fatal("project and tenant-wide event subjects collide")
	}

	// The tenant-wide placeholder is not an encodable project id.
	placeholder := tenancy.Scope{TenantID: project.TenantID, ProjectID: nats.TenantWideProject}
	builders := []struct {
		name  string
		build func() (nats.Subject, error)
	}{
		{"event", func() (nats.Subject, error) { return nats.EventSubject(placeholder) }},
		{"invalidation", func() (nats.Subject, error) { return nats.InvalidationSubject(placeholder) }},
		{"log", func() (nats.Subject, error) {
			return nats.LogSubject(placeholder, id.ExecutionID("exec-1"))
		}},
		{"ingress", func() (nats.Subject, error) { return nats.IngressSubject(placeholder) }},
		{"thread", func() (nats.Subject, error) {
			return nats.ThreadSubject(placeholder, id.ThreadID("task-1"))
		}},
		{"thread-live", func() (nats.Subject, error) {
			return nats.ThreadLiveSubject(placeholder, id.ThreadID("task-1"))
		}},
	}
	for _, builder := range builders {
		if _, err := builder.build(); err == nil {
			t.Errorf("%s builder accepted project id %q; want refusal so the encoding stays injective", builder.name, nats.TenantWideProject)
		}
	}

	// Command-style, wildcard, empty and extra tokens are not subjects.
	invalid := []nats.Subject{
		"",
		"kodema.v1.tenant-a.project-1.commands",
		"kodema.v1.tenant-a.project-1.events.start",
		"kodema.v1.tenant-a.project-1.events.>",
		"kodema.v1.tenant-a.project-1.events.*",
		"kodema.v1.tenant-a.*.events",
		"kodema.v1.tenant-a.>.events",
		"kodema.v1.tenant-a..events",
		"kodema.v1.tenant-a.project-1.invalidations.extra",
		"kodema.v1.tenant-a.project-1.ingress.start",
		"kodema.v2.tenant-a.project-1.events",
		"kodema.v1.tenant-a._.thread.task-1",
		"kodema.v1.tenant-a._.thread-live.task-1",
		"kodema.v1.tenant-a.project-1.thread",
		"kodema.v1.tenant-a.project-1.thread-live",
		"kodema.v1.tenant-a.project-1.thread.task-1.extra",
		"kodema.v1.tenant-a.project-1.thread-live.task-1.extra",
		"kodema.v1.tenant-a.project-1.thread.*",
		"kodema.v1.tenant-a.project-1.thread.>",
		"kodema.v1.tenant-a.project-1.thread-live.*",
		"kodema.v1.tenant-a.project-1.thread-live.>",
	}
	for _, subject := range invalid {
		if err := subject.Validate(); err == nil {
			t.Errorf("subject %q accepted; want refusal", subject)
		}
	}

	// A valid subject never contains a wildcard token.
	valid := []nats.Subject{projectEvents, tenantEvents}
	invalidation, err := nats.InvalidationSubject(project)
	if err != nil {
		t.Fatalf("InvalidationSubject: %v", err)
	}
	liveLog, err := nats.LogSubject(project, id.ExecutionID("exec-1"))
	if err != nil {
		t.Fatalf("LogSubject: %v", err)
	}
	ingress, err := nats.IngressSubject(project)
	if err != nil {
		t.Fatalf("IngressSubject: %v", err)
	}
	valid = append(valid, invalidation, liveLog, ingress)
	for _, subject := range valid {
		if strings.ContainsAny(string(subject), "*>") {
			t.Errorf("valid subject %q contains a wildcard", subject)
		}
	}

	// ParseScope round-trips exactly one scope and never widens a project.
	parsed, err := nats.ParseScope(projectEvents)
	if err != nil {
		t.Fatalf("ParseScope(project): %v", err)
	}
	if parsed != project {
		t.Fatalf("ParseScope(project) = %+v; want %+v", parsed, project)
	}
	parsed, err = nats.ParseScope(tenantEvents)
	if err != nil {
		t.Fatalf("ParseScope(tenant): %v", err)
	}
	if parsed != tenant {
		t.Fatalf("ParseScope(tenant) = %+v; want %+v", parsed, tenant)
	}
	if parsed = mustParseScope(t, ingress); parsed != project {
		t.Fatalf("ParseScope(ingress) = %+v; want %+v", parsed, project)
	}
}

func mustParseScope(t *testing.T, subject nats.Subject) tenancy.Scope {
	t.Helper()
	scope, err := nats.ParseScope(subject)
	if err != nil {
		t.Fatalf("ParseScope(%q): %v", subject, err)
	}
	return scope
}

// TestIngressSubjectIsSeparateFromCommittedEventSubjects pins the dedicated
// authenticated observation-ingress subject: it is scope-qualified, validates,
// and never collides with the committed-event or invalidation subjects.
func TestIngressSubjectIsSeparateFromCommittedEventSubjects(t *testing.T) {
	scope := testScope()
	ingress, err := nats.IngressSubject(scope)
	if err != nil {
		t.Fatalf("IngressSubject: %v", err)
	}
	if got, want := string(ingress), "kodema.v1.tenant-a.project-1.ingress"; got != want {
		t.Fatalf("ingress subject = %q; want %q", got, want)
	}
	if err := ingress.Validate(); err != nil {
		t.Fatalf("ingress subject refused by Validate: %v", err)
	}
	events, err := nats.EventSubject(scope)
	if err != nil {
		t.Fatalf("EventSubject: %v", err)
	}
	invalidations, err := nats.InvalidationSubject(scope)
	if err != nil {
		t.Fatalf("InvalidationSubject: %v", err)
	}
	if ingress == events || ingress == invalidations {
		t.Fatalf("ingress subject %q collides with a committed-event subject", ingress)
	}

	tenantIngress, err := nats.IngressSubject(tenancy.Scope{TenantID: scope.TenantID})
	if err != nil {
		t.Fatalf("tenant IngressSubject: %v", err)
	}
	if got, want := string(tenantIngress), "kodema.v1.tenant-a._.ingress"; got != want {
		t.Fatalf("tenant ingress subject = %q; want %q", got, want)
	}
	if tenantIngress == ingress {
		t.Fatal("tenant-wide and project ingress subjects collide")
	}
	otherIngress, err := nats.IngressSubject(otherScope())
	if err != nil {
		t.Fatalf("other IngressSubject: %v", err)
	}
	if otherIngress == ingress {
		t.Fatal("ingress subjects from different scopes collide")
	}
}

// TestThreadSubjectsRequireProjectScopeAndValidThreadID pins the thread and
// thread-live subject grammar: both require a project-scoped tenancy scope and
// a valid task id, refuse tenant-wide scopes and placeholder projects, and
// round-trip through Validate and ParseScope.
func TestThreadSubjectsRequireProjectScopeAndValidThreadID(t *testing.T) {
	project := testScope()
	tenantWide := tenancy.Scope{TenantID: project.TenantID}
	placeholder := tenancy.Scope{TenantID: project.TenantID, ProjectID: nats.TenantWideProject}
	threadID := id.ThreadID("task-42")

	threadSubj, err := nats.ThreadSubject(project, threadID)
	if err != nil {
		t.Fatalf("ThreadSubject: %v", err)
	}
	if got, want := string(threadSubj), "kodema.v1.tenant-a.project-1.thread.task-42"; got != want {
		t.Fatalf("thread subject = %q; want %q", got, want)
	}
	if err := threadSubj.Validate(); err != nil {
		t.Fatalf("ThreadSubject refused by Validate: %v", err)
	}
	if parsed := mustParseScope(t, threadSubj); parsed != project {
		t.Fatalf("ParseScope(thread) = %+v; want %+v", parsed, project)
	}

	liveSubj, err := nats.ThreadLiveSubject(project, threadID)
	if err != nil {
		t.Fatalf("ThreadLiveSubject: %v", err)
	}
	if got, want := string(liveSubj), "kodema.v1.tenant-a.project-1.thread-live.task-42"; got != want {
		t.Fatalf("thread-live subject = %q; want %q", got, want)
	}
	if err := liveSubj.Validate(); err != nil {
		t.Fatalf("ThreadLiveSubject refused by Validate: %v", err)
	}
	if parsed := mustParseScope(t, liveSubj); parsed != project {
		t.Fatalf("ParseScope(thread-live) = %+v; want %+v", parsed, project)
	}
	if threadSubj == liveSubj {
		t.Fatal("thread and thread-live subjects collide")
	}

	// Tenant-wide scopes and placeholder projects are always refused.
	for _, scope := range []tenancy.Scope{tenantWide, placeholder, {}} {
		if _, err := nats.ThreadSubject(scope, threadID); err == nil {
			t.Errorf("ThreadSubject(%+v, %q) accepted; want refusal", scope, threadID)
		}
		if _, err := nats.ThreadLiveSubject(scope, threadID); err == nil {
			t.Errorf("ThreadLiveSubject(%+v, %q) accepted; want refusal", scope, threadID)
		}
	}

	// Invalid task ids are refused by both constructors and Subject.Validate.
	for _, badTask := range []id.ThreadID{"", "*", ">", "bad task", "task.sub", "task/1"} {
		if _, err := nats.ThreadSubject(project, badTask); err == nil {
			t.Errorf("ThreadSubject accepted invalid task id %q", badTask)
		}
		if _, err := nats.ThreadLiveSubject(project, badTask); err == nil {
			t.Errorf("ThreadLiveSubject accepted invalid task id %q", badTask)
		}
		rawThread := nats.Subject("kodema.v1.tenant-a.project-1.thread." + string(badTask))
		if err := rawThread.Validate(); err == nil {
			t.Errorf("Validate accepted invalid thread subject %q", rawThread)
		}
		rawLive := nats.Subject("kodema.v1.tenant-a.project-1.thread-live." + string(badTask))
		if err := rawLive.Validate(); err == nil {
			t.Errorf("Validate accepted invalid thread-live subject %q", rawLive)
		}
	}
}
