package thread_test

import (
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
)

// testEnv wires one Service to deterministic fakes. Tests mutate the fakes
// before calling the Service; nothing here reaches a clock, network or store.
type testEnv struct {
	service    *thread.Service
	config     thread.ServiceConfig
	ids        *sequentialIDs
	authorizer *fakeAuthorizer
	authority  *fakeAuthority
	principals *fakePrincipals
	pipelines  *fakePipelineReader
	reader     *fakeReader
	executions *fakeExecutionReader
	aggregates *fakeExecutionReader
	admission  *fakeAdmission
	ports      *fakePorts
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	env := &testEnv{
		ids:        &sequentialIDs{},
		authorizer: &fakeAuthorizer{},
		authority:  &fakeAuthority{},
		principals: &fakePrincipals{},
		pipelines:  &fakePipelineReader{},
		reader:     &fakeReader{},
		executions: &fakeExecutionReader{},
		admission:  &fakeAdmission{},
		ports:      &fakePorts{},
	}
	// The aggregate reader and the predecessor view reader share one fake so a
	// fixture seeds both from one execution.
	env.aggregates = env.executions
	env.principals.put(identity.Principal{
		ID:      engineerPrincipal,
		Kind:    identity.KindHuman,
		Scope:   projectScope(),
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
		Version: 1,
	})
	env.principals.put(identity.Principal{
		ID:      reviewerPrincipal,
		Kind:    identity.KindHuman,
		Scope:   projectScope(),
		Roles:   []tenancy.Role{tenancy.RoleReviewer},
		Enabled: true,
		Version: 1,
	})
	env.principals.put(identity.Principal{
		ID:      operatorPrincipal,
		Kind:    identity.KindHuman,
		Scope:   projectScope(),
		Roles:   []tenancy.Role{tenancy.RoleOperator},
		Enabled: true,
		Version: 1,
	})
	env.principals.put(identity.Principal{
		ID:      viewerPrincipal,
		Kind:    identity.KindHuman,
		Scope:   projectScope(),
		Roles:   []tenancy.Role{tenancy.RoleViewer},
		Enabled: true,
		Version: 1,
	})
	env.principals.put(identity.Principal{
		ID:      serviceAPrincipal,
		Kind:    identity.KindService,
		Scope:   projectScope(),
		Roles:   []tenancy.Role{tenancy.RoleReviewer},
		Enabled: true,
		Version: 1,
	})
	env.principals.put(identity.Principal{
		ID:      serviceBPrincipal,
		Kind:    identity.KindService,
		Scope:   projectScope(),
		Roles:   []tenancy.Role{tenancy.RoleReviewer},
		Enabled: true,
		Version: 1,
	})
	env.config = thread.ServiceConfig{
		Clock:          fixedClock{now: testNow},
		IDs:            env.ids,
		Authorizer:     env.authorizer,
		Authority:      env.authority,
		Principals:     env.principals,
		Pipelines:      env.pipelines,
		Reader:         env.reader,
		Executions:     env.executions,
		Aggregates:     env.aggregates,
		Admission:      env.admission,
		Creates:        env.ports,
		Edits:          env.ports,
		Starts:         env.ports,
		Asks:           env.ports,
		Replies:        env.ports,
		Cancels:        env.ports,
		Completes:      env.ports,
		Progress:       env.ports,
		DefaultTimeout: 5 * time.Minute,
	}
	service, err := thread.NewService(env.config)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	env.service = service
	return env
}

func TestNewServiceRefusesMissingDependency(t *testing.T) {
	base := thread.ServiceConfig{
		Clock:          fixedClock{now: testNow},
		IDs:            &sequentialIDs{},
		Authorizer:     &fakeAuthorizer{},
		Authority:      &fakeAuthority{},
		Principals:     &fakePrincipals{},
		Pipelines:      &fakePipelineReader{},
		Reader:         &fakeReader{},
		Executions:     &fakeExecutionReader{},
		Aggregates:     &fakeExecutionReader{},
		Admission:      &fakeAdmission{},
		Creates:        &fakePorts{},
		Edits:          &fakePorts{},
		Starts:         &fakePorts{},
		Asks:           &fakePorts{},
		Replies:        &fakePorts{},
		Cancels:        &fakePorts{},
		Completes:      &fakePorts{},
		Progress:       &fakePorts{},
		DefaultTimeout: 5 * time.Minute,
	}
	if _, err := thread.NewService(base); err != nil {
		t.Fatalf("NewService complete config: %v", err)
	}
	cases := map[string]func(*thread.ServiceConfig){
		"clock":      func(config *thread.ServiceConfig) { config.Clock = nil },
		"ids":        func(config *thread.ServiceConfig) { config.IDs = nil },
		"authorizer": func(config *thread.ServiceConfig) { config.Authorizer = nil },
		"authority":  func(config *thread.ServiceConfig) { config.Authority = nil },
		"principals": func(config *thread.ServiceConfig) { config.Principals = nil },
		"pipelines":  func(config *thread.ServiceConfig) { config.Pipelines = nil },
		"reader":     func(config *thread.ServiceConfig) { config.Reader = nil },
		"executions": func(config *thread.ServiceConfig) { config.Executions = nil },
		"aggregates": func(config *thread.ServiceConfig) { config.Aggregates = nil },
		"admission":  func(config *thread.ServiceConfig) { config.Admission = nil },
		"creates":    func(config *thread.ServiceConfig) { config.Creates = nil },
		"edits":      func(config *thread.ServiceConfig) { config.Edits = nil },
		"starts":     func(config *thread.ServiceConfig) { config.Starts = nil },
		"asks":       func(config *thread.ServiceConfig) { config.Asks = nil },
		"replies":    func(config *thread.ServiceConfig) { config.Replies = nil },
		"cancels":    func(config *thread.ServiceConfig) { config.Cancels = nil },
		"completes":  func(config *thread.ServiceConfig) { config.Completes = nil },
		"progress":   func(config *thread.ServiceConfig) { config.Progress = nil },
		"timeout":    func(config *thread.ServiceConfig) { config.DefaultTimeout = 0 },
	}
	for name, mutate := range cases {
		config := base
		mutate(&config)
		if _, err := thread.NewService(config); err == nil {
			t.Fatalf("NewService accepted a missing %s dependency", name)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.InternalFailure {
			t.Fatalf("NewService missing %s fault = %v; want internal_failure", name, err)
		}
	}
}
