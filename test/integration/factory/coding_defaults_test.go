//go:build integration

package factorytest

import (
	"os"
	"reflect"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/test/support/factory"
)

// Use the installed test profile and only public client operations. Rebuild
// the controller before replay so neither the authoring reader nor an
// in-process cache can supply the original configuration.
func TestFactoryCodingDefaults(t *testing.T) {
	h := factory.Start(t, factory.WithTLS(), factory.WithOIDC())
	admin := h.ProjectToken
	project := api.CodingDefaultsRequest{ProjectID: factory.ProjectID}
	initial := decodeResult[api.CodingDefaultsResult](h, h.MustREST(h.EngineerToken, api.OperationCodingDefaultsRead, project, nil, ""))
	if initial.CodingDefaultsVersion != 1 || initial.CodingDefaults != nil {
		t.Fatalf("unexpected initial configuration: %+v", initial)
	}
	agent := decodeResult[api.ServiceCreateResult](h, h.MustREST(admin, "service.create", api.ServiceCreateRequest{
		ProjectID: factory.ProjectID, ServiceID: "agent-a", Roles: []string{}, Capabilities: []string{"agent"},
	}, nil, "create-agent"))
	apply := func(name string) string {
		t.Helper()
		raw, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/" + name + ".yaml")
		if err != nil {
			t.Fatal(err)
		}
		result := h.MustREST(admin, "pipeline.apply", api.PipelineApplyRequest{ProjectID: factory.ProjectID, Name: name, YAML: raw}, nil, "apply-"+name)
		return decodeResult[api.PipelineApplyResult](h, result).PipelineID
	}
	set := api.CodingDefaultsSetRequest{ProjectID: factory.ProjectID, CodingDefaults: api.CodingDefaults{
		DefaultCodingPipelineID: apply("service"), DefaultAgentServiceID: "agent-a", DefaultTargetRef: "refs/heads/main",
	}}
	if _, refusal := h.REST(h.EngineerToken, api.OperationCodingDefaultsSet, set, &initial.CodingDefaultsVersion, "set"); refusal.Code != api.CodeForbidden {
		t.Fatalf("Engineer configuration: %+v", refusal)
	}
	first := decodeResult[api.CodingDefaultsResult](h, h.MustREST(admin, api.OperationCodingDefaultsSet, set, &initial.CodingDefaultsVersion, "set"))
	if first.CodingDefaultsVersion != 2 || !reflect.DeepEqual(first.CodingDefaults, &set.CodingDefaults) {
		t.Fatalf("service defaults: %+v", first)
	}
	h.MustREST(admin, "service.disable", api.ServiceDisableRequest{ServiceID: "agent-a"}, &agent.Version, "disable")
	if _, refusal := h.REST(admin, api.OperationCodingDefaultsSet, set, &first.CodingDefaultsVersion, "replace"); refusal.Code != api.CodeInvalidInput {
		t.Fatalf("disabled producer: %+v", refusal)
	}
	replace := api.CodingDefaultsSetRequest{ProjectID: factory.ProjectID, CodingDefaults: api.CodingDefaults{DefaultCodingPipelineID: apply("container")}}
	second := decodeResult[api.CodingDefaultsResult](h, h.MustMCP(admin, api.OperationCodingDefaultsSet, replace, &first.CodingDefaultsVersion, "replace"))
	if second.CodingDefaultsVersion != 3 || !reflect.DeepEqual(second.CodingDefaults, &replace.CodingDefaults) {
		t.Fatalf("replacement retained a service or target: %+v", second)
	}
	h.RestartController()
	replayed := decodeResult[api.CodingDefaultsResult](h, h.MustMCP(admin, api.OperationCodingDefaultsSet, set, &initial.CodingDefaultsVersion, "set"))
	current := decodeResult[api.CodingDefaultsResult](h, h.MustREST(admin, api.OperationCodingDefaultsRead, project, nil, ""))
	if !reflect.DeepEqual(replayed, first) || !reflect.DeepEqual(current, second) {
		t.Fatalf("after restart: replayed %+v, current %+v", replayed, current)
	}
	cleared := decodeResult[api.CodingDefaultsResult](h, h.MustREST(admin, api.OperationCodingDefaultsClear, project, &second.CodingDefaultsVersion, "clear"))
	if cleared.CodingDefaultsVersion != 4 || cleared.CodingDefaults != nil {
		t.Fatalf("clear: %+v", cleared)
	}
	runs := decodeResult[api.ExecutionListResult](h, h.MustREST(admin, "execution.list", api.ExecutionListRequest{ProjectID: factory.ProjectID}, nil, ""))
	if len(runs.Executions) != 0 {
		t.Fatal("configuration created work")
	}
}
