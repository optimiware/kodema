package executionstore

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/workspace"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// decodeSnapshot rebuilds the immutable kernel snapshot from the shared
// snapshot document.
func decodeSnapshot(data []byte) (*definition.Snapshot, error) {
	admitted, err := snapshotdoc.Decode(data)
	if err != nil {
		return nil, err
	}
	return definitionSnapshot(admitted)
}

func TestDecodeSnapshotMapsTheSharedDocument(t *testing.T) {
	yamlBytes := []byte{0x00, 0xff, 'n', 'a', 'm', 'e', ':', ' ', 'x', '\n'}
	snapshot, err := pipeline.NewSnapshot(pipeline.SnapshotInput{
		YAML:         yamlBytes,
		Inputs:       map[id.InputKey]string{"a": "1"},
		Env:          []definition.EnvVar{{Name: "MODE", Value: "fast"}},
		Requirements: []string{"process", "container"},
		Conversation: []byte{0x00, 0x01, 0xfe},
		ThreadID:     "task-1",
	})
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	document, err := snapshotdoc.Encode(snapshotdoc.Admitted{
		Snapshot: snapshot,
		Actions:  []pipeline.AdmittedAction{containerAction()},
	})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	decoded, err := decodeSnapshot(document)
	if err != nil {
		t.Fatalf("decodeSnapshot: %v", err)
	}
	if !bytes.Equal(decoded.YAML(), yamlBytes) {
		t.Fatalf("yaml = %v; want exact %v", decoded.YAML(), yamlBytes)
	}
	if decoded.YAMLDigest() != snapshot.YAMLSHA256 {
		t.Fatalf("digest did not round-trip")
	}
	if decoded.Inputs()["a"] != "1" {
		t.Fatalf("inputs = %v", decoded.Inputs())
	}
	if got := decoded.Runtime().Capabilities; len(got) != 2 || got[1] != "container" {
		t.Fatalf("runtime = %v", got)
	}
	if got := decoded.Pipeline().Env; len(got) != 1 || got[0].Name != "MODE" || got[0].Value != "fast" {
		t.Fatalf("env = %v; want the admitted environment default", got)
	}
	task, present := decoded.Task()
	if !present || !bytes.Equal(task, []byte{0x00, 0x01, 0xfe}) {
		t.Fatalf("task = %v present=%v; want exact bytes", task, present)
	}
	if decoded.ThreadID() != "task-1" {
		t.Fatalf("task id = %q", decoded.ThreadID())
	}
	actions := decoded.Pipeline().Actions
	if len(actions) != 1 || actions[0].Container == nil || actions[0].Name != "build" {
		t.Fatalf("pipeline actions = %+v", actions)
	}
}

func TestDecodeSnapshotPreservesPresentEmptyTask(t *testing.T) {
	empty, err := pipeline.NewSnapshot(pipeline.SnapshotInput{YAML: []byte("name: a\n"), Conversation: []byte{}})
	if err != nil {
		t.Fatalf("NewSnapshot present-empty: %v", err)
	}
	document, err := snapshotdoc.Encode(snapshotdoc.Admitted{Snapshot: empty, Actions: []pipeline.AdmittedAction{containerAction()}})
	if err != nil {
		t.Fatalf("encode present-empty: %v", err)
	}
	decoded, err := decodeSnapshot(document)
	if err != nil {
		t.Fatalf("decode present-empty: %v", err)
	}
	task, present := decoded.Task()
	if !present || task == nil || len(task) != 0 {
		t.Fatalf("present-empty task did not round-trip: present=%v task=%v", present, task)
	}
}

func TestDecodeSnapshotPreservesAbsentTask(t *testing.T) {
	absent, err := pipeline.NewSnapshot(pipeline.SnapshotInput{YAML: []byte("name: a\n")})
	if err != nil {
		t.Fatalf("NewSnapshot absent: %v", err)
	}
	document, err := snapshotdoc.Encode(snapshotdoc.Admitted{Snapshot: absent, Actions: []pipeline.AdmittedAction{containerAction()}})
	if err != nil {
		t.Fatalf("encode absent: %v", err)
	}
	decoded, err := decodeSnapshot(document)
	if err != nil {
		t.Fatalf("decode absent: %v", err)
	}
	if _, present := decoded.Task(); present {
		t.Fatal("an absent task must not decode as present")
	}
	if got := decoded.TaskFiles(); got != nil {
		t.Fatalf("thread-free snapshot task files = %v; want nil", got)
	}
}

func TestDecodeSnapshotBuildsTaskFiles(t *testing.T) {
	t.Run("with title description and metadata", func(t *testing.T) {
		snapshot, err := pipeline.NewSnapshot(pipeline.SnapshotInput{
			YAML:         []byte("name: a\n"),
			ThreadID:     "task-42",
			Title:        "Fix A -> B",
			Description:  "Line 1\nLine 2 with <tag> & details",
			Conversation: []byte("[]"),
			Metadata:     map[string]string{"z": "last", "a": "first"},
		})
		if err != nil {
			t.Fatalf("NewSnapshot: %v", err)
		}
		document, err := snapshotdoc.Encode(snapshotdoc.Admitted{
			Snapshot: snapshot,
			Actions:  []pipeline.AdmittedAction{containerAction()},
		})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		decoded, err := decodeSnapshot(document)
		if err != nil {
			t.Fatalf("decodeSnapshot: %v", err)
		}
		files := decoded.TaskFiles()
		if len(files) != 4 {
			t.Fatalf("task files = %v; want 4 entries", files)
		}
		if got := string(files[workspace.TaskTitleFile]); got != "Fix A -> B" {
			t.Fatalf("title = %q; want %q", got, "Fix A -> B")
		}
		if got := string(files[workspace.TaskDescriptionFile]); got != "Line 1\nLine 2 with <tag> & details" {
			t.Fatalf("description = %q", got)
		}
		if got := string(files[workspace.ThreadMetadataFile]); got != `{"a":"first","z":"last"}` {
			t.Fatalf("metadata.json = %q; want deterministic sorted JSON", got)
		}
		wantSpec := `{"id":"task-42","title":"Fix A -> B","description":"Line 1\nLine 2 with <tag> & details","metadata":{"a":"first","z":"last"}}`
		if got := string(files[workspace.TaskSpecFile]); got != wantSpec {
			t.Fatalf("spec.json = %q; want %q", got, wantSpec)
		}
	})

	t.Run("empty metadata and empty description", func(t *testing.T) {
		snapshot, err := pipeline.NewSnapshot(pipeline.SnapshotInput{
			YAML:         []byte("name: a\n"),
			ThreadID:     "task-empty",
			Title:        "Minimal task",
			Conversation: []byte("[]"),
		})
		if err != nil {
			t.Fatalf("NewSnapshot: %v", err)
		}
		document, err := snapshotdoc.Encode(snapshotdoc.Admitted{
			Snapshot: snapshot,
			Actions:  []pipeline.AdmittedAction{containerAction()},
		})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		decoded, err := decodeSnapshot(document)
		if err != nil {
			t.Fatalf("decodeSnapshot: %v", err)
		}
		files := decoded.TaskFiles()
		if got := string(files[workspace.TaskTitleFile]); got != "Minimal task" {
			t.Fatalf("title = %q", got)
		}
		if got := string(files[workspace.TaskDescriptionFile]); got != "" {
			t.Fatalf("description = %q; want empty", got)
		}
		if got := string(files[workspace.ThreadMetadataFile]); got != "{}" {
			t.Fatalf("metadata.json = %q; want {}", got)
		}
		var spec map[string]any
		if err := json.Unmarshal(files[workspace.TaskSpecFile], &spec); err != nil {
			t.Fatalf("unmarshal spec.json: %v", err)
		}
		if spec["id"] != "task-empty" || spec["title"] != "Minimal task" || spec["description"] != "" {
			t.Fatalf("spec.json = %+v", spec)
		}
		meta, ok := spec["metadata"].(map[string]any)
		if !ok || len(meta) != 0 {
			t.Fatalf("spec.json metadata = %#v; want empty object", spec["metadata"])
		}
	})
}

func TestDecodeSnapshotRejectsMalformedData(t *testing.T) {
	for _, data := range [][]byte{nil, []byte("{"), []byte(`{"version":1}`)} {
		if _, err := decodeSnapshot(data); err == nil {
			t.Fatalf("decodeSnapshot(%q) succeeded; want a fault", data)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.InternalFailure {
			t.Fatalf("class = %v; want internal_failure", err)
		}
	}
}

func TestCleanupIdentityIsStableAndDistinct(t *testing.T) {
	cleanup := cleanupID("exec-1")
	if cleanup == cleanupID("exec-2") {
		t.Fatal("cleanup identities collide")
	}
	if cleanup != cleanupID("exec-1") {
		t.Fatal("cleanup identity is not stable")
	}
}

func TestDecodeStopRoundTripsEvidence(t *testing.T) {
	encoded, err := encodeStop(engine.ConfirmedStop("stopped"))
	if err != nil {
		t.Fatalf("encodeStop: %v", err)
	}
	decoded, err := decodeStop(encoded)
	if err != nil {
		t.Fatalf("decodeStop: %v", err)
	}
	if decoded != engine.ConfirmedStop("stopped") {
		t.Fatalf("stop = %+v; want %+v", decoded, engine.ConfirmedStop("stopped"))
	}
	absent, err := encodeStop(engine.StopEvidence{})
	if err != nil || absent != nil {
		t.Fatalf("zero stop = %v err=%v; want nil", absent, err)
	}
}

func TestEncodeDecodeAnswerProvenanceRoundTrips(t *testing.T) {
	cases := []struct {
		name       string
		note       string
		provenance []byte
		rawExact   bool
	}{
		{name: "empty", note: "", provenance: nil},
		{name: "legacy raw bytes", note: "", provenance: []byte{0x00, 0x01, 0xfe}, rawExact: true},
		{name: "note only", note: "Security checklist incomplete", provenance: nil},
		{name: "note and provenance", note: "LGTM", provenance: []byte{0xde, 0xad, 0xbe, 0xef}},
		{name: "raw bytes starting with magic prefix", note: "", provenance: append(append([]byte(nil), answerMetaMagic...), []byte("raw")...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := encodeAnswerProvenance(tc.note, tc.provenance)
			if err != nil {
				t.Fatalf("encodeAnswerProvenance: %v", err)
			}
			if tc.rawExact && string(encoded) != string(tc.provenance) {
				t.Fatalf("encoded raw bytes = %v; want exact %v", encoded, tc.provenance)
			}
			note, prov, err := decodeAnswerProvenance(encoded)
			if err != nil {
				t.Fatalf("decodeAnswerProvenance: %v", err)
			}
			if note != tc.note || string(prov) != string(tc.provenance) {
				t.Fatalf("decoded = (%q, %v); want (%q, %v)", note, prov, tc.note, tc.provenance)
			}
		})
	}

	malformed := append(append([]byte(nil), answerMetaMagic...), []byte("{not-json")...)
	if _, _, err := decodeAnswerProvenance(malformed); err == nil {
		t.Fatal("decodeAnswerProvenance accepted malformed envelope")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.InternalFailure {
		t.Fatalf("malformed envelope class = %v; want internal_failure", err)
	}
}

func TestDefinitionSnapshotMaterializesWorkOrderAndPreservesLegacySnapshots(t *testing.T) {
	yamlBytes := []byte("kind: Pipeline\nversion: 1\n")

	t.Run("snapshot with WorkOrder materializes /kodema/thread/work_order.json", func(t *testing.T) {
		snap, err := pipeline.NewSnapshot(pipeline.SnapshotInput{
			YAML:         yamlBytes,
			ThreadID:     "task-wo-codec",
			ParentID:     "task-parent-codec",
			Title:        "Codec work order",
			Description:  "Explicit brief",
			Conversation: []byte("[]"),
			Metadata:     map[string]string{"env": "prod"},
			WorkOrder: &pipeline.WorkOrder{
				Title:                "Codec work order",
				Description:          "Explicit brief",
				Metadata:             map[string]string{"env": "prod"},
				RepositoryResourceID: "repo-1",
				WorkRef:              "refs/heads/work/codec",
				WorkCommit:           "11223344",
				PlanRef:              "kv:sha256:plan-codec",
				PlanRevision:         7,
				Instruction:          "Implement carefully",
				HandoffAnswer:        "Approved option A",
				References:           []string{"commit=11223344"},
			},
		})
		if err != nil {
			t.Fatalf("NewSnapshot: %v", err)
		}
		doc, err := snapshotdoc.Encode(snapshotdoc.Admitted{
			Snapshot: snap,
			Actions:  []pipeline.AdmittedAction{containerAction()},
		})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		decoded, err := decodeSnapshot(doc)
		if err != nil {
			t.Fatalf("decodeSnapshot: %v", err)
		}
		files := decoded.TaskFiles()
		rawWO, ok := files[workspace.TaskWorkOrderFile]
		if !ok {
			t.Fatalf("missing %s in TaskFiles: %+v", workspace.TaskWorkOrderFile, files)
		}
		var wo workspace.TaskWorkOrder
		if err := json.Unmarshal(rawWO, &wo); err != nil {
			t.Fatalf("unmarshal work_order.json: %v", err)
		}
		if wo.Version != workspace.TaskWorkOrderVersion ||
			wo.ThreadID != "task-wo-codec" ||
			wo.RepositoryResourceID != "repo-1" ||
			wo.WorkRef != "refs/heads/work/codec" ||
			wo.WorkCommit != "11223344" ||
			wo.PlanRef != "kv:sha256:plan-codec" ||
			wo.PlanRevision != 7 ||
			wo.Instruction != "Implement carefully" ||
			wo.HandoffAnswer != "Approved option A" {
			t.Fatalf("decoded work_order.json = %+v", wo)
		}
	})

	t.Run("legacy snapshot without WorkOrder decodes cleanly without work_order.json", func(t *testing.T) {
		snap, err := pipeline.NewSnapshot(pipeline.SnapshotInput{
			YAML:         yamlBytes,
			ThreadID:     "task-legacy-codec",
			Title:        "Legacy task",
			Conversation: []byte("[]"),
		})
		if err != nil {
			t.Fatalf("NewSnapshot: %v", err)
		}
		doc, err := snapshotdoc.Encode(snapshotdoc.Admitted{
			Snapshot: snap,
			Actions:  []pipeline.AdmittedAction{containerAction()},
		})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		decoded, err := decodeSnapshot(doc)
		if err != nil {
			t.Fatalf("decodeSnapshot legacy: %v", err)
		}
		files := decoded.TaskFiles()
		if _, exists := files[workspace.TaskWorkOrderFile]; exists {
			t.Fatalf("legacy snapshot unexpectedly materialized %s", workspace.TaskWorkOrderFile)
		}
		if got := string(files[workspace.TaskTitleFile]); got != "Legacy task" {
			t.Fatalf("title = %q; want Legacy task", got)
		}
	})
}
