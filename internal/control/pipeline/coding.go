package pipeline

import (
	"crypto/sha256"
	"maps"
	"slices"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/id"
)

// CodingPolicy describes the stored definition, before any start override.
// ProducerServiceID is empty for a container. Configuration and selection must
// still authorize the pipeline and, for a service producer, its fixed assignee.
type CodingPolicy struct {
	Coding            bool
	BuildEligible     bool
	WritesWorkRef     bool
	CompletesThread   bool
	NeedsExpectedBase bool
	ProducerAction    string
	ProducerServiceID string
}

// InspectCoding uses the same parser as admission on already expanded YAML.
// It needs neither a registry nor a Git/template resolver.
func InspectCoding(yaml []byte) (CodingPolicy, error) {
	parsed, err := decodeDocument(yaml, DefaultLimits)
	return parsed.policy, err
}

// RevisionDeclarations belongs to Control. Only the generic action and its
// declared outputs cross into the Engine.
type RevisionDeclarations struct {
	PublishesRevision *api.RevisionMapping `json:"publishes_revision,omitempty"`
	ChecksRevision    *api.RevisionCheck   `json:"checks_revision,omitempty"`
}

// Clone returns an independently owned action projection.
func (d RevisionDeclarations) Clone() RevisionDeclarations {
	if d.PublishesRevision != nil {
		m := *d.PublishesRevision
		d.PublishesRevision = &m
	}
	if d.ChecksRevision != nil {
		c := *d.ChecksRevision
		d.ChecksRevision = &c
	}
	return d
}

func (d *RevisionDeclarations) parse(entry mappingEntry, label string) error {
	label += " " + entry.key
	fields, err := mappingEntries(entry.value, label)
	if err != nil {
		return err
	}
	if entry.key == "checks_revision" {
		if len(fields) != 1 || fields[0].key != "from" {
			return invalidInputf("%s requires exactly {from}", label)
		}
		from, err := scalarValue(fields[0].value, label+" from")
		if err != nil {
			return err
		}
		d.ChecksRevision = &api.RevisionCheck{From: from}
		return nil
	}
	mapping := &api.RevisionMapping{}
	for _, field := range fields {
		output, err := scalarValue(field.value, label+" "+field.key)
		if err != nil {
			return err
		}
		if _, err := id.ParseOutputKey(output); err != nil {
			return invalidInputWrap(label+" requires a declared output key", err)
		}
		switch field.key {
		case "commit":
			mapping.Commit = output
		case "summary":
			mapping.Summary = output
		default:
			return invalidInputf("%s has unknown field %q", label, field.key)
		}
	}
	d.PublishesRevision = mapping
	return nil
}

// Traverse declarations in action order. An input check and a producer can
// never coexist, even if the check precedes the producer.
type revisionPlan struct {
	producer, serviceID, commit string
	checksInput                 bool
}

func (p *revisionPlan) add(action definition.Action, d RevisionDeclarations, candidates map[id.InputKey]bool) error {
	m, check := d.PublishesRevision, d.ChecksRevision
	if m == nil && check == nil {
		return nil
	}
	var outputs []id.OutputKey
	var serviceID string
	if action.Request != nil {
		assignment, err := request.ParseAssignment(action.Request.Assignment)
		if err != nil || assignment.Kind != request.AssignmentService || action.Request.Subject.Len() == 0 {
			return invalidInputf("revision action %q requires a fixed service request with a subject", action.Name)
		}
		outputs = action.Request.Outputs
		serviceID = string(assignment.ServiceID)
	} else if action.Container != nil {
		outputs = action.Container.Outputs
	} else {
		return invalidInputf("revision action %q has no kind", action.Name)
	}
	if m != nil {
		if p.producer != "" || p.checksInput || check != nil {
			return invalidInputf("action %q conflicts with another revision declaration", action.Name)
		}
		if m.Commit == "" || m.Commit == m.Summary || !slices.Contains(outputs, id.OutputKey(m.Commit)) ||
			m.Summary != "" && !slices.Contains(outputs, id.OutputKey(m.Summary)) {
			return invalidInputf("action %q publishes_revision requires distinct declared outputs", action.Name)
		}
		p.producer, p.serviceID, p.commit = string(action.Name), serviceID, m.Commit
		return nil
	}
	ref, err := definition.ParseReference(check.From)
	if err != nil {
		return invalidInputWrap("checks_revision requires a direct lookup", err)
	}
	if ref.Input {
		if p.producer != "" || !candidates[id.InputKey(ref.Key)] {
			return invalidInputf("action %q must check a required thread.work_commit binding on a non-producing pipeline", action.Name)
		}
		p.checksInput = true
	} else if ref.Action != p.producer || ref.Key != p.commit {
		return invalidInputf("action %q must check the earlier producer's mapped commit", action.Name)
	}
	return nil
}

func (doc parsedDocument) codingPolicy() (CodingPolicy, error) {
	settings := Snapshot{CompletesThread: doc.completesThread, SettlesThread: doc.settlesThread, WritesWorkRef: doc.writesWorkRef}
	policy := CodingPolicy{
		WritesWorkRef:   settings.WritesWorkRefEnabled(),
		CompletesThread: settings.CompletesThreadOnSuccess(),
	}
	candidates := make(map[id.InputKey]bool)
	for _, spec := range doc.inputs {
		policy.Coding = policy.Coding || spec.From != ""
		policy.NeedsExpectedBase = policy.NeedsExpectedBase || spec.From == "thread.expected_base"
		if spec.Required && spec.From == "thread.work_commit" {
			candidates[spec.Key] = true
		}
	}
	var plan revisionPlan
	for i, action := range doc.pipeline.Actions {
		if err := plan.add(action, doc.revisions[i], candidates); err != nil {
			return CodingPolicy{}, err
		}
	}
	policy.ProducerAction, policy.ProducerServiceID = plan.producer, plan.serviceID
	policy.Coding = policy.Coding || plan.producer != ""
	if !policy.Coding {
		return policy, nil
	}
	if doc.push != nil || doc.repository != "" {
		return CodingPolicy{}, invalidInputf("coding pipelines cannot declare push triggers or a top-level repository")
	}
	for _, spec := range doc.inputs {
		if source := reservedSource(string(spec.Key)); source != "" && spec.From != source {
			return CodingPolicy{}, invalidInputf("input %q shadows %s", spec.Key, source)
		}
	}
	if plan.producer != "" {
		if !policy.WritesWorkRef || policy.CompletesThread {
			return CodingPolicy{}, invalidInputf("publishes_revision requires a non-completing writer")
		}
		policy.BuildEligible = true
	} else if len(candidates) == 0 {
		return CodingPolicy{}, invalidInputf("non-producing coding pipelines must bind thread.work_commit with required: true")
	}
	return policy, nil
}

// ValidateIntent checks eligibility before live observation and again when
// compiling the exact selected bytes into a snapshot.
func (p CodingPolicy) ValidateIntent(intent string, completes bool) error {
	switch intent {
	case api.IntentBuild:
		if p.BuildEligible && !completes {
			return nil
		}
	case api.IntentStage:
		if p.Coding && p.ProducerAction == "" && !completes {
			return nil
		}
	case api.IntentDelivery:
		if p.Coding && p.ProducerAction == "" && p.WritesWorkRef && completes {
			return nil
		}
	}
	return invalidInputf("pipeline or completion policy is ineligible for coding intent %q", intent)
}

// ValidateRevisions checks both sides of persistence against the exact flat
// admitted bytes. Never expand uses, read a current definition or call a
// resolver here. Historical admissions need no new YAML interpretation.
func (s Snapshot) ValidateRevisions(actions []AdmittedAction) error {
	if s.coding != (s.WorkOrder != nil && s.WorkOrder.Version == 2) {
		return invalidInputf("work order version differs from admission")
	}
	if err := s.validateBindings(); err != nil {
		return err
	}
	if !s.coding {
		for _, action := range actions {
			if action.PublishesRevision != nil || action.ChecksRevision != nil {
				return invalidInputf("revision declarations require a coding work order")
			}
		}
		return nil
	}
	if s.YAMLSHA256 != sha256.Sum256(s.yaml) {
		return invalidInputf("coding admission YAML digest changed")
	}
	root, err := decodeSingleYAMLRoot(s.yaml, DefaultLimits, "admitted pipeline")
	if err != nil {
		return err
	}
	doc, err := parsePipeline(root)
	if err != nil {
		return err
	}
	if err := doc.policy.ValidateIntent(s.WorkOrder.Intent, *s.CompletesThread); err != nil {
		return err
	}
	if *s.WritesWorkRef != doc.policy.WritesWorkRef || len(actions) != len(doc.pipeline.Actions) {
		return invalidInputf("coding writer policy or actions differ from admission")
	}
	values, bindings, err := doc.bindInputs(s.WorkOrder, s.OrdinaryInputs())
	if err != nil {
		return err
	}
	if !maps.Equal(values, s.Inputs) || !maps.Equal(bindings, s.InputBindings) {
		return invalidInputf("coding inputs or binding inventory differ from admission")
	}
	for i, action := range actions {
		declared := doc.pipeline.Actions[i]
		mapping := doc.revisions[i]
		if action.Name != declared.Name || action.Index != i ||
			!sameDeclaration(action.PublishesRevision, mapping.PublishesRevision) ||
			!sameDeclaration(action.ChecksRevision, mapping.ChecksRevision) {
			return invalidInputf("revision declarations differ from admitted action %d", i)
		}
		if declared.Request != nil {
			if action.Request == nil || action.Request.Assignment != declared.Request.Assignment ||
				!slices.Equal(action.Request.Outputs, declared.Request.Outputs) ||
				!maps.Equal(action.Request.Subject.Fields(), declared.Request.Subject.Fields()) {
				return invalidInputf("request %q differs from admission", action.Name)
			}
		} else if action.Container == nil || !slices.Equal(action.Container.Outputs, declared.Container.Outputs) {
			return invalidInputf("container %q differs from admission", action.Name)
		}
	}
	return nil
}

func sameDeclaration[T comparable](a, b *T) bool {
	return a == b || a != nil && b != nil && *a == *b
}
