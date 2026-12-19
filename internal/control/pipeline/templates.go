package pipeline

import (
	"bytes"
	"context"
	"embed"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

//go:embed templates/*.yaml
var builtinTemplateFS embed.FS

const (
	// DefaultMaxTemplateDepth is the default bounded compile-time template
	// expansion depth.
	DefaultMaxTemplateDepth = 4
	// MaxAllowedTemplateDepth caps template expansion depth to prevent
	// unbounded nesting or exponential expansion.
	MaxAllowedTemplateDepth = 4
	// maxExpandedActions caps the total number of actions produced after
	// expanding templates in a single pipeline.
	maxExpandedActions = 256
	// maxExpandedNodes caps the cumulative number of YAML nodes cloned or
	// emitted during template expansion to prevent exponential node bombs.
	maxExpandedNodes = 100000
	// MaxGitTemplateBytes bounds the raw byte size of a single compile-time
	// `git://` template YAML file (64 KiB).
	MaxGitTemplateBytes = 64 << 10
)

// TemplateKind distinguishes single-action templates from multi-action macro
// templates.
const (
	TemplateKindSingle = "single"
	TemplateKindMulti  = "multi"
)

// RenderOptions configures compile-time pipeline template expansion.
//
// When LocalBaseDir is empty (server-side rendering), local `./` template
// references are refused with invalid_input, while embedded built-in templates
// (`kodema/*@v1`) and (when GitTemplates is supplied) authorized `git://`
// templates may be resolved. When LocalBaseDir is non-empty (CLI rendering),
// local `./` template files are resolved strictly within that directory after
// symlink evaluation. Setting DeferGitTemplates expands local `./` and
// built-in templates while leaving `uses: git://...` actions intact (with their
// syntax validated) for subsequent server-side expansion.
type RenderOptions struct {
	Context           context.Context
	Scope             tenancy.Scope
	Actor             authorize.Principal
	LocalBaseDir      string
	GitTemplates      GitTemplateFetcher
	DeferGitTemplates bool
	MaxDepth          int
	Limits            Limits
}

// TemplateParam describes one declared parameter of a pipeline template.
type TemplateParam struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Required    bool   `json:"required"`
	Default     any    `json:"default,omitempty"`
	Description string `json:"description,omitempty"`
}

// TemplateSummary describes one built-in pipeline template for catalog listing.
type TemplateSummary struct {
	Ref         string          `json:"ref"`
	Name        string          `json:"name,omitempty"`
	Description string          `json:"description,omitempty"`
	Kind        string          `json:"kind"`
	Params      []TemplateParam `json:"params,omitempty"`
}

// TemplateSpec describes one built-in pipeline template including its raw YAML.
type TemplateSpec struct {
	Ref         string          `json:"ref"`
	Name        string          `json:"name,omitempty"`
	Description string          `json:"description,omitempty"`
	Kind        string          `json:"kind"`
	Params      []TemplateParam `json:"params,omitempty"`
	RawYAML     string          `json:"raw_yaml"`
}

type parsedParamSpec struct {
	name        string
	paramType   string
	required    bool
	hasDefault  bool
	defaultNode *yaml.Node
	defaultVal  any
	description string
}

type parsedTemplate struct {
	ref         string
	name        string
	description string
	kind        string
	params      []parsedParamSpec
	paramsByKey map[string]parsedParamSpec
	scriptsNode *yaml.Node
	actionNode  *yaml.Node
	actionsNode *yaml.Node
	rawYAML     string
}

var (
	builtinTemplatesOnce sync.Once
	builtinTemplatesByID map[string]*parsedTemplate
	builtinTemplateOrder []string
)

var builtinTemplateFiles = []struct {
	ref  string
	path string
}{
	{ref: "kodema/merge-main@v1", path: "templates/merge-main.yaml"},
	{ref: "kodema/opencode@v1", path: "templates/opencode.yaml"},
	{ref: "kodema/review-gate@v1", path: "templates/review-gate.yaml"},
	{ref: "kodema/verify-go@v1", path: "templates/verify-go.yaml"},
	{ref: "kodema/verify-node@v1", path: "templates/verify-node.yaml"},
}

func loadBuiltinTemplates() {
	builtinTemplatesOnce.Do(func() {
		builtinTemplatesByID = make(map[string]*parsedTemplate, len(builtinTemplateFiles))
		builtinTemplateOrder = make([]string, 0, len(builtinTemplateFiles))
		for _, entry := range builtinTemplateFiles {
			raw, err := builtinTemplateFS.ReadFile(entry.path)
			if err != nil {
				panic(fmt.Sprintf("pipeline: read embedded template %s: %v", entry.path, err))
			}
			parsed, err := parseTemplateDocument(entry.ref, raw, DefaultLimits)
			if err != nil {
				panic(fmt.Sprintf("pipeline: parse embedded template %s: %v", entry.path, err))
			}
			builtinTemplatesByID[entry.ref] = parsed
			builtinTemplateOrder = append(builtinTemplateOrder, entry.ref)
		}
		sort.Strings(builtinTemplateOrder)
	})
}

// BuiltinTemplates returns metadata for every embedded built-in pipeline
// template, sorted deterministically by ref.
func BuiltinTemplates() []TemplateSummary {
	loadBuiltinTemplates()
	summaries := make([]TemplateSummary, 0, len(builtinTemplateOrder))
	for _, ref := range builtinTemplateOrder {
		tpl := builtinTemplatesByID[ref]
		summaries = append(summaries, tpl.summary())
	}
	return summaries
}

// LookupBuiltinTemplate returns the full specification of one embedded built-in
// pipeline template by ref (for example "kodema/verify-go@v1").
func LookupBuiltinTemplate(ref string) (TemplateSpec, bool) {
	loadBuiltinTemplates()
	tpl, ok := builtinTemplatesByID[strings.TrimSpace(ref)]
	if !ok {
		return TemplateSpec{}, false
	}
	return tpl.spec(), true
}

func (tpl *parsedTemplate) exportParams() []TemplateParam {
	if len(tpl.params) == 0 {
		return nil
	}
	out := make([]TemplateParam, len(tpl.params))
	for i, p := range tpl.params {
		out[i] = TemplateParam{
			Name:        p.name,
			Type:        p.paramType,
			Required:    p.required,
			Default:     cloneJSONValue(p.defaultVal),
			Description: p.description,
		}
	}
	return out
}

func (tpl *parsedTemplate) summary() TemplateSummary {
	return TemplateSummary{
		Ref:         tpl.ref,
		Name:        tpl.name,
		Description: tpl.description,
		Kind:        tpl.kind,
		Params:      tpl.exportParams(),
	}
}

func (tpl *parsedTemplate) spec() TemplateSpec {
	return TemplateSpec{
		Ref:         tpl.ref,
		Name:        tpl.name,
		Description: tpl.description,
		Kind:        tpl.kind,
		Params:      tpl.exportParams(),
		RawYAML:     tpl.rawYAML,
	}
}

// RenderPipelineYAML expands compile-time `uses:` templates in a pipeline YAML
// document into canonical flat Kodema YAML and validates the result against the
// full pipeline decoder and Kernel definition validator.
//
// Plain pipeline documents without `uses:` are validated and returned unchanged
// (preserving their exact byte sequence).
func RenderPipelineYAML(data []byte, opts RenderOptions) ([]byte, error) {
	rendered, _, _, _, err := compilePipelineYAML(data, opts)
	if err != nil {
		return nil, err
	}
	return rendered, nil
}

// PreparePipelineYAML expands local `./` and built-in `kodema/*@v1` templates
// offline while deferring any `git://` template references (after validating
// their syntax) for server-side expansion. When hasGitTemplates is false, the
// returned bytes are fully expanded, validated canonical flat YAML (or the
// exact original bytes for a plain pipeline without `uses:`). When
// hasGitTemplates is true, all local `./` templates have been expanded and only
// `uses: git://...` actions remain for the server to resolve.
func PreparePipelineYAML(data []byte, opts RenderOptions) ([]byte, bool, error) {
	if opts.GitTemplates == nil {
		opts.DeferGitTemplates = true
	}
	rendered, _, hasDeferredGit, _, err := compilePipelineYAML(data, opts)
	if err != nil {
		return nil, false, err
	}
	return rendered, hasDeferredGit, nil
}

// compileServerDocument expands built-in (`kodema/*@v1`) and authorized
// `git://` templates (refusing local `./` templates), validates the resulting
// flat pipeline, and returns both the canonical YAML bytes to store and the
// decoded document. Plain pipelines without `uses:` keep their exact input
// bytes untouched.
func compileServerDocument(
	ctx context.Context,
	scope tenancy.Scope,
	actor authorize.Principal,
	data []byte,
	limits Limits,
	gitTemplates GitTemplateFetcher,
) ([]byte, parsedDocument, error) {
	rendered, _, _, parsed, err := compilePipelineYAML(data, RenderOptions{
		Context:      ctx,
		Scope:        scope,
		Actor:        actor,
		GitTemplates: gitTemplates,
		Limits:       limits,
	})
	if err != nil {
		return nil, parsedDocument{}, err
	}
	return rendered, parsed, nil
}

func compilePipelineYAML(data []byte, opts RenderOptions) ([]byte, bool, bool, parsedDocument, error) {
	limits := opts.Limits
	if limits == (Limits{}) {
		limits = DefaultLimits
	}
	maxDepth := opts.MaxDepth
	if maxDepth < 0 {
		return nil, false, false, parsedDocument{}, invalidInputf("template max depth must not be negative")
	}
	if maxDepth == 0 {
		maxDepth = DefaultMaxTemplateDepth
	}
	if maxDepth > MaxAllowedTemplateDepth {
		return nil, false, false, parsedDocument{}, invalidInputf("template max depth %d exceeds maximum allowed depth %d", maxDepth, MaxAllowedTemplateDepth)
	}
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}

	root, err := decodeSingleYAMLRoot(data, limits, "pipeline")
	if err != nil {
		return nil, false, false, parsedDocument{}, err
	}

	entries, err := mappingEntries(root, "pipeline")
	if err != nil {
		return nil, false, false, parsedDocument{}, err
	}

	var actionsEntryIdx = -1
	var actionsNode *yaml.Node
	for i, entry := range entries {
		if entry.key == "actions" {
			actionsEntryIdx = i
			actionsNode = entry.value
			break
		}
	}

	hasUses, err := actionsUseTemplates(actionsNode)
	if err != nil {
		return nil, false, false, parsedDocument{}, err
	}
	if !hasUses {
		parsed, err := parsePipeline(root)
		if err != nil {
			return nil, false, false, parsedDocument{}, err
		}
		return data, false, false, parsed, nil
	}

	var canonicalBaseDir string
	if strings.TrimSpace(opts.LocalBaseDir) != "" {
		absBase, err := filepath.Abs(opts.LocalBaseDir)
		if err != nil {
			return nil, false, false, parsedDocument{}, invalidInputWrap("local template base directory is invalid", err)
		}
		realBase, err := filepath.EvalSymlinks(absBase)
		if err != nil {
			return nil, false, false, parsedDocument{}, invalidInputWrap("local template base directory is unreadable", err)
		}
		canonicalBaseDir = realBase
	}

	compiler := &templateCompiler{
		ctx:               ctx,
		scope:             opts.Scope,
		actor:             opts.Actor,
		gitTemplates:      opts.GitTemplates,
		deferGitTemplates: opts.DeferGitTemplates,
		limits:            limits,
		maxDepth:          maxDepth,
		canonicalBaseDir:  canonicalBaseDir,
		nodeOriginDepth:   make(map[*yaml.Node]int),
		gitCache:          make(map[gitTemplateCacheKey]gitTemplateCacheEntry),
	}

	expandedActions, err := compiler.expandActionSequence(actionsNode, templateOrigin{localDir: canonicalBaseDir}, 0, nil)
	if err != nil {
		return nil, false, false, parsedDocument{}, err
	}
	if len(expandedActions) == 0 {
		return nil, false, false, parsedDocument{}, invalidInputf("pipeline declares no actions")
	}

	// Build a clean root mapping node replacing `actions` with the expanded
	// flat action list while keeping all other top-level fields intact.
	outRoot := cloneYAMLNode(root)
	outActionsNode := &yaml.Node{
		Kind:    yaml.SequenceNode,
		Tag:     "!!seq",
		Content: expandedActions,
	}
	outRoot.Content[actionsEntryIdx*2+1] = outActionsNode

	rendered, err := encodeCanonicalYAML(outRoot)
	if err != nil {
		return nil, false, false, parsedDocument{}, err
	}
	if err := limits.CheckYAMLBytes(len(rendered)); err != nil {
		return nil, false, false, parsedDocument{}, err
	}
	// When git:// templates were intentionally deferred for server-side
	// expansion, skip final flat-pipeline parsing (uses: git://... nodes are
	// still present) after verifying the encoded YAML structure is valid.
	verifiedRoot, err := decodeSingleYAMLRoot(rendered, limits, "pipeline")
	if err != nil {
		return nil, false, false, parsedDocument{}, err
	}
	if compiler.hasDeferredGit {
		return rendered, true, true, parsedDocument{}, nil
	}
	// Re-decode the canonical YAML bytes through the strict plain parser to
	// guarantee the stored/rendered bytes pass every YAML and Kernel check.
	parsed, err := parsePipeline(verifiedRoot)
	if err != nil {
		return nil, false, false, parsedDocument{}, err
	}
	return rendered, true, false, parsed, nil
}

func decodeSingleYAMLRoot(data []byte, limits Limits, label string) (*yaml.Node, error) {
	if err := limits.CheckYAMLBytes(len(data)); err != nil {
		return nil, err
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var document yaml.Node
	if err := decoder.Decode(&document); err != nil {
		if err == io.EOF {
			return nil, invalidInputf("%s yaml is empty", label)
		}
		return nil, invalidInputWrap(label+" yaml is malformed", err)
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); err != io.EOF {
		if err != nil {
			return nil, invalidInputWrap(label+" yaml has a malformed trailing document", err)
		}
		return nil, invalidInputf("%s yaml must contain exactly one document", label)
	}
	root := rootNode(&document)
	if root == nil {
		return nil, invalidInputf("%s yaml is empty", label)
	}
	if err := inspectYAML(root, limits, 1); err != nil {
		return nil, err
	}
	return root, nil
}

func actionsUseTemplates(actionsNode *yaml.Node) (bool, error) {
	if actionsNode == nil || actionsNode.Kind != yaml.SequenceNode {
		return false, nil
	}
	for index, item := range actionsNode.Content {
		if item == nil || item.Kind != yaml.MappingNode {
			continue
		}
		entries, err := mappingEntries(item, fmt.Sprintf("action %d", index))
		if err != nil {
			return false, err
		}
		for _, entry := range entries {
			if entry.key == "uses" {
				return true, nil
			}
		}
	}
	return false, nil
}

func encodeCanonicalYAML(root *yaml.Node) ([]byte, error) {
	var buf bytes.Buffer
	encoder := yaml.NewEncoder(&buf)
	encoder.SetIndent(2)
	if err := encoder.Encode(root); err != nil {
		return nil, invalidInputWrap("cannot encode canonical pipeline yaml", err)
	}
	if err := encoder.Close(); err != nil {
		return nil, invalidInputWrap("cannot finalize canonical pipeline yaml", err)
	}
	return buf.Bytes(), nil
}

type templateOrigin struct {
	localDir string
	gitRepo  string
	gitSHA   string
	gitDir   string
}

type gitTemplateCacheKey struct {
	repo string
	path string
	ref  string
}

type gitTemplateCacheEntry struct {
	tpl         *parsedTemplate
	resolvedSHA string
}

type templateCompiler struct {
	ctx               context.Context
	scope             tenancy.Scope
	actor             authorize.Principal
	gitTemplates      GitTemplateFetcher
	deferGitTemplates bool
	hasDeferredGit    bool
	limits            Limits
	maxDepth          int
	canonicalBaseDir  string
	expandedBytes     int
	expandedNodes     int
	nodeOriginDepth   map[*yaml.Node]int
	gitCache          map[gitTemplateCacheKey]gitTemplateCacheEntry
}

func (c *templateCompiler) chargeBytes(n int) error {
	if n <= 0 {
		return nil
	}
	maxBytes := c.limits.MaxYAMLBytes
	if maxBytes < 0 {
		maxBytes = 0
	}
	if n > maxBytes-c.expandedBytes {
		return invalidInputf("expanded template content exceeds maximum of %d bytes", maxBytes)
	}
	c.expandedBytes += n
	return nil
}

func (c *templateCompiler) chargeNodes(n int) error {
	if n <= 0 {
		return nil
	}
	if n > maxExpandedNodes-c.expandedNodes {
		return invalidInputf("expanded template exceeds maximum of %d yaml nodes", maxExpandedNodes)
	}
	c.expandedNodes += n
	return nil
}

func (c *templateCompiler) cloneNode(node *yaml.Node) (*yaml.Node, error) {
	if node == nil {
		return nil, nil
	}
	if err := c.chargeNodes(1); err != nil {
		return nil, err
	}
	if node.Kind == yaml.ScalarNode {
		if err := c.chargeBytes(len(node.Value)); err != nil {
			return nil, err
		}
	}
	cp := &yaml.Node{
		Kind:  node.Kind,
		Style: node.Style,
		Tag:   node.Tag,
		Value: node.Value,
	}
	if orig, ok := c.nodeOriginDepth[node]; ok {
		c.nodeOriginDepth[cp] = orig
	}
	if len(node.Content) > 0 {
		cp.Content = make([]*yaml.Node, len(node.Content))
		for i, child := range node.Content {
			clonedChild, err := c.cloneNode(child)
			if err != nil {
				return nil, err
			}
			cp.Content[i] = clonedChild
		}
	}
	return cp, nil
}

func (c *templateCompiler) expandActionSequence(seqNode *yaml.Node, origin templateOrigin, depth int, stack []string) ([]*yaml.Node, error) {
	items, err := sequenceNodes(seqNode, "actions")
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, invalidInputf("pipeline declares no actions")
	}
	var expanded []*yaml.Node
	for index, item := range items {
		label := fmt.Sprintf("action %d", index)
		entries, err := mappingEntries(item, label)
		if err != nil {
			return nil, err
		}
		hasUses := false
		for _, entry := range entries {
			if entry.key == "uses" {
				hasUses = true
				break
			}
		}
		if !hasUses {
			clonedItem, err := c.cloneNode(item)
			if err != nil {
				return nil, err
			}
			expanded = append(expanded, clonedItem)
			if len(expanded) > maxExpandedActions {
				return nil, invalidInputf("expanded pipeline exceeds maximum of %d actions", maxExpandedActions)
			}
			continue
		}
		produced, err := c.expandUsesAction(item, label, origin, depth, stack)
		if err != nil {
			return nil, err
		}
		expanded = append(expanded, produced...)
		if len(expanded) > maxExpandedActions {
			return nil, invalidInputf("expanded pipeline exceeds maximum of %d actions", maxExpandedActions)
		}
	}
	return expanded, nil
}

type actionOverrides struct {
	name      string
	hasName   bool
	timeout   *yaml.Node
	env       *yaml.Node
	secrets   *yaml.Node
	caches    *yaml.Node
	scripts   *yaml.Node
	resources *yaml.Node
	budget    *yaml.Node
	outputs   *yaml.Node
	subject   *yaml.Node
	revisions []mappingEntry
}

func (c *templateCompiler) expandUsesAction(node *yaml.Node, label string, origin templateOrigin, depth int, stack []string) ([]*yaml.Node, error) {
	entries, err := mappingEntries(node, label)
	if err != nil {
		return nil, err
	}
	var (
		usesNode  *yaml.Node
		withNode  *yaml.Node
		overrides actionOverrides
	)
	for _, entry := range entries {
		switch entry.key {
		case "uses":
			usesNode = entry.value
		case "with":
			withNode = entry.value
		case "name":
			nameVal, err := scalarValue(entry.value, label+" name")
			if err != nil {
				return nil, err
			}
			if _, err := id.ParseActionName(nameVal); err != nil {
				return nil, invalidInputWrap(
					fmt.Sprintf("%s name %q is invalid (must match %s, lowercase kebab-case without consecutive or trailing hyphens, max %d bytes)",
						label, nameVal, id.ActionNamePattern, id.MaxNameLength), err)
			}
			overrides.name = nameVal
			overrides.hasName = true
		case "timeout":
			overrides.timeout = entry.value
		case "env":
			overrides.env = entry.value
		case "secrets":
			overrides.secrets = entry.value
		case "caches":
			overrides.caches = entry.value
		case "scripts":
			overrides.scripts = entry.value
		case "resources":
			overrides.resources = entry.value
		case "budget":
			overrides.budget = entry.value
		case "outputs":
			overrides.outputs = entry.value
		case "subject":
			overrides.subject = entry.value
		case "publishes_revision", "checks_revision":
			overrides.revisions = append(overrides.revisions, entry)
		case "image", "commands", "request":
			return nil, invalidInputf("%s cannot combine uses with %q", label, entry.key)
		default:
			return nil, invalidInputf("%s has unknown field %q", label, entry.key)
		}
	}

	ref, err := scalarValue(usesNode, label+" uses")
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(ref) == "" {
		return nil, invalidInputf("%s uses reference is empty", label)
	}

	nextDepth := depth + 1
	if nextDepth > c.maxDepth {
		return nil, invalidInputf("template expansion depth %d exceeds maximum allowed depth %d (ref %q)", nextDepth, c.maxDepth, ref)
	}

	// When DeferGitTemplates is active (CLI pre-render/prepare mode) and no
	// GitTemplateFetcher is configured, validate the git:// reference syntax
	// locally and keep the action node intact for server-side expansion.
	if strings.HasPrefix(ref, "git://") && c.deferGitTemplates && c.gitTemplates == nil {
		if _, _, _, err := parseGitTemplateRef(ref); err != nil {
			return nil, err
		}
		c.hasDeferredGit = true
		cloned, err := c.cloneNode(node)
		if err != nil {
			return nil, err
		}
		return []*yaml.Node{cloned}, nil
	}

	tpl, canonicalID, nextOrigin, err := c.resolveTemplate(ref, origin)
	if err != nil {
		return nil, err
	}
	for _, active := range stack {
		if active == canonicalID {
			cycle := append(append([]string(nil), stack...), canonicalID)
			return nil, invalidInputf("template cycle detected: %s", strings.Join(cycle, " -> "))
		}
	}
	nextStack := append(append([]string(nil), stack...), canonicalID)

	resolvedParams, err := resolveTemplateParams(tpl, withNode, label)
	if err != nil {
		return nil, err
	}

	var tplScripts []definition.ScriptMount
	if tpl.scriptsNode != nil {
		subScripts, err := c.substituteTemplateNode(tpl.scriptsNode, tpl, resolvedParams, nextDepth)
		if err != nil {
			return nil, err
		}
		tplScripts, err = resolveTemplateScriptsNode(subScripts, nextOrigin, fmt.Sprintf("template %q", ref))
		if err != nil {
			return nil, err
		}
	}

	if tpl.kind == TemplateKindSingle {
		subNode, err := c.substituteTemplateNode(tpl.actionNode, tpl, resolvedParams, nextDepth)
		if err != nil {
			return nil, err
		}
		if subNode == nil || subNode.Kind != yaml.MappingNode {
			return nil, invalidInputf("template %q action must expand to a mapping", ref)
		}
		if err := c.resolveInlineTemplateActionScripts(subNode, nextOrigin, fmt.Sprintf("template %q action", ref)); err != nil {
			return nil, err
		}
		// Check if the single-action template itself delegates via `uses:`.
		subHasUses, err := mappingHasKey(subNode, "uses")
		if err != nil {
			return nil, err
		}
		var expanded []*yaml.Node
		propagatedName := false
		if subHasUses {
			// Propagate caller name down to nested template if subNode has no name.
			if overrides.hasName {
				hasSubName, err := mappingHasKey(subNode, "name")
				if err != nil {
					return nil, err
				}
				if !hasSubName {
					setMappingScalar(subNode, "name", overrides.name)
					propagatedName = true
				}
			}
			expanded, err = c.expandUsesAction(subNode, label, nextOrigin, nextDepth, nextStack)
			if err != nil {
				return nil, err
			}
		} else {
			expanded = []*yaml.Node{subNode}
		}
		if len(tplScripts) > 0 {
			if err := c.applyTemplateScripts(expanded, tplScripts, fmt.Sprintf("template %q", ref)); err != nil {
				return nil, err
			}
		}
		if len(expanded) == 1 {
			deferredUses, err := isDeferredUsesAction(expanded[0])
			if err != nil {
				return nil, err
			}
			if overrides.hasName && !propagatedName {
				if deferredUses {
					return nil, invalidInputf("%s using template %q cannot combine a caller name with a hardcoded name on a deferred git:// delegation", label, ref)
				}
				setMappingScalar(expanded[0], "name", overrides.name)
			} else if !overrides.hasName && !deferredUses {
				hasExpandedName, err := mappingHasKey(expanded[0], "name")
				if err != nil {
					return nil, err
				}
				if !hasExpandedName {
					return nil, invalidInputf("%s using template %q requires a name", label, ref)
				}
			}
			if err := c.applyActionOverrides(expanded[0], overrides, false, label); err != nil {
				return nil, err
			}
			return expanded, nil
		}
		// Single-action template delegated to a multi-action template.
		// Skip prefixing if overrides.name was already propagated down to subNode.
		if overrides.hasName && !propagatedName {
			if _, err := prefixAndRewireActions(expanded, overrides.name, label, c.nodeOriginDepth, nextDepth); err != nil {
				return nil, err
			}
		}
		if err := c.applyMultiActionOverrides(expanded, overrides, label); err != nil {
			return nil, err
		}
		return expanded, nil
	}

	// Multi-action macro template (`actions: [...]`).
	subSeq, err := c.substituteTemplateNode(tpl.actionsNode, tpl, resolvedParams, nextDepth)
	if err != nil {
		return nil, err
	}
	subItems, err := sequenceNodes(subSeq, fmt.Sprintf("template %q actions", ref))
	if err != nil {
		return nil, err
	}
	if len(subItems) == 0 {
		return nil, invalidInputf("template %q declares no actions", ref)
	}

	// Track earlier sibling step renames when caller supplies a prefix `name`.
	renamedSteps := make(map[string]string, len(subItems))
	var expanded []*yaml.Node
	for stepIdx, stepNode := range subItems {
		stepLabel := fmt.Sprintf("template %q action %d", ref, stepIdx)
		if stepNode == nil || stepNode.Kind != yaml.MappingNode {
			return nil, invalidInputf("%s must be a mapping", stepLabel)
		}
		if err := c.resolveInlineTemplateActionScripts(stepNode, nextOrigin, stepLabel); err != nil {
			return nil, err
		}
		if len(renamedSteps) > 0 {
			rewriteSiblingReferences(stepNode, renamedSteps, c.nodeOriginDepth, nextDepth)
		}
		rawStepName, hasRawStepName, err := mappingStringValue(stepNode, "name")
		if err != nil {
			return nil, err
		}
		stepHasUses, err := mappingHasKey(stepNode, "uses")
		if err != nil {
			return nil, err
		}

		scopedStepName := rawStepName
		if overrides.hasName && hasRawStepName {
			scopedStepName = overrides.name + "-" + rawStepName
			if _, err := id.ParseActionName(scopedStepName); err != nil {
				return nil, invalidInputWrap(fmt.Sprintf("%s scoped action name %q is invalid", stepLabel, scopedStepName), err)
			}
			setMappingScalar(stepNode, "name", scopedStepName)
		}

		if stepHasUses {
			nested, err := c.expandUsesAction(stepNode, stepLabel, nextOrigin, nextDepth, nextStack)
			if err != nil {
				return nil, err
			}
			if overrides.hasName && !hasRawStepName {
				if len(nested) == 1 {
					deferred, derr := isDeferredUsesAction(nested[0])
					if derr != nil {
						return nil, derr
					}
					if deferred {
						return nil, invalidInputf("%s delegating to a git:// template inside a named local multi-action template requires an explicit step name", stepLabel)
					}
				}
				nestedRenamed, err := prefixAndRewireActions(nested, overrides.name, stepLabel, c.nodeOriginDepth, nextDepth+1)
				if err != nil {
					return nil, err
				}
				for orig, scoped := range nestedRenamed {
					renamedSteps[orig] = scoped
				}
			} else if overrides.hasName && hasRawStepName {
				for _, act := range nested {
					actName, ok, err := mappingStringValue(act, "name")
					if err != nil {
						return nil, err
					}
					if ok {
						if orig, trimmed := strings.CutPrefix(actName, overrides.name+"-"); trimmed && orig != "" {
							renamedSteps[orig] = actName
						}
					}
				}
			}
			expanded = append(expanded, nested...)
		} else {
			if !hasRawStepName {
				return nil, invalidInputf("%s has no name", stepLabel)
			}
			if _, err := id.ParseActionName(scopedStepName); err != nil {
				return nil, invalidInputWrap(fmt.Sprintf("%s name %q is invalid", stepLabel, scopedStepName), err)
			}
			expanded = append(expanded, stepNode)
			if overrides.hasName {
				renamedSteps[rawStepName] = scopedStepName
			}
		}
		if len(expanded) > maxExpandedActions {
			return nil, invalidInputf("expanded pipeline exceeds maximum of %d actions", maxExpandedActions)
		}
	}

	if len(tplScripts) > 0 {
		if err := c.applyTemplateScripts(expanded, tplScripts, fmt.Sprintf("template %q", ref)); err != nil {
			return nil, err
		}
	}
	if err := c.applyMultiActionOverrides(expanded, overrides, label); err != nil {
		return nil, err
	}
	return expanded, nil
}

func prefixAndRewireActions(actions []*yaml.Node, prefix, label string, originDepths map[*yaml.Node]int, ownerDepth int) (map[string]string, error) {
	renamed := make(map[string]string, len(actions))
	for i, act := range actions {
		if len(renamed) > 0 {
			rewriteSiblingReferences(act, renamed, originDepths, ownerDepth)
		}
		name, ok, err := mappingStringValue(act, "name")
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, invalidInputf("%s expanded action %d has no name", label, i)
		}
		scoped := prefix + "-" + name
		if _, err := id.ParseActionName(scoped); err != nil {
			return nil, invalidInputWrap(fmt.Sprintf("%s scoped action name %q is invalid", label, scoped), err)
		}
		setMappingScalar(act, "name", scoped)
		renamed[name] = scoped
	}
	return renamed, nil
}

// rewriteSiblingReferences rewrites `{from: <sibling>.outputs.<key>}` mappings
// inside `subject`, `checks_revision` or `with` when template steps are prefixed.
// Any node whose recorded origin depth is < currentDepth was supplied by an
// enclosing caller via `with:` and is skipped so caller references are never
// hijacked by an internal step of the same name.
func rewriteSiblingReferences(node *yaml.Node, renamed map[string]string, originDepths map[*yaml.Node]int, currentDepth int) {
	if node == nil || len(renamed) == 0 {
		return
	}
	if origDepth, ok := originDepths[node]; ok && origDepth < currentDepth {
		return
	}
	switch node.Kind {
	case yaml.MappingNode:
		if len(node.Content) == 2 &&
			node.Content[0].Kind == yaml.ScalarNode && node.Content[0].Value == "from" &&
			node.Content[1].Kind == yaml.ScalarNode && node.Content[1].Tag == "!!str" {
			if origDepth, ok := originDepths[node.Content[1]]; ok && origDepth < currentDepth {
				return
			}
			if before, after, ok := strings.Cut(node.Content[1].Value, ".outputs."); ok {
				if replacement, found := renamed[before]; found {
					node.Content[1].Value = replacement + ".outputs." + after
				}
			}
			return
		}
		for i := 0; i < len(node.Content); i += 2 {
			rewriteSiblingReferences(node.Content[i+1], renamed, originDepths, currentDepth)
		}
	case yaml.SequenceNode:
		for _, child := range node.Content {
			rewriteSiblingReferences(child, renamed, originDepths, currentDepth)
		}
	}
}

func (c *templateCompiler) resolveTemplate(ref string, origin templateOrigin) (*parsedTemplate, string, templateOrigin, error) {
	if strings.HasPrefix(ref, "kodema/") {
		loadBuiltinTemplates()
		tpl, ok := builtinTemplatesByID[ref]
		if !ok {
			return nil, "", templateOrigin{}, invalidInputf("unknown built-in pipeline template %q", ref)
		}
		return tpl, ref, templateOrigin{}, nil
	}
	if strings.HasPrefix(ref, "git://") {
		repo, relPath, gitRef, err := parseGitTemplateRef(ref)
		if err != nil {
			return nil, "", templateOrigin{}, err
		}
		tpl, resolvedSHA, err := c.fetchAndParseGitTemplate(ref, repo, relPath, gitRef)
		if err != nil {
			return nil, "", templateOrigin{}, err
		}
		canonicalID := canonicalGitTemplateID(repo, relPath, resolvedSHA)
		return tpl, canonicalID, templateOrigin{
			gitRepo: repo,
			gitSHA:  resolvedSHA,
			gitDir:  posixDir(relPath),
		}, nil
	}
	if strings.HasPrefix(ref, "./") || strings.HasPrefix(ref, "../") {
		if origin.gitRepo != "" {
			resolvedPath, err := resolveGitRelativeTemplatePath(origin.gitDir, ref)
			if err != nil {
				return nil, "", templateOrigin{}, err
			}
			tpl, resolvedSHA, err := c.fetchAndParseGitTemplate(ref, origin.gitRepo, resolvedPath, origin.gitSHA)
			if err != nil {
				return nil, "", templateOrigin{}, err
			}
			if resolvedSHA != origin.gitSHA {
				return nil, "", templateOrigin{}, fault.New(fault.DependencyUnavailable,
					fmt.Sprintf("git template fetcher changed pinned commit %q to %q for %q", origin.gitSHA, resolvedSHA, ref))
			}
			canonicalID := canonicalGitTemplateID(origin.gitRepo, resolvedPath, resolvedSHA)
			return tpl, canonicalID, templateOrigin{
				gitRepo: origin.gitRepo,
				gitSHA:  resolvedSHA,
				gitDir:  posixDir(resolvedPath),
			}, nil
		}
		if strings.HasPrefix(ref, "../") {
			return nil, "", templateOrigin{}, invalidInputf("local pipeline template path %q must not traverse parent directories", ref)
		}
		if c.canonicalBaseDir == "" {
			return nil, "", templateOrigin{}, invalidInputf("local pipeline template %q cannot be resolved on the server; expand it locally with 'kodema pipeline apply' or 'kodema pipeline render'", ref)
		}
		baseForRef := origin.localDir
		if baseForRef == "" {
			baseForRef = c.canonicalBaseDir
		}
		realPath, err := resolveLocalTemplatePath(c.canonicalBaseDir, baseForRef, ref)
		if err != nil {
			return nil, "", templateOrigin{}, err
		}
		f, err := os.Open(realPath)
		if err != nil {
			return nil, "", templateOrigin{}, invalidInputWrap(fmt.Sprintf("local pipeline template %q is unreadable", ref), err)
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil {
			return nil, "", templateOrigin{}, invalidInputWrap(fmt.Sprintf("local pipeline template %q is inaccessible", ref), err)
		}
		if !fi.Mode().IsRegular() {
			return nil, "", templateOrigin{}, invalidInputf("local pipeline template %q must be a regular file", ref)
		}
		maxBytes := c.limits.MaxYAMLBytes
		if maxBytes < 0 {
			maxBytes = 0
		}
		raw, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)+1))
		if err != nil {
			return nil, "", templateOrigin{}, invalidInputWrap(fmt.Sprintf("local pipeline template %q is unreadable", ref), err)
		}
		if err := c.limits.CheckYAMLBytes(len(raw)); err != nil {
			return nil, "", templateOrigin{}, err
		}
		tpl, err := parseTemplateDocument(ref, raw, c.limits)
		if err != nil {
			return nil, "", templateOrigin{}, err
		}
		return tpl, realPath, templateOrigin{localDir: filepath.Dir(realPath)}, nil
	}
	return nil, "", templateOrigin{}, invalidInputf("unsupported pipeline template reference %q (must be a built-in kodema/<name>@v1 template, a git://<repo>/<path>@<ref> template, or a local ./<path> file)", ref)
}

func canonicalGitTemplateID(repo, relPath, resolvedSHA string) string {
	return "git://" + repo + "//" + relPath + "@" + resolvedSHA
}

func posixDir(relPath string) string {
	idx := strings.LastIndexByte(relPath, '/')
	if idx < 0 {
		return ""
	}
	return relPath[:idx]
}

// parseGitTemplateRef parses and strictly validates a `git://<repo>/<path>@<ref>`
// or multi-segment `git://<repo>//<path>@<ref>` template reference.
//
// Rules:
//   - Explicit `@<ref>` is mandatory.
//   - When `//` is absent, the first path segment is `<repo>` and the remainder
//     is `<path>` (e.g. `git://templates/ci/verify.yaml@v1`).
//   - When `//` is present, `<repo>` before `//` may contain multiple segments
//     (e.g. `git://platform/templates//ci/verify.yaml@v1`); at most one `//` is
//     allowed.
//   - `<repo>` must be a valid tenant-relative repository name and must never
//     reference `admin` (or `admin/...`, in any case).
//   - `<path>` must be a clean `.yaml`/`.yml` relative path without leading `/`,
//     backslashes, `..`, empty segments, or `.git` segments.
func parseGitTemplateRef(raw string) (repo, relPath, gitRef string, err error) {
	if !strings.HasPrefix(raw, "git://") {
		return "", "", "", invalidInputf("git template reference %q must start with git://", raw)
	}
	if !utf8.ValidString(raw) {
		return "", "", "", invalidInputf("git template reference must be valid UTF-8")
	}
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if ch <= 0x20 || ch == 0x7f || ch == '\\' {
			return "", "", "", invalidInputf("git template reference %q contains whitespace, backslash, or control characters", raw)
		}
	}
	rest := strings.TrimPrefix(raw, "git://")
	atCount := strings.Count(rest, "@")
	if atCount == 0 {
		return "", "", "", invalidInputf("git template reference %q must include an explicit @<ref>", raw)
	}
	if atCount > 1 {
		return "", "", "", invalidInputf("git template reference %q must contain exactly one '@'", raw)
	}
	target, refPart, _ := strings.Cut(rest, "@")
	if target == "" || refPart == "" {
		return "", "", "", invalidInputf("git template reference %q must specify <repo>/<path>@<ref>", raw)
	}
	if err := validateGitTemplateRefName(refPart); err != nil {
		return "", "", "", err
	}
	if strings.HasPrefix(target, "/") || strings.HasSuffix(target, "/") {
		return "", "", "", invalidInputf("git template reference %q has an invalid leading or trailing '/'", raw)
	}
	if strings.Contains(target, "//") {
		repoPart, pathPart, _ := strings.Cut(target, "//")
		if repoPart == "" || pathPart == "" {
			return "", "", "", invalidInputf("git template reference %q must specify both repository and path around '//'", raw)
		}
		if strings.Contains(pathPart, "//") {
			return "", "", "", invalidInputf("git template path %q must not contain empty segments", pathPart)
		}
		repo = repoPart
		relPath = pathPart
	} else {
		repoPart, pathPart, ok := strings.Cut(target, "/")
		if !ok || repoPart == "" || pathPart == "" {
			return "", "", "", invalidInputf("git template reference %q must specify both <repo> and <path>", raw)
		}
		repo = repoPart
		relPath = pathPart
	}
	if err := validateGitTemplateRepo(repo); err != nil {
		return "", "", "", err
	}
	if err := validateGitTemplateFilePath(relPath); err != nil {
		return "", "", "", err
	}
	return repo, relPath, refPart, nil
}

func validateGitTemplateRepo(repo string) error {
	firstSeg := repo
	if before, _, ok := strings.Cut(repo, "/"); ok {
		firstSeg = before
	}
	if strings.EqualFold(firstSeg, "admin") || strings.EqualFold(firstSeg, "admin.git") {
		return invalidInputf("git template repository %q is reserved and cannot be used", repo)
	}
	if err := definition.ValidateScriptRepository(repo); err != nil {
		return invalidInputWrap(fmt.Sprintf("git template repository %q is invalid", repo), err)
	}
	return nil
}

func validateGitTemplateRefName(ref string) error {
	if ref == "" || len(ref) > definition.MaxScriptRefLength {
		return invalidInputf("git template ref %q is invalid", ref)
	}
	if definition.IsHexCommit(ref) {
		return nil
	}
	if strings.EqualFold(ref, "HEAD") {
		return invalidInputf("git template ref %q is not allowed; specify an explicit branch, tag, or 40-hex commit SHA", ref)
	}
	if strings.HasPrefix(ref, "refs/") {
		if err := definition.ValidateScriptRef(ref); err != nil {
			return invalidInputWrap(fmt.Sprintf("git template ref %q is invalid", ref), err)
		}
		return nil
	}
	if err := definition.ValidateScriptRef("refs/heads/" + ref); err != nil {
		return invalidInputWrap(fmt.Sprintf("git template ref %q is invalid", ref), err)
	}
	return nil
}

func validateGitTemplateFilePath(relPath string) error {
	if relPath == "" {
		return invalidInputf("git template path is empty")
	}
	if len(relPath) > definition.MaxScriptPathLength {
		return invalidInputf("git template path %q exceeds %d bytes", relPath, definition.MaxScriptPathLength)
	}
	if !utf8.ValidString(relPath) {
		return invalidInputf("git template path must be valid UTF-8")
	}
	if strings.HasPrefix(relPath, "/") || strings.HasSuffix(relPath, "/") {
		return invalidInputf("git template path %q must be a clean relative path without leading or trailing '/'", relPath)
	}
	if strings.ContainsRune(relPath, '\\') {
		return invalidInputf("git template path %q must not contain backslashes", relPath)
	}
	for i := 0; i < len(relPath); i++ {
		if relPath[i] < 0x20 || relPath[i] == 0x7f {
			return invalidInputf("git template path %q contains a control character", relPath)
		}
	}
	for seg := range strings.SplitSeq(relPath, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.HasPrefix(seg, "..") {
			return invalidInputf("git template path %q has an invalid segment %q", relPath, seg)
		}
		if strings.EqualFold(seg, ".git") {
			return invalidInputf("git template path %q must not reference '.git'", relPath)
		}
	}
	if !strings.HasSuffix(relPath, ".yaml") && !strings.HasSuffix(relPath, ".yml") {
		return invalidInputf("git template path %q must end with .yaml or .yml", relPath)
	}
	return nil
}

// resolveGitRelativeTemplatePath resolves a `./` or `../` template path inside
// a `git://` template strictly within the repository root (POSIX slashes only).
func resolveGitRelativeTemplatePath(currentGitDir, ref string) (string, error) {
	if !utf8.ValidString(ref) {
		return "", invalidInputf("relative git template path must be valid UTF-8")
	}
	if strings.ContainsRune(ref, 0) || strings.ContainsRune(ref, '\\') {
		return "", invalidInputf("relative git template path %q is invalid", ref)
	}
	for i := 0; i < len(ref); i++ {
		if ref[i] < 0x20 || ref[i] == 0x7f {
			return "", invalidInputf("relative git template path %q contains a control character", ref)
		}
	}
	if ref == "." || ref == "./" || ref == ".." || ref == "../" || strings.HasSuffix(ref, "/") {
		return "", invalidInputf("relative git template path %q must name a template file", ref)
	}
	var stack []string
	if currentGitDir != "" {
		stack = append(stack, strings.Split(currentGitDir, "/")...)
	}
	for seg := range strings.SplitSeq(ref, "/") {
		switch seg {
		case "":
			return "", invalidInputf("relative git template path %q must not contain empty segments", ref)
		case ".":
			continue
		case "..":
			if len(stack) == 0 {
				return "", invalidInputf("relative git template path %q escapes the repository root", ref)
			}
			stack = stack[:len(stack)-1]
		default:
			if strings.EqualFold(seg, ".git") {
				return "", invalidInputf("relative git template path %q must not reference '.git'", ref)
			}
			if strings.HasPrefix(seg, "..") {
				return "", invalidInputf("relative git template path %q has an invalid segment %q", ref, seg)
			}
			stack = append(stack, seg)
		}
	}
	if len(stack) == 0 {
		return "", invalidInputf("relative git template path %q must name a template file", ref)
	}
	resolved := strings.Join(stack, "/")
	if err := validateGitTemplateFilePath(resolved); err != nil {
		return "", err
	}
	return resolved, nil
}

func (c *templateCompiler) fetchAndParseGitTemplate(displayRef, repo, relPath, gitRef string) (*parsedTemplate, string, error) {
	if c.gitTemplates == nil {
		return nil, "", fault.New(fault.DependencyUnavailable,
			fmt.Sprintf("git template %q cannot be resolved because no Git template fetcher is configured", displayRef))
	}
	cacheKey := gitTemplateCacheKey{repo: repo, path: relPath, ref: gitRef}
	if cached, ok := c.gitCache[cacheKey]; ok {
		return cached.tpl, cached.resolvedSHA, nil
	}
	result, err := c.gitTemplates.FetchGitTemplate(c.ctx, c.scope, c.actor, GitTemplateRequest{
		Repository: repo,
		Path:       relPath,
		Ref:        gitRef,
	})
	if err != nil {
		return nil, "", gitTemplateFetcherFault(displayRef, err)
	}
	if !definition.IsHexCommit(result.ResolvedSHA) {
		return nil, "", fault.New(fault.DependencyUnavailable,
			fmt.Sprintf("git template %q did not resolve to an immutable 40-hex commit SHA", displayRef))
	}
	if len(result.Content) > MaxGitTemplateBytes {
		return nil, "", invalidInputf("git template %q is %d bytes; at most %d bytes are allowed", displayRef, len(result.Content), MaxGitTemplateBytes)
	}
	tplLimits := c.limits
	if tplLimits.MaxYAMLBytes == 0 || tplLimits.MaxYAMLBytes > MaxGitTemplateBytes {
		tplLimits.MaxYAMLBytes = MaxGitTemplateBytes
	}
	tpl, err := parseTemplateDocument(displayRef, result.Content, tplLimits)
	if err != nil {
		return nil, "", err
	}
	entry := gitTemplateCacheEntry{
		tpl:         tpl,
		resolvedSHA: result.ResolvedSHA,
	}
	c.gitCache[cacheKey] = entry
	c.gitCache[gitTemplateCacheKey{repo: repo, path: relPath, ref: result.ResolvedSHA}] = entry
	return tpl, result.ResolvedSHA, nil
}

func gitTemplateFetcherFault(ref string, err error) error {
	if class, ok := fault.ClassOf(err); ok {
		detail, hasDetail := fault.MessageOf(err)
		switch class {
		case fault.Forbidden, fault.NotFound, fault.InvalidInput, fault.DependencyUnavailable, fault.DeadlineExpired:
			if hasDetail && strings.TrimSpace(detail) != "" {
				return fault.Wrap(class, fmt.Sprintf("template %q: %s", ref, detail), err)
			}
			return err
		}
	}
	return fault.Wrap(fault.DependencyUnavailable, fmt.Sprintf("template %q: git template repository is unavailable", ref), err)
}

func isWithinDir(canonicalBaseDir, target string) bool {
	rel, err := filepath.Rel(canonicalBaseDir, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return false
	}
	return true
}

func resolveLocalTemplatePath(canonicalBaseDir, currentDir, ref string) (string, error) {
	if strings.ContainsRune(ref, 0) || strings.ContainsRune(ref, '\\') {
		return "", invalidInputf("local pipeline template path %q is invalid", ref)
	}
	if ref == "." || ref == "./" {
		return "", invalidInputf("local pipeline template path %q must name a file", ref)
	}
	for segment := range strings.SplitSeq(ref, "/") {
		if segment == ".." {
			return "", invalidInputf("local pipeline template path %q must not traverse parent directories", ref)
		}
	}
	candidate := filepath.Join(currentDir, filepath.FromSlash(ref))
	realTarget, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		// If candidate is a symlink pointing outside canonicalBaseDir (even if
		// dangling or unreadable), report the uniform confinement error rather
		// than leaking host filesystem existence or permission details.
		if linkTarget, rlErr := os.Readlink(candidate); rlErr == nil {
			resolvedLink := linkTarget
			if !filepath.IsAbs(resolvedLink) {
				resolvedLink = filepath.Join(filepath.Dir(candidate), resolvedLink)
			}
			if !isWithinDir(canonicalBaseDir, filepath.Clean(resolvedLink)) {
				return "", invalidInputf("local pipeline template %q escapes the allowed template directory", ref)
			}
		}
		if os.IsNotExist(err) {
			return "", invalidInputf("local pipeline template %q does not exist", ref)
		}
		return "", invalidInputWrap(fmt.Sprintf("local pipeline template %q cannot be resolved", ref), err)
	}
	if !isWithinDir(canonicalBaseDir, realTarget) {
		return "", invalidInputf("local pipeline template %q escapes the allowed template directory", ref)
	}
	info, err := os.Stat(realTarget)
	if err != nil {
		return "", invalidInputWrap(fmt.Sprintf("local pipeline template %q is inaccessible", ref), err)
	}
	if !info.Mode().IsRegular() {
		if info.IsDir() {
			return "", invalidInputf("local pipeline template %q is a directory", ref)
		}
		return "", invalidInputf("local pipeline template %q must be a regular file", ref)
	}
	return realTarget, nil
}

var validParamNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,63}$`)

func parseTemplateDocument(ref string, data []byte, limits Limits) (*parsedTemplate, error) {
	root, err := decodeSingleYAMLRoot(data, limits, fmt.Sprintf("template %q", ref))
	if err != nil {
		return nil, err
	}
	entries, err := mappingEntries(root, fmt.Sprintf("template %q", ref))
	if err != nil {
		return nil, err
	}

	tpl := &parsedTemplate{
		ref:         ref,
		paramsByKey: make(map[string]parsedParamSpec),
		rawYAML:     string(data),
	}
	var (
		hasKind    bool
		paramsNode *yaml.Node
	)
	for _, entry := range entries {
		switch entry.key {
		case "kind":
			val, err := scalarValue(entry.value, fmt.Sprintf("template %q kind", ref))
			if err != nil {
				return nil, err
			}
			if val != "template" {
				return nil, invalidInputf("template %q has unsupported kind %q (want \"template\")", ref, val)
			}
			hasKind = true
		case "name":
			val, err := scalarValue(entry.value, fmt.Sprintf("template %q name", ref))
			if err != nil {
				return nil, err
			}
			tpl.name = val
		case "description":
			val, err := scalarValue(entry.value, fmt.Sprintf("template %q description", ref))
			if err != nil {
				return nil, err
			}
			tpl.description = val
		case "params":
			paramsNode = entry.value
		case "scripts":
			tpl.scriptsNode = entry.value
		case "action":
			tpl.actionNode = entry.value
		case "actions":
			tpl.actionsNode = entry.value
		default:
			return nil, invalidInputf("template %q has unknown field %q", ref, entry.key)
		}
	}

	if !hasKind {
		return nil, invalidInputf("template %q must declare kind: template", ref)
	}
	if tpl.scriptsNode != nil {
		if _, err := sequenceNodes(tpl.scriptsNode, fmt.Sprintf("template %q scripts", ref)); err != nil {
			return nil, err
		}
	}

	if tpl.actionNode != nil && tpl.actionsNode != nil {
		return nil, invalidInputf("template %q cannot declare both action and actions", ref)
	}
	if tpl.actionNode == nil && tpl.actionsNode == nil {
		return nil, invalidInputf("template %q must declare either action or actions", ref)
	}
	if tpl.actionNode != nil {
		if tpl.actionNode.Kind != yaml.MappingNode {
			return nil, invalidInputf("template %q action must be a mapping", ref)
		}
		tpl.kind = TemplateKindSingle
	} else {
		items, err := sequenceNodes(tpl.actionsNode, fmt.Sprintf("template %q actions", ref))
		if err != nil {
			return nil, err
		}
		if len(items) == 0 {
			return nil, invalidInputf("template %q actions must not be empty", ref)
		}
		tpl.kind = TemplateKindMulti
	}

	if paramsNode != nil {
		items, err := sequenceNodes(paramsNode, fmt.Sprintf("template %q params", ref))
		if err != nil {
			return nil, err
		}
		for idx, item := range items {
			param, err := parseTemplateParamSpec(ref, idx, item)
			if err != nil {
				return nil, err
			}
			if _, dup := tpl.paramsByKey[param.name]; dup {
				return nil, invalidInputf("template %q has duplicate param %q", ref, param.name)
			}
			tpl.paramsByKey[param.name] = param
			tpl.params = append(tpl.params, param)
		}
	}

	return tpl, nil
}

func parseTemplateParamSpec(ref string, index int, node *yaml.Node) (parsedParamSpec, error) {
	label := fmt.Sprintf("template %q param %d", ref, index)
	entries, err := mappingEntries(node, label)
	if err != nil {
		return parsedParamSpec{}, err
	}
	spec := parsedParamSpec{
		paramType: "string",
	}
	var defaultNode *yaml.Node
	for _, entry := range entries {
		switch entry.key {
		case "name":
			val, err := scalarValue(entry.value, label+" name")
			if err != nil {
				return parsedParamSpec{}, err
			}
			if !validParamNamePattern.MatchString(val) {
				return parsedParamSpec{}, invalidInputf("%s name %q is invalid", label, val)
			}
			spec.name = val
		case "type":
			val, err := scalarValue(entry.value, label+" type")
			if err != nil {
				return parsedParamSpec{}, err
			}
			switch val {
			case "string", "int", "bool", "list", "map", "any":
				spec.paramType = val
			default:
				return parsedParamSpec{}, invalidInputf("%s has unknown type %q", label, val)
			}
		case "required":
			val, err := boolValue(entry.value, label+" required")
			if err != nil {
				return parsedParamSpec{}, err
			}
			spec.required = val
		case "default":
			defaultNode = entry.value
		case "description":
			val, err := scalarValue(entry.value, label+" description")
			if err != nil {
				return parsedParamSpec{}, err
			}
			spec.description = val
		default:
			return parsedParamSpec{}, invalidInputf("%s has unknown field %q", label, entry.key)
		}
	}
	if spec.name == "" {
		return parsedParamSpec{}, invalidInputf("%s has no name", label)
	}
	if defaultNode != nil && !(defaultNode.Kind == yaml.ScalarNode && defaultNode.Tag == "!!null") {
		if spec.required {
			return parsedParamSpec{}, invalidInputf("template %q param %q cannot be both required and have a default", ref, spec.name)
		}
		if err := validateParamValueType(ref, spec.name, spec.paramType, defaultNode); err != nil {
			return parsedParamSpec{}, err
		}
		spec.hasDefault = true
		spec.defaultNode = cloneYAMLNode(defaultNode)
		spec.defaultVal = yamlNodeToValue(defaultNode)
	}
	return spec, nil
}

type resolvedParam struct {
	node       *yaml.Node
	fromCaller bool
}

func resolveTemplateParams(tpl *parsedTemplate, withNode *yaml.Node, label string) (map[string]resolvedParam, error) {
	provided := make(map[string]resolvedParam)
	if withNode != nil {
		entries, err := mappingEntries(withNode, label+" with")
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			spec, known := tpl.paramsByKey[entry.key]
			if !known {
				return nil, invalidInputf("%s: template %q has no parameter %q", label, tpl.ref, entry.key)
			}
			if entry.value.Kind == yaml.ScalarNode && entry.value.Tag == "!!null" {
				if spec.required {
					return nil, invalidInputf("%s: template %q requires parameter %q", label, tpl.ref, spec.name)
				}
				provided[entry.key] = resolvedParam{node: nil, fromCaller: true}
				continue
			}
			if err := validateParamValueType(tpl.ref, spec.name, spec.paramType, entry.value); err != nil {
				return nil, err
			}
			provided[entry.key] = resolvedParam{node: entry.value, fromCaller: true}
		}
	}

	resolved := make(map[string]resolvedParam, len(tpl.params))
	for _, spec := range tpl.params {
		if val, ok := provided[spec.name]; ok {
			resolved[spec.name] = val
			continue
		}
		if spec.required {
			return nil, invalidInputf("%s: template %q requires parameter %q", label, tpl.ref, spec.name)
		}
		if spec.hasDefault {
			resolved[spec.name] = resolvedParam{node: spec.defaultNode, fromCaller: false}
		} else {
			resolved[spec.name] = resolvedParam{node: nil, fromCaller: false}
		}
	}
	return resolved, nil
}

func validateParamValueType(ref, name, paramType string, node *yaml.Node) error {
	if node == nil {
		return invalidInputf("template %q parameter %q expects type %s", ref, name, paramType)
	}
	switch paramType {
	case "string":
		if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
			return invalidInputf("template %q parameter %q expects type string", ref, name)
		}
	case "int":
		if node.Kind != yaml.ScalarNode || node.Tag != "!!int" {
			return invalidInputf("template %q parameter %q expects type int", ref, name)
		}
		if _, err := strconv.ParseInt(node.Value, 10, 64); err != nil {
			return invalidInputf("template %q parameter %q is not a valid integer", ref, name)
		}
	case "bool":
		if node.Kind != yaml.ScalarNode || node.Tag != "!!bool" {
			return invalidInputf("template %q parameter %q expects type bool", ref, name)
		}
	case "list":
		if node.Kind != yaml.SequenceNode {
			return invalidInputf("template %q parameter %q expects type list", ref, name)
		}
	case "map":
		if node.Kind != yaml.MappingNode {
			return invalidInputf("template %q parameter %q expects type map", ref, name)
		}
	case "any":
		if node.Kind != yaml.ScalarNode && node.Kind != yaml.SequenceNode && node.Kind != yaml.MappingNode {
			return invalidInputf("template %q parameter %q has unsupported yaml kind", ref, name)
		}
	default:
		return invalidInputf("template %q parameter %q has unknown type %q", ref, name, paramType)
	}
	return nil
}

var (
	exactParamExprPattern  = regexp.MustCompile(`^\{\{\s*params\.([A-Za-z_][A-Za-z0-9_-]*)\s*\}\}$`)
	anyParamsBracesPattern = regexp.MustCompile(`\{\{\s*params\b[^}]*\}\}`)
	innerParamExprPattern  = regexp.MustCompile(`^\{\{\s*params\.([A-Za-z_][A-Za-z0-9_-]*)\s*\}\}$`)
)

func (c *templateCompiler) cloneParamNode(rp resolvedParam, templateDepth int) (*yaml.Node, error) {
	cloned, err := c.cloneNode(rp.node)
	if err != nil {
		return nil, err
	}
	if rp.fromCaller && cloned != nil {
		c.markOriginDepth(cloned, templateDepth-1)
	}
	return cloned, nil
}

func (c *templateCompiler) markOriginDepth(node *yaml.Node, origin int) {
	if node == nil {
		return
	}
	effective := origin
	if prev, ok := c.nodeOriginDepth[node]; ok && prev < effective {
		effective = prev
	}
	c.nodeOriginDepth[node] = effective
	for _, child := range node.Content {
		c.markOriginDepth(child, effective)
	}
}

func (c *templateCompiler) substituteTemplateNode(node *yaml.Node, tpl *parsedTemplate, params map[string]resolvedParam, templateDepth int) (*yaml.Node, error) {
	if node == nil {
		return nil, nil
	}
	switch node.Kind {
	case yaml.MappingNode:
		if err := c.chargeNodes(1); err != nil {
			return nil, err
		}
		out := &yaml.Node{
			Kind:  yaml.MappingNode,
			Tag:   "!!map",
			Style: node.Style,
		}
		for i := 0; i < len(node.Content); i += 2 {
			keyNode := node.Content[i]
			valNode := node.Content[i+1]

			newKey, err := c.substituteStringNode(keyNode, tpl, params)
			if err != nil {
				return nil, err
			}
			if valNode.Kind == yaml.ScalarNode && valNode.Tag == "!!str" {
				if match := exactParamExprPattern.FindStringSubmatch(valNode.Value); match != nil {
					paramName := match[1]
					if _, declared := tpl.paramsByKey[paramName]; !declared {
						return nil, invalidInputf("template %q references undefined parameter %q", tpl.ref, paramName)
					}
					rp := params[paramName]
					if rp.node == nil {
						// Optional parameter with no value: omit this mapping key cleanly.
						continue
					}
					clonedVal, err := c.cloneParamNode(rp, templateDepth)
					if err != nil {
						return nil, err
					}
					out.Content = append(out.Content, newKey, clonedVal)
					continue
				}
			}
			newVal, err := c.substituteTemplateNode(valNode, tpl, params, templateDepth)
			if err != nil {
				return nil, err
			}
			out.Content = append(out.Content, newKey, newVal)
		}
		return out, nil

	case yaml.SequenceNode:
		if err := c.chargeNodes(1); err != nil {
			return nil, err
		}
		out := &yaml.Node{
			Kind:  yaml.SequenceNode,
			Tag:   "!!seq",
			Style: node.Style,
		}
		for _, item := range node.Content {
			if item.Kind == yaml.ScalarNode && item.Tag == "!!str" {
				if match := exactParamExprPattern.FindStringSubmatch(item.Value); match != nil {
					paramName := match[1]
					if _, declared := tpl.paramsByKey[paramName]; !declared {
						return nil, invalidInputf("template %q references undefined parameter %q", tpl.ref, paramName)
					}
					rp := params[paramName]
					if rp.node == nil {
						continue
					}
					clonedItem, err := c.cloneParamNode(rp, templateDepth)
					if err != nil {
						return nil, err
					}
					out.Content = append(out.Content, clonedItem)
					continue
				}
			}
			newItem, err := c.substituteTemplateNode(item, tpl, params, templateDepth)
			if err != nil {
				return nil, err
			}
			out.Content = append(out.Content, newItem)
		}
		return out, nil

	case yaml.ScalarNode:
		if node.Tag != "!!str" {
			return c.cloneNode(node)
		}
		if match := exactParamExprPattern.FindStringSubmatch(node.Value); match != nil {
			paramName := match[1]
			if _, declared := tpl.paramsByKey[paramName]; !declared {
				return nil, invalidInputf("template %q references undefined parameter %q", tpl.ref, paramName)
			}
			rp := params[paramName]
			if rp.node == nil {
				return nil, invalidInputf("template %q references unset optional parameter %q", tpl.ref, paramName)
			}
			return c.cloneParamNode(rp, templateDepth)
		}
		return c.substituteStringNode(node, tpl, params)

	default:
		return c.cloneNode(node)
	}
}

func (c *templateCompiler) substituteStringNode(node *yaml.Node, tpl *parsedTemplate, params map[string]resolvedParam) (*yaml.Node, error) {
	if node == nil {
		return nil, nil
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return c.cloneNode(node)
	}
	matches := anyParamsBracesPattern.FindAllStringIndex(node.Value, -1)
	if len(matches) == 0 {
		return c.cloneNode(node)
	}
	if err := c.chargeNodes(1); err != nil {
		return nil, err
	}
	var b strings.Builder
	last := 0
	for _, loc := range matches {
		seg := node.Value[last:loc[0]]
		if err := c.chargeBytes(len(seg)); err != nil {
			return nil, err
		}
		b.WriteString(seg)
		expr := node.Value[loc[0]:loc[1]]
		sub := innerParamExprPattern.FindStringSubmatch(expr)
		if sub == nil {
			return nil, invalidInputf("template %q has malformed parameter expression %q", tpl.ref, expr)
		}
		paramName := sub[1]
		if _, declared := tpl.paramsByKey[paramName]; !declared {
			return nil, invalidInputf("template %q references undefined parameter %q", tpl.ref, paramName)
		}
		val := params[paramName].node
		if val == nil {
			return nil, invalidInputf("template %q cannot interpolate unset optional parameter %q into string", tpl.ref, paramName)
		}
		if val.Kind != yaml.ScalarNode {
			return nil, invalidInputf("template %q cannot interpolate non-scalar parameter %q into string", tpl.ref, paramName)
		}
		var interp string
		switch val.Tag {
		case "!!bool":
			var bv bool
			if err := val.Decode(&bv); err != nil {
				return nil, invalidInputWrap(fmt.Sprintf("template %q parameter %q is not a valid boolean", tpl.ref, paramName), err)
			}
			interp = strconv.FormatBool(bv)
		case "!!int":
			var iv int64
			if err := val.Decode(&iv); err != nil {
				return nil, invalidInputWrap(fmt.Sprintf("template %q parameter %q is not a valid integer", tpl.ref, paramName), err)
			}
			interp = strconv.FormatInt(iv, 10)
		default:
			interp = val.Value
		}
		if err := c.chargeBytes(len(interp)); err != nil {
			return nil, err
		}
		b.WriteString(interp)
		last = loc[1]
	}
	tail := node.Value[last:]
	if err := c.chargeBytes(len(tail)); err != nil {
		return nil, err
	}
	b.WriteString(tail)
	return &yaml.Node{
		Kind:  yaml.ScalarNode,
		Style: node.Style,
		Tag:   "!!str",
		Value: b.String(),
	}, nil
}

func (c *templateCompiler) applyMultiActionOverrides(actions []*yaml.Node, overrides actionOverrides, label string) error {
	if len(overrides.revisions) > 0 {
		return invalidInputf("%s cannot declare revisions on a multi-action template", label)
	}
	if overrides.outputs != nil {
		return invalidInputf("%s cannot override outputs on a multi-action template", label)
	}
	if overrides.subject != nil {
		return invalidInputf("%s cannot override subject on a multi-action template", label)
	}
	hasContainerOverride := overrides.env != nil || overrides.secrets != nil || overrides.caches != nil || overrides.scripts != nil || overrides.resources != nil || overrides.budget != nil
	containerCount := 0
	for _, act := range actions {
		isReq, err := isRequestActionNode(act)
		if err != nil {
			return err
		}
		if !isReq {
			containerCount++
		}
	}
	if hasContainerOverride && containerCount == 0 {
		return invalidInputf("%s declares container overrides on a request-only template", label)
	}
	for _, act := range actions {
		isReq, err := isRequestActionNode(act)
		if err != nil {
			return err
		}
		if isReq {
			if overrides.timeout != nil {
				clonedTimeout, err := c.cloneNode(overrides.timeout)
				if err != nil {
					return err
				}
				setMappingNode(act, "timeout", clonedTimeout)
			}
			continue
		}
		if err := c.applyActionOverrides(act, overrides, true, label); err != nil {
			return err
		}
	}
	return nil
}

func (c *templateCompiler) applyActionOverrides(actionNode *yaml.Node, overrides actionOverrides, skipRequestOnly bool, label string) error {
	isReq, err := isRequestActionNode(actionNode)
	if err != nil {
		return err
	}
	deferredUses, err := isDeferredUsesAction(actionNode)
	if err != nil {
		return err
	}
	for _, entry := range overrides.revisions {
		if findMappingValue(actionNode, entry.key) != nil {
			return invalidInputf("%s cannot replace the template's %s declaration", label, entry.key)
		}
		value, err := c.cloneNode(entry.value)
		if err != nil {
			return err
		}
		setMappingNode(actionNode, entry.key, value)
	}
	if overrides.timeout != nil {
		clonedTimeout, err := c.cloneNode(overrides.timeout)
		if err != nil {
			return err
		}
		setMappingNode(actionNode, "timeout", clonedTimeout)
	}
	if deferredUses {
		if overrides.env != nil {
			if err := c.mergeMappingField(actionNode, "env", overrides.env, label+" env"); err != nil {
				return err
			}
		}
		if overrides.secrets != nil {
			if err := c.mergeUniqueStringSeqField(actionNode, "secrets", overrides.secrets, label+" secrets"); err != nil {
				return err
			}
		}
		if overrides.caches != nil {
			if err := c.mergeUniqueStringSeqField(actionNode, "caches", overrides.caches, label+" caches"); err != nil {
				return err
			}
		}
		if overrides.scripts != nil {
			if err := c.mergeActionScriptsOverride(actionNode, overrides.scripts, label); err != nil {
				return err
			}
		}
		if overrides.resources != nil {
			if err := c.mergeMappingField(actionNode, "resources", overrides.resources, label+" resources"); err != nil {
				return err
			}
		}
		if overrides.budget != nil {
			if err := c.mergeMappingField(actionNode, "budget", overrides.budget, label+" budget"); err != nil {
				return err
			}
		}
		if overrides.subject != nil && !skipRequestOnly {
			if err := c.mergeMappingField(actionNode, "subject", overrides.subject, label+" subject"); err != nil {
				return err
			}
		}
		if overrides.outputs != nil && !skipRequestOnly {
			if err := c.mergeUniqueStringSeqField(actionNode, "outputs", overrides.outputs, label+" outputs"); err != nil {
				return err
			}
		}
		return nil
	}
	if isReq {
		if overrides.env != nil || overrides.secrets != nil || overrides.caches != nil || overrides.scripts != nil || overrides.resources != nil || overrides.budget != nil {
			return invalidInputf("%s cannot apply container overrides to a request template", label)
		}
		if overrides.subject != nil && !skipRequestOnly {
			if err := c.mergeMappingField(actionNode, "subject", overrides.subject, label+" subject"); err != nil {
				return err
			}
		}
		if overrides.outputs != nil && !skipRequestOnly {
			if err := c.mergeUniqueStringSeqField(actionNode, "outputs", overrides.outputs, label+" outputs"); err != nil {
				return err
			}
		}
		return nil
	}

	if overrides.subject != nil && !skipRequestOnly {
		return invalidInputf("%s cannot apply subject override to a container template", label)
	}
	if overrides.env != nil {
		if err := c.mergeMappingField(actionNode, "env", overrides.env, label+" env"); err != nil {
			return err
		}
	}
	if overrides.secrets != nil {
		if err := c.mergeUniqueStringSeqField(actionNode, "secrets", overrides.secrets, label+" secrets"); err != nil {
			return err
		}
	}
	if overrides.caches != nil {
		if err := c.mergeUniqueStringSeqField(actionNode, "caches", overrides.caches, label+" caches"); err != nil {
			return err
		}
	}
	if overrides.scripts != nil {
		if err := c.mergeActionScriptsOverride(actionNode, overrides.scripts, label); err != nil {
			return err
		}
	}
	if overrides.resources != nil {
		if err := c.mergeMappingField(actionNode, "resources", overrides.resources, label+" resources"); err != nil {
			return err
		}
	}
	if overrides.budget != nil {
		if err := c.mergeMappingField(actionNode, "budget", overrides.budget, label+" budget"); err != nil {
			return err
		}
	}
	if overrides.outputs != nil && !skipRequestOnly {
		if err := c.mergeUniqueStringSeqField(actionNode, "outputs", overrides.outputs, label+" outputs"); err != nil {
			return err
		}
	}
	return nil
}

func isRequestActionNode(node *yaml.Node) (bool, error) {
	return mappingHasKey(node, "request")
}

func isDeferredUsesAction(node *yaml.Node) (bool, error) {
	return mappingHasKey(node, "uses")
}

// resolveTemplateScriptsNode parses and validates `scripts:` declared inside a
// template (either top-level `scripts:` on `kind: template` or per-step
// `scripts:` inside a template's `action:`/`actions:`).
//
// Inside a `git://` template loaded from `<repo>@<resolved-40-hex-sha>`:
//   - Omitting `repository` binds to `<repo>`.
//   - Omitting `ref` when binding to `<repo>` binds to `<resolved-40-hex-sha>`.
//   - Specifying a different `repository` requires an explicit `ref`.
//
// Inside non-`git://` templates (`kodema/*@v1` or `./`):
//   - Every entry must specify both an explicit `repository` and an explicit `ref`.
func resolveTemplateScriptsNode(node *yaml.Node, origin templateOrigin, label string) ([]definition.ScriptMount, error) {
	items, err := sequenceNodes(node, label+" scripts")
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}
	mounts := make([]definition.ScriptMount, 0, len(items))
	for index, item := range items {
		itemLabel := fmt.Sprintf("%s script %d", label, index)
		var mount definition.ScriptMount
		switch item.Kind {
		case yaml.ScalarNode:
			text, err := scalarValue(item, itemLabel)
			if err != nil {
				return nil, err
			}
			if text == "" {
				return nil, invalidInputf("%s is empty", itemLabel)
			}
			if strings.Count(text, "@") > 1 {
				return nil, invalidInputf("%s %q must contain at most one '@'", itemLabel, text)
			}
			if before, after, ok := strings.Cut(text, "@"); ok {
				if before == "" || after == "" {
					return nil, invalidInputf("%s %q must specify both repository and ref around '@'", itemLabel, text)
				}
				ref, err := normalizeScriptRef(after, itemLabel)
				if err != nil {
					return nil, err
				}
				mount = definition.ScriptMount{Repository: before, Ref: ref}
			} else {
				if origin.gitRepo != "" && text == origin.gitRepo {
					mount = definition.ScriptMount{Repository: origin.gitRepo, Ref: origin.gitSHA}
				} else {
					return nil, invalidInputf("%s for repository %q must specify an explicit ref", itemLabel, text)
				}
			}
		case yaml.MappingNode:
			entries, err := mappingEntries(item, itemLabel)
			if err != nil {
				return nil, err
			}
			var repoNode, refNode, pathNode *yaml.Node
			for _, entry := range entries {
				switch entry.key {
				case "repository":
					repoNode = entry.value
				case "ref":
					refNode = entry.value
				case "path":
					pathNode = entry.value
				default:
					return nil, invalidInputf("%s has unknown field %q", itemLabel, entry.key)
				}
			}
			var repo string
			if repoNode == nil {
				if origin.gitRepo == "" {
					return nil, invalidInputf("%s omits repository, which is only allowed inside git:// templates", itemLabel)
				}
				repo = origin.gitRepo
			} else {
				repo, err = scalarValue(repoNode, itemLabel+" repository")
				if err != nil {
					return nil, err
				}
				if repo == "" {
					return nil, invalidInputf("%s repository is empty", itemLabel)
				}
			}
			var ref string
			if refNode == nil {
				if origin.gitRepo != "" && repo == origin.gitRepo {
					ref = origin.gitSHA
				} else {
					return nil, invalidInputf("%s for repository %q requires an explicit ref", itemLabel, repo)
				}
			} else {
				rawRef, err := scalarValue(refNode, itemLabel+" ref")
				if err != nil {
					return nil, err
				}
				ref, err = normalizeScriptRef(rawRef, itemLabel)
				if err != nil {
					return nil, err
				}
			}
			var scriptPath string
			if pathNode != nil {
				scriptPath, err = scalarValue(pathNode, itemLabel+" path")
				if err != nil {
					return nil, err
				}
			}
			mount = definition.ScriptMount{
				Repository: repo,
				Ref:        ref,
				Path:       scriptPath,
			}
		default:
			return nil, invalidInputf("%s must be a string or a mapping", itemLabel)
		}
		if err := definition.ValidateScriptMount(mount); err != nil {
			return nil, err
		}
		mounts = append(mounts, mount)
	}
	deduped := definition.MergeScriptMounts(mounts, nil)
	if err := definition.ValidateScriptMounts(deduped); err != nil {
		return nil, err
	}
	return deduped, nil
}

func (c *templateCompiler) resolveInlineTemplateActionScripts(actionNode *yaml.Node, origin templateOrigin, label string) error {
	scriptsVal := findMappingValue(actionNode, "scripts")
	if scriptsVal == nil {
		return nil
	}
	isReq, err := isRequestActionNode(actionNode)
	if err != nil {
		return err
	}
	if isReq {
		return invalidInputf("%s request action cannot declare scripts", label)
	}
	mounts, err := resolveTemplateScriptsNode(scriptsVal, origin, label)
	if err != nil {
		return err
	}
	seqNode, err := c.scriptsToYAMLNode(mounts)
	if err != nil {
		return err
	}
	setMappingNode(actionNode, "scripts", seqNode)
	return nil
}

func (c *templateCompiler) applyTemplateScripts(actions []*yaml.Node, tplScripts []definition.ScriptMount, label string) error {
	if len(tplScripts) == 0 {
		return nil
	}
	containerCount := 0
	for _, act := range actions {
		isReq, err := isRequestActionNode(act)
		if err != nil {
			return err
		}
		if !isReq {
			containerCount++
		}
	}
	if containerCount == 0 {
		return invalidInputf("%s declares scripts on a request-only template", label)
	}
	for _, act := range actions {
		isReq, err := isRequestActionNode(act)
		if err != nil {
			return err
		}
		if isReq {
			continue
		}
		if err := c.mergeActionScripts(act, tplScripts, true, label); err != nil {
			return err
		}
	}
	return nil
}

func (c *templateCompiler) mergeActionScriptsOverride(actionNode, overrideNode *yaml.Node, label string) error {
	incoming, err := parseScripts(overrideNode, label)
	if err != nil {
		return err
	}
	if len(incoming) == 0 {
		return nil
	}
	return c.mergeActionScripts(actionNode, incoming, false, label)
}

func (c *templateCompiler) mergeActionScripts(actionNode *yaml.Node, incoming []definition.ScriptMount, prepend bool, label string) error {
	var existing []definition.ScriptMount
	if existingNode := findMappingValue(actionNode, "scripts"); existingNode != nil {
		parsed, err := parseScripts(existingNode, label)
		if err != nil {
			return err
		}
		existing = parsed
	}
	var merged []definition.ScriptMount
	if prepend {
		merged = definition.MergeScriptMounts(incoming, existing)
	} else {
		merged = definition.MergeScriptMounts(existing, incoming)
	}
	if err := definition.ValidateScriptMounts(merged); err != nil {
		return err
	}
	seqNode, err := c.scriptsToYAMLNode(merged)
	if err != nil {
		return err
	}
	setMappingNode(actionNode, "scripts", seqNode)
	return nil
}

func (c *templateCompiler) scriptsToYAMLNode(mounts []definition.ScriptMount) (*yaml.Node, error) {
	if err := c.chargeNodes(1); err != nil {
		return nil, err
	}
	seq := &yaml.Node{
		Kind:    yaml.SequenceNode,
		Tag:     "!!seq",
		Content: make([]*yaml.Node, 0, len(mounts)),
	}
	for _, mount := range mounts {
		if err := c.chargeNodes(1); err != nil {
			return nil, err
		}
		item := &yaml.Node{
			Kind: yaml.MappingNode,
			Tag:  "!!map",
		}
		addField := func(key, val string) error {
			if err := c.chargeNodes(2); err != nil {
				return err
			}
			if err := c.chargeBytes(len(key) + len(val)); err != nil {
				return err
			}
			item.Content = append(item.Content,
				&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
				&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: val},
			)
			return nil
		}
		if err := addField("repository", mount.Repository); err != nil {
			return nil, err
		}
		if ref := mount.EffectiveRef(); ref != "" {
			if err := addField("ref", ref); err != nil {
				return nil, err
			}
		}
		if mount.Path != "" {
			if err := addField("path", mount.Path); err != nil {
				return nil, err
			}
		}
		seq.Content = append(seq.Content, item)
	}
	return seq, nil
}

func (c *templateCompiler) mergeMappingField(target *yaml.Node, field string, override *yaml.Node, label string) error {
	overrideEntries, err := mappingEntries(override, label)
	if err != nil {
		return err
	}
	existing := findMappingValue(target, field)
	if existing == nil {
		clonedOverride, err := c.cloneNode(override)
		if err != nil {
			return err
		}
		setMappingNode(target, field, clonedOverride)
		return nil
	}
	if existing.Kind != yaml.MappingNode {
		return invalidInputf("%s must be a mapping", label)
	}
	delete(c.nodeOriginDepth, existing)
	for _, entry := range overrideEntries {
		clonedVal, err := c.cloneNode(entry.value)
		if err != nil {
			return err
		}
		setMappingNode(existing, entry.key, clonedVal)
	}
	return nil
}

func (c *templateCompiler) mergeUniqueStringSeqField(target *yaml.Node, field string, override *yaml.Node, label string) error {
	overrideItems, err := scalarStrings(override, label)
	if err != nil {
		return err
	}
	existing := findMappingValue(target, field)
	if existing == nil {
		clonedOverride, err := c.cloneNode(override)
		if err != nil {
			return err
		}
		setMappingNode(target, field, clonedOverride)
		return nil
	}
	existingItems, err := scalarStrings(existing, label)
	if err != nil {
		return err
	}
	seen := make(map[string]bool, len(existingItems))
	for _, item := range existingItems {
		seen[item] = true
	}
	for _, item := range overrideItems {
		if seen[item] {
			continue
		}
		seen[item] = true
		if err := c.chargeNodes(1); err != nil {
			return err
		}
		if err := c.chargeBytes(len(item)); err != nil {
			return err
		}
		existing.Content = append(existing.Content, &yaml.Node{
			Kind:  yaml.ScalarNode,
			Tag:   "!!str",
			Value: item,
		})
	}
	return nil
}

func mappingHasKey(node *yaml.Node, key string) (bool, error) {
	if node == nil || node.Kind != yaml.MappingNode {
		return false, invalidInputf("expected a yaml mapping")
	}
	for i := 0; i < len(node.Content); i += 2 {
		k := node.Content[i]
		if k.Kind == yaml.ScalarNode && k.Tag == "!!str" && k.Value == key {
			return true, nil
		}
	}
	return false, nil
}

func mappingStringValue(node *yaml.Node, key string) (string, bool, error) {
	val := findMappingValue(node, key)
	if val == nil {
		return "", false, nil
	}
	s, err := scalarValue(val, key)
	if err != nil {
		return "", false, err
	}
	return s, true, nil
}

func findMappingValue(node *yaml.Node, key string) *yaml.Node {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i < len(node.Content); i += 2 {
		k := node.Content[i]
		if k.Kind == yaml.ScalarNode && k.Tag == "!!str" && k.Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

func setMappingScalar(node *yaml.Node, key, value string) {
	valNode := &yaml.Node{
		Kind:  yaml.ScalarNode,
		Tag:   "!!str",
		Value: value,
	}
	if key == "name" {
		for i := 0; i < len(node.Content); i += 2 {
			k := node.Content[i]
			if k.Kind == yaml.ScalarNode && k.Tag == "!!str" && k.Value == key {
				node.Content[i+1] = valNode
				return
			}
		}
		node.Content = append([]*yaml.Node{
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
			valNode,
		}, node.Content...)
		return
	}
	setMappingNode(node, key, valNode)
}

func setMappingNode(node *yaml.Node, key string, value *yaml.Node) {
	for i := 0; i < len(node.Content); i += 2 {
		k := node.Content[i]
		if k.Kind == yaml.ScalarNode && k.Tag == "!!str" && k.Value == key {
			node.Content[i+1] = value
			return
		}
	}
	node.Content = append(node.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
		value,
	)
}

func cloneYAMLNode(node *yaml.Node) *yaml.Node {
	if node == nil {
		return nil
	}
	cp := &yaml.Node{
		Kind:  node.Kind,
		Style: node.Style,
		Tag:   node.Tag,
		Value: node.Value,
	}
	if len(node.Content) > 0 {
		cp.Content = make([]*yaml.Node, len(node.Content))
		for i, child := range node.Content {
			cp.Content[i] = cloneYAMLNode(child)
		}
	}
	return cp
}

func yamlNodeToValue(node *yaml.Node) any {
	if node == nil {
		return nil
	}
	switch node.Kind {
	case yaml.ScalarNode:
		switch node.Tag {
		case "!!null":
			return nil
		case "!!bool":
			var b bool
			if err := node.Decode(&b); err == nil {
				return b
			}
		case "!!int":
			if v, err := strconv.ParseInt(node.Value, 10, 64); err == nil {
				return v
			}
		case "!!float":
			if v, err := strconv.ParseFloat(node.Value, 64); err == nil {
				return v
			}
		}
		return node.Value
	case yaml.SequenceNode:
		out := make([]any, len(node.Content))
		for i, child := range node.Content {
			out[i] = yamlNodeToValue(child)
		}
		return out
	case yaml.MappingNode:
		out := make(map[string]any, len(node.Content)/2)
		for i := 0; i < len(node.Content); i += 2 {
			out[node.Content[i].Value] = yamlNodeToValue(node.Content[i+1])
		}
		return out
	default:
		return nil
	}
}

func cloneJSONValue(v any) any {
	switch typed := v.(type) {
	case []any:
		out := make([]any, len(typed))
		for i, elem := range typed {
			out[i] = cloneJSONValue(elem)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(typed))
		for k, val := range typed {
			out[k] = cloneJSONValue(val)
		}
		return out
	default:
		return v
	}
}
