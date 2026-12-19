// Package scaffold embeds and renders coding and generic Reference SDLC recipes.
//
// This package is neutral and standard-library only so the Userland CLI
// (`kodema pipeline init`) and example contract tests share the exact same
// templates without crossing layer boundaries.
package scaffold

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"strings"
	"text/template"
)

// DefaultImage is a real, lightweight, digest-pinned Alpine + git image that
// lets the generic SDLC pipelines run as an executable dry run out of the
// box once pulled.
const DefaultImage = "docker.io/alpine/git:2.49.1@sha256:c0280cf9572316299b08544065d3bf35db65043d5e3963982ec50647d2746e26"

// DefaultTargetRef is the default protected target Git ref.
const DefaultTargetRef = "refs/heads/main"

// DefaultDir is the default destination directory used by `kodema pipeline init`.
const DefaultDir = ".kodema/pipelines"

//go:embed templates/*.tmpl
var templateFS embed.FS

// Options parameterizes the rendered SDLC starter bundle.
// Zero values fall back to generic defaults suitable for examples/sdlc/ and
// offline scaffolding.
type Options struct {
	// Project is the optional Kodema project ID (e.g. "shop"). Used for
	// comments, README examples, and deriving Repository when omitted.
	Project string
	// Repository is the optional Git repository name/path (e.g. "shop" or
	// "shop/web"). When non-empty, rendered as the default for the `repository`
	// pipeline input; when empty, `repository` stays a required input.
	Repository string
	// ResourceID is the optional registered Git resource ID (e.g. "git-shop").
	// When omitted and Repository is non-empty, derived deterministically as
	// "git-<normalized-repo>". When empty, `resource_id` stays a required input.
	ResourceID string
	// TargetRef is the protected target Git ref (default "refs/heads/main").
	// Bare branch names like "main" or "trunk" normalize to "refs/heads/<name>".
	TargetRef string
	// Image is the container image reference used in container actions
	// (default DefaultImage).
	Image string
}

// File is one rendered file from the SDLC starter bundle.
type File struct {
	Name    string
	Content []byte
}

type templateSpec struct {
	outName  string
	tmplPath string
}

var bundleSpecs = []templateSpec{
	{outName: "coding-build.yaml", tmplPath: "templates/coding-build.yaml.tmpl"},
	{outName: "coding-verify.yaml", tmplPath: "templates/coding-verify.yaml.tmpl"},
	{outName: "coding-delivery.yaml", tmplPath: "templates/coding-delivery.yaml.tmpl"},

	{outName: "implement.yaml", tmplPath: "templates/implement.yaml.tmpl"},
	{outName: "verify-and-merge.yaml", tmplPath: "templates/verify-and-merge.yaml.tmpl"},
	{outName: "build-and-publish.yaml", tmplPath: "templates/build-and-publish.yaml.tmpl"},
	{outName: "README.md", tmplPath: "templates/README.md.tmpl"},
}

// DefaultOptions returns the canonical generic options used to materialize
// `examples/sdlc/` and when `kodema pipeline init` is run without project or
// repository overrides.
func DefaultOptions() Options {
	return Options{
		TargetRef: DefaultTargetRef,
		Image:     DefaultImage,
	}
}

// FileNames returns the ordered filenames produced by Render.
func FileNames() []string {
	names := make([]string, len(bundleSpecs))
	for i, spec := range bundleSpecs {
		names[i] = spec.outName
	}
	return names
}

type templateData struct {
	Project           string
	Repository        string
	ResourceID        string
	TargetRef         string
	ShortBranch       string
	Image             string
	HasProject        bool
	HasRepository     bool
	HasResourceID     bool
	ProjectExample    string
	RepoExample       string
	ResourceIDExample string
}

// Normalize validates and fills defaults on opts, returning the resolved
// Options ready for rendering.
func Normalize(opts Options) (Options, error) {
	resolved := Options{
		Project:    strings.TrimSpace(opts.Project),
		Repository: strings.TrimSpace(opts.Repository),
		ResourceID: strings.TrimSpace(opts.ResourceID),
		TargetRef:  strings.TrimSpace(opts.TargetRef),
		Image:      strings.TrimSpace(opts.Image),
	}

	if resolved.Project != "" {
		if err := validatePlainToken(resolved.Project, "project"); err != nil {
			return Options{}, err
		}
	}
	if resolved.Repository == "" && resolved.Project != "" {
		resolved.Repository = resolved.Project
	}
	if resolved.Repository != "" {
		if err := validateRepoPath(resolved.Repository); err != nil {
			return Options{}, err
		}
	}
	if resolved.ResourceID == "" && resolved.Repository != "" {
		resolved.ResourceID = deriveResourceID(resolved.Repository)
	}
	if resolved.ResourceID != "" {
		if err := validatePlainToken(resolved.ResourceID, "resource_id"); err != nil {
			return Options{}, err
		}
	}

	if resolved.TargetRef == "" {
		resolved.TargetRef = DefaultTargetRef
	} else {
		normRef, err := normalizeBranchRef(resolved.TargetRef)
		if err != nil {
			return Options{}, err
		}
		resolved.TargetRef = normRef
	}

	if resolved.Image == "" {
		resolved.Image = DefaultImage
	} else if err := validateImageRef(resolved.Image); err != nil {
		return Options{}, err
	}

	return resolved, nil
}

// Render renders all four files of the Reference SDLC bundle in deterministic
// order using opts (with zero fields filled by Normalize).
func Render(opts Options) ([]File, error) {
	resolved, err := Normalize(opts)
	if err != nil {
		return nil, err
	}

	projectExample := resolved.Project
	if projectExample == "" {
		projectExample = "myapp"
	}
	repoExample := resolved.Repository
	if repoExample == "" {
		repoExample = projectExample
	}
	resourceIDExample := resolved.ResourceID
	if resourceIDExample == "" {
		resourceIDExample = deriveResourceID(repoExample)
	}

	data := templateData{
		Project:           resolved.Project,
		Repository:        resolved.Repository,
		ResourceID:        resolved.ResourceID,
		TargetRef:         resolved.TargetRef,
		ShortBranch:       strings.TrimPrefix(resolved.TargetRef, "refs/heads/"),
		Image:             resolved.Image,
		HasProject:        resolved.Project != "",
		HasRepository:     resolved.Repository != "",
		HasResourceID:     resolved.ResourceID != "",
		ProjectExample:    projectExample,
		RepoExample:       repoExample,
		ResourceIDExample: resourceIDExample,
	}

	files := make([]File, 0, len(bundleSpecs))
	for _, spec := range bundleSpecs {
		raw, err := templateFS.ReadFile(spec.tmplPath)
		if err != nil {
			return nil, fmt.Errorf("read scaffold template %s: %w", spec.tmplPath, err)
		}
		tmpl, err := template.New(spec.outName).Option("missingkey=error").Parse(string(raw))
		if err != nil {
			return nil, fmt.Errorf("parse scaffold template %s: %w", spec.tmplPath, err)
		}
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, data); err != nil {
			return nil, fmt.Errorf("render scaffold template %s: %w", spec.tmplPath, err)
		}
		files = append(files, File{
			Name:    spec.outName,
			Content: buf.Bytes(),
		})
	}
	return files, nil
}

func validatePlainToken(value, label string) error {
	if hasUnsafeScalarChar(value) || strings.ContainsAny(value, " \t\r\n/\\:'\"{}[]#&*!|>%@`") {
		return fmt.Errorf("invalid %s %q", label, value)
	}
	if strings.HasPrefix(value, "-") || strings.HasPrefix(value, ".") {
		return fmt.Errorf("invalid %s %q", label, value)
	}
	return nil
}

func validateRepoPath(repo string) error {
	if hasUnsafeScalarChar(repo) || strings.HasPrefix(repo, "-") || strings.HasPrefix(repo, "/") ||
		strings.ContainsAny(repo, " \t\r\n\\?#'\"{}[]&*!|>%@`") {
		return fmt.Errorf("invalid repository %q", repo)
	}
	for _, seg := range strings.Split(repo, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.HasPrefix(seg, "-") || strings.HasPrefix(seg, ".") {
			return fmt.Errorf("invalid repository %q", repo)
		}
	}
	return nil
}

func normalizeBranchRef(branch string) (string, error) {
	if hasUnsafeScalarChar(branch) || strings.HasPrefix(branch, "-") || strings.HasPrefix(branch, "/") ||
		strings.HasSuffix(branch, "/") || strings.HasSuffix(branch, ".") ||
		strings.Contains(branch, "..") || strings.Contains(branch, "@{") || strings.Contains(branch, "//") ||
		strings.ContainsAny(branch, " \t\r\n\\~^:?*[+@'\"{}#&!|>%`") {
		return "", fmt.Errorf("invalid branch ref %q", branch)
	}
	for _, seg := range strings.Split(branch, "/") {
		if seg == "" || seg == "." || seg == ".." ||
			strings.HasPrefix(seg, "-") || strings.HasPrefix(seg, ".") ||
			strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, ".lock") {
			return "", fmt.Errorf("invalid branch ref %q", branch)
		}
	}
	if strings.HasPrefix(branch, "refs/") {
		short := strings.TrimPrefix(branch, "refs/heads/")
		if !strings.HasPrefix(branch, "refs/heads/") || short == "" || strings.HasPrefix(short, "-") {
			return "", fmt.Errorf("branch ref %q must be a branch name or under refs/heads/", branch)
		}
		return branch, nil
	}
	return "refs/heads/" + branch, nil
}

func validateImageRef(image string) error {
	if hasUnsafeScalarChar(image) || strings.HasPrefix(image, "-") ||
		strings.ContainsAny(image, " \t\r\n'\"{}[]#&*!|>%`") {
		return fmt.Errorf("invalid image reference %q", image)
	}
	return nil
}

func hasUnsafeScalarChar(value string) bool {
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

// deriveResourceID mirrors api.DeriveRepositoryResourceID using stdlib only so
// this neutral package remains free of product imports.
func deriveResourceID(repository string) string {
	const maxIDLen = 128
	var builder strings.Builder
	builder.WriteString("git-")
	for i := 0; i < len(repository); i++ {
		c := repository[i]
		switch {
		case c >= 'a' && c <= 'z':
			builder.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			builder.WriteByte(c + ('a' - 'A'))
		case c >= '0' && c <= '9':
			builder.WriteByte(c)
		case c == '-', c == '_':
			builder.WriteByte(c)
		default:
			builder.WriteByte('-')
		}
	}
	candidate := builder.String()
	if len(candidate) <= maxIDLen {
		return candidate
	}
	sum := sha256.Sum256([]byte(repository))
	suffix := "-" + hex.EncodeToString(sum[:8])
	prefix := candidate[:maxIDLen-len(suffix)]
	return prefix + suffix
}
