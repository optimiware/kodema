# Compile-Time Pipeline Templates

Kodema supports compile-time reusable `uses:` pipeline templates that expand into
canonical flat Kodema YAML before storage or admission. The execution engine
remains strictly flat (`container` and `request` actions only); there is no
runtime template evaluation and no external network fetching.

## Built-in templates (`kodema/*@v1`)

Inspect the embedded catalog offline:

```sh
kodema pipeline templates
kodema pipeline templates show kodema/verify-go@v1
```

Available v1 templates:

- `kodema/verify-go@v1` — check out repo and run Go tests via `kodema step capture`
- `kodema/verify-node@v1` — check out repo and run Node install/tests via `kodema step capture`
- `kodema/opencode@v1` — check out repo, run OpenCode behind `kodema harness exec`, and push work via `kodema step push-work`
- `kodema/review-gate@v1` — planned `request` approval gate with an immutable subject
- `kodema/merge-main@v1` — check out and merge candidate into target ref via `kodema step merge`

## Local templates (`./...`)

[`ci-templated.yaml`](ci-templated.yaml) combines built-in `kodema/*@v1`
templates with the local template [`templates/local-lint.yaml`](templates/local-lint.yaml).
Keeping local templates inside a `templates/` subdirectory lets
`kodema pipeline apply examples/templates/` apply every top-level pipeline file
cleanly without picking up template files.

Preview the canonical expanded flat YAML offline:

```sh
kodema pipeline render examples/templates/ci-templated.yaml
```

Apply directly (the CLI pre-renders local `./` and built-in templates before
calling `pipeline.apply`):

```sh
kodema pipeline apply examples/templates/
```
