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

## Tenant Git plugin templates (`git://...`) & template-declared `scripts:`

Share reusable templates and companion helper scripts across projects by storing
them in a tenant Git repository (for example `platform-templates`, or a
multi-segment repository path like `platform/templates`):

```text
platform/templates/
  bin/
    policy-check          # executable script mounted at /kodema/scripts/policy-check
  templates/
    policy-check.yaml     # compile-time template declaring scripts: [{path: bin}]
```

Inside a `git://` template, a relative `scripts:` entry that omits `repository`
and `ref` (such as `{path: bin}` or `{}`) automatically binds to that template's
repository and exact resolved 40-hex commit SHA:

```yaml
# platform/templates -> templates/policy-check.yaml
kind: template
description: Check out candidate commit and run policy-check from mounted scripts.
params:
  - name: image
    type: string
    required: true
  - name: from
    type: string
    default: ""
scripts:
  - path: bin
action:
  image: "{{ params.image }}"
  timeout: 10m
  outputs:
    - policy_log
  env:
    STEP_FROM: "{{ params.from }}"
  commands:
    - |
      set -- kodema step checkout /workspace/repo
      if [ -n "$STEP_FROM" ]; then set -- "$@" --from "$STEP_FROM"; fi
      "$@"
    - kodema step capture policy_log --workdir /workspace/repo -- policy-check
```

Reference single-segment repos as `git://<repo>/<path>@<ref>` and multi-segment
repos with a `//` separator as `git://<repo>//<path>@<ref>` (explicit `@<ref>`
is always required: branch, tag, `refs/heads/...`, `refs/tags/...`, or 40-hex
SHA):

```yaml
inputs:
  - repository
  - resource_id
  - {key: target_ref, default: refs/heads/main}
  - {key: expected_base, default: auto}
actions:
  - name: implement
    uses: kodema/opencode@v1
    with:
      image: registry.example.com/kodema/opencode@sha256:49f756463ad9dcfb9b6ade54d7d6f15476e7214f46a65b4b0c55d46845b12f70
  - name: policy
    uses: git://platform/templates//templates/policy-check.yaml@v1
    with:
      image: registry.example.com/kodema/golang@sha256:6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b
      from: implement
```

Preview the server-expanded canonical flat YAML (authorizing read `R` access
against committed `admin/conf/git.conf` rules via
`POST /api/v1/projects/{project}/pipelines/render`) or apply directly:

```sh
kodema pipeline render ./my-pipeline.yaml
kodema pipeline apply ./my-pipeline.yaml
```
