# Releasing Kodema

This runbook describes how a Kodema version is built, versioned and published.

- Workflows: [`release.yml`](../../.github/workflows/release.yml) and
  [`ci.yml`](../../.github/workflows/ci.yml)
- Build and version scripts: [`scripts/dist`](../../scripts/dist),
  [`scripts/image`](../../scripts/image),
  [`scripts/release-version`](../../scripts/release-version) and
  [`app/scripts/package.mjs`](../../app/scripts/package.mjs)
- Desktop packaging config: [`app/electron-builder.yml`](../../app/electron-builder.yml)
- Changes and known limitations per version: [CHANGELOG.md](../../CHANGELOG.md)

## Versions

The [`VERSION`](../../VERSION) file holds the base release version of the tree.
`TestReleaseVersionIsConsistent` (`internal/installation`) fails `make check`
unless both charts, the stack chart's dependency, the default image tags,
the default tag of `scripts/lib/deploy.sh`, and the Electron desktop app
manifests (`app/package.json`, `app/package-lock.json`) carry the same value.
Change `VERSION` with `make release-prepare VERSION=<version>`, never by hand.

A version has one of three forms:

| Form | Example | Meaning |
|---|---|---|
| Release | `0.8.0` | Published. The README and the Podman quickstart install it, and the changelog has its section. Subsequent merges to `master` that leave `VERSION` untouched automatically publish patch releases (`0.8.1`, `0.8.2`, ...) directly on the merged commit. |
| Release candidate | `0.9.0-rc.1` | Published as a pre-release; `latest` does not move. The documents keep naming the last release. Subsequent merges do not auto-patch a pre-release. |
| Development | `0.9.0-dev` | Optional state of `master` when you want to pause automatic patch releases between minor or major releases. It is never published. |

`0.1.0` is the first public release.

`kodema version` prints the version and the source revision of the binary:

```text
kodema 0.1.0 (revision <40 hex>, go1.27.3, linux/amd64)
```

`make build`, `make dist` and `scripts/image` stamp both values. A plain
`go build` reports version `dev`.

## What a release publishes

| Artifact | Where |
|---|---|
| `kodema` image (`linux/amd64`, `linux/arm64`) | `ghcr.io/optimiware/kodema/kodema:<version>` (and `:latest` for non-prerelease versions); the release notes give the manifest index digest |
| Charts `kodema` and `kodema-stack` | `oci://ghcr.io/optimiware/kodema/charts`, and attached to the GitHub release |
| `kodema` CLI (`linux`/`darwin`, `amd64`/`arm64`) | `kodema_<version>_<os>_<arch>.tar.gz` attached to the GitHub release |
| Kodema Desktop for macOS (`arm64`, `x64`) | `kodema-desktop_<version>_darwin_<arch>.dmg` and `kodema-desktop_<version>_darwin_<arch>.zip` attached to the GitHub release |
| Kodema Desktop for Linux (`x64`, `arm64`) | `kodema-desktop_<version>_linux_<arch>.AppImage` and `kodema-desktop_<version>_linux_<arch>.deb` attached to the GitHub release |
| Kodema Desktop for Windows (`x64`) | `kodema-desktop_<version>_windows_x64.exe` (NSIS installer) attached to the GitHub release |
| `SHA256SUMS` | attached to the GitHub release; covers all CLI archives, chart packages, and desktop installers |

[`install.sh`](../../install.sh) installs the archive of the latest release
from those attachments. It is read from `master`, not from a release, so a
change to it reaches users when it is merged, and it must keep installing the
releases that exist: releases up to 0.2.3 ship the client as a second archive,
`kodactl_<version>_<os>_<arch>.tar.gz`, which the script installs when the
release's `SHA256SUMS` lists it. Releases before 0.2.1 have no `kodema`
archive.

The packages are named after this repository because
`ghcr.io/optimiware/kodema` holds the images of the archived v1 repository.
The image is published as a multi-architecture OCI manifest index covering
`linux/amd64` and `linux/arm64`; non-prerelease versions (`PRERELEASE=false`)
also push the `:latest` tag pointing to the same manifest digest. No SBOM is
produced. The GHCR packages are public, like the repository.

### Desktop code signing & notarization (optional)

By default, desktop installers build cleanly **unsigned** when signing secrets
are unset (`CSC_IDENTITY_AUTO_DISCOVERY=false`). To enable signed (and
notarized on macOS) desktop installers in `release.yml`, configure the standard
`electron-builder` GitHub Actions repository secrets:

| Secret | Purpose |
|---|---|
| `CSC_LINK` | Base64-encoded `.p12`/`.pfx` code-signing certificate (macOS Developer ID; also used on Windows if `WIN_CSC_LINK` is unset) |
| `CSC_KEY_PASSWORD` | Password for `CSC_LINK` |
| `WIN_CSC_LINK` | Optional Windows-specific base64-encoded Authenticode `.pfx` certificate |
| `WIN_CSC_KEY_PASSWORD` | Password for `WIN_CSC_LINK` |
| `APPLE_ID` | Apple ID email for macOS notarization (requires `CSC_LINK`) |
| `APPLE_APP_SPECIFIC_PASSWORD` | App-specific password for macOS notarization |
| `APPLE_TEAM_ID` | 10-character Apple Developer Team ID |

When `CSC_LINK` is set on macOS along with `APPLE_ID`,
`APPLE_APP_SPECIFIC_PASSWORD`, and `APPLE_TEAM_ID`, [`app/scripts/package.mjs`](../../app/scripts/package.mjs)
automatically enables notarization with hardened runtime entitlements
([`app/build/entitlements.mac.plist`](../../app/build/entitlements.mac.plist)).

## Cut a release

### Automatic patch releases

Every merge to `master` that leaves an already-released `MAJOR.MINOR.PATCH`
`VERSION` unchanged automatically publishes the next patch version
(`MAJOR.MINOR.(max_patch + 1)`):

- No release commit is created and `VERSION`, the charts, the README and
  `CHANGELOG.md` in git stay untouched; the merged commit itself is tagged
  `v<version>` and becomes the release.
- [`scripts/release-version`](../../scripts/release-version) finds the highest
  existing `vMAJOR.MINOR.*` tag on `origin` and increments its patch number.
- `scripts/dist --version <version>`, `scripts/image --version <version>`,
  and `node app/scripts/package.mjs --version <version>` stamp the CLI
  binaries, container image, packaged Helm charts, and native Electron desktop
  installers with the resolved patch version without modifying the checkout.
- The workflow runs the CI jobs, the multi-OS desktop build matrix
  (`macos-latest`, `ubuntu-latest`, `windows-latest`), and
  [`scripts/release-smoke`](../../scripts/release-smoke) before pushing the
  image (including `:latest`), charts and GitHub release (with commit summary
  notes).

### Manual minor, major, and pre-release releases

Minor, major and release-candidate releases keep the explicit release commit
and curated changelog:

1. Add an `## Unreleased` section to `CHANGELOG.md` (if not already present),
   then prepare the version on a branch and open a pull request:

   ```sh
   make release-prepare VERSION=0.9.0
   ```

   It rewrites every file that carries the version. For a release it also
   updates the version the README and the Podman quickstart install, and
   renames the changelog's `Unreleased` section to the version. Review that
   section before you commit.
2. Merge the pull request. Because `VERSION` holds an unreleased version, the
   release workflow publishes that exact version after running CI and
   [`scripts/release-smoke`](../../scripts/release-smoke), and creates the tag
   `v<version>` on that commit.
3. Leave `VERSION` at the released version on `master` so subsequent merges
   publish automatic patch releases (`0.9.1`, `0.9.2`, ...). If you instead
   want to accumulate work on `master` without publishing patch releases in
   between, set a development version such as
   `make release-prepare VERSION=0.10.0-dev` and merge it.

For a large change, publish a release candidate first (`0.9.0-rc.1`), try it,
then prepare the release.

A released version or commit is never replaced. The workflow refuses a commit
that already carries a released `v*` tag and refuses an explicit `VERSION`
change whose target version already exists; the repository rules in
[`.github/rulesets`](../../.github/rulesets) refuse deleting or moving a `v*`
tag and rewriting `master`. They are applied once per repository:

```sh
gh api repos/optimiware/kodema/rulesets --method POST --input .github/rulesets/release-tags.json
gh api repos/optimiware/kodema/rulesets --method POST --input .github/rulesets/master.json
```

To rehearse without publishing, start the workflow by hand on any branch. It
builds everything, runs the installation check and publishes nothing:

```sh
gh workflow run release.yml --ref <branch>
```

## Use a release

```sh
# kodema, into ~/.local/bin
curl -fsSL https://raw.githubusercontent.com/optimiware/kodema/master/install.sh | KODEMA_VERSION=<version> sh

# or by hand (CLI archive or desktop installer)
gh release download v<version> --pattern '*_linux_amd64.tar.gz' --pattern SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS

# desktop installer (e.g. macOS arm64 .dmg, Linux x64 .AppImage/.deb, Windows x64 .exe)
gh release download v<version> --pattern 'kodema-desktop_<version>_darwin_arm64.dmg' --pattern SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS

# image, pinned by the digest from the release notes
export KODEMA_IMAGE_REPOSITORY=ghcr.io/optimiware/kodema/kodema
export KODEMA_IMAGE_DIGEST=sha256:<64 hex>

# chart
helm pull oci://ghcr.io/optimiware/kodema/charts/kodema-stack --version <version>
```

`scripts/deploy` deploys the chart of the checkout, not a published one; see
[production-deployment.md](production-deployment.md) §7. The package is public,
so no image pull secret is needed.

## If the release workflow fails

The GitHub release is created last, so it marks a complete publication.

- Before the "Push the image" step nothing is published. Fix `master`, then
  publish the same version by hand:

  ```sh
  gh workflow run release.yml --ref master -f publish=true
  ```

- After it, when the failure was transient, re-run the failed job. While the
  GitHub release does not exist, the image and chart pushes replace the
  incomplete publication of the same version.
- Once the GitHub release exists the version is final. Publish a fix as the
  next patch version.
