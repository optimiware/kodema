import assert from "node:assert/strict";
import test from "node:test";
import {
  formatAuthorDisplay,
  formatGovernanceDecisionBody,
  initialsForAuthor,
  isOpaqueOidcPrincipal,
} from "../src/lib/authorDisplay.js";

test("formatAuthorDisplay matches self via raw principal_id or human/ prefix", () => {
  const selfRaw = formatAuthorDisplay(
    "oidc-aff8ee509f51141aeaba2f12433f7740",
    "oidc-aff8ee509f51141aeaba2f12433f7740",
  );
  assert.equal(selfRaw.label, "You");
  assert.equal(selfRaw.title, "oidc-aff8ee509f51141aeaba2f12433f7740");
  assert.equal(selfRaw.isOpaqueId, true);
  assert.equal(selfRaw.initials, "U");

  const selfHuman = formatAuthorDisplay(
    "human/oidc-aff8ee509f51141aeaba2f12433f7740",
    "oidc-aff8ee509f51141aeaba2f12433f7740",
  );
  assert.equal(selfHuman.label, "You");
  assert.equal(selfHuman.title, "human/oidc-aff8ee509f51141aeaba2f12433f7740");
  assert.equal(selfHuman.isOpaqueId, true);
  assert.equal(selfHuman.initials, "U");
});

test("formatAuthorDisplay strips human/service/execution prefixes and marks opaque OIDC hashes", () => {
  const oidcOther = formatAuthorDisplay(
    "human/oidc-60cd8ddf646b08bfc68d73f76cbc3ce1",
    "oidc-other",
  );
  assert.equal(oidcOther.label, "oidc-60cd8ddf");
  assert.equal(oidcOther.isOpaqueId, true);
  assert.equal(oidcOther.initials, "U");
  assert.notEqual(oidcOther.initials, "60");
  assert.equal(oidcOther.title, "human/oidc-60cd8ddf646b08bfc68d73f76cbc3ce1");

  assert.equal(isOpaqueOidcPrincipal("oidc-60cd8ddf646b08bfc68d73f76cbc3ce1"), true);
  assert.equal(isOpaqueOidcPrincipal("human/alice"), false);

  const svc = formatAuthorDisplay("service/opencode-pomodoro", "oidc-other");
  assert.equal(svc.label, "opencode-pomodoro");
  assert.equal(svc.initials, "OP");
  assert.equal(svc.isOpaqueId, undefined);

  const exec = formatAuthorDisplay("execution/exec-1234", "oidc-other");
  assert.equal(exec.label, "exec-1234");
  assert.equal(exec.initials, "E1");

  assert.equal(initialsForAuthor("human/alice"), "AL");
  assert.notEqual(initialsForAuthor("human/oidc-12345678"), "HO");
});

test("formatGovernanceDecisionBody humanizes request.resolved raw IDs cleanly", () => {
  const raw =
    "Request act-9e9368a1224a6985295851703beaeb8f resolved: pass by oidc-55f69a780ae4c2272ea4060ffa661ba7: LGTM — verified RC1 diff and prepare logs.";

  assert.equal(
    formatGovernanceDecisionBody(raw, undefined, "oidc-55f69a780ae4c2272ea4060ffa661ba7"),
    "Approved by You — LGTM — verified RC1 diff and prepare logs.",
  );
  assert.equal(
    formatGovernanceDecisionBody(raw, undefined, "oidc-other"),
    "Approved by oidc-55f69a78 — LGTM — verified RC1 diff and prepare logs.",
  );

  const reviseRaw =
    "Request act-9e9368a1224a6985295851703beaeb8f resolved: revise by human/alice: Please add tests.";
  assert.equal(
    formatGovernanceDecisionBody(reviseRaw, undefined, "oidc-other"),
    "Revision requested by alice — Please add tests.",
  );

  const failNoNote =
    "Request act-9e9368a1224a6985295851703beaeb8f resolved: fail by human/bob";
  assert.equal(
    formatGovernanceDecisionBody(failNoNote, undefined, "oidc-other"),
    "Rejected by bob.",
  );

  assert.equal(
    formatGovernanceDecisionBody(
      "Thread settled (done); room is read-only until retention purge.",
    ),
    "Thread settled (done); room is read-only until retention purge.",
  );
});
