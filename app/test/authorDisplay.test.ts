import assert from "node:assert/strict";
import test from "node:test";
import {
  formatAuthorDisplay,
  initialsForAuthor,
} from "../src/lib/authorDisplay.js";

test("formatAuthorDisplay matches self via raw principal_id or human/ prefix", () => {
  const selfRaw = formatAuthorDisplay(
    "oidc-aff8ee509f51141aeaba2f12433f7740",
    "oidc-aff8ee509f51141aeaba2f12433f7740",
  );
  assert.equal(selfRaw.label, "You");
  assert.equal(selfRaw.isSelf, true);
  assert.equal(selfRaw.title, "oidc-aff8ee509f51141aeaba2f12433f7740");
  assert.equal(selfRaw.initials, "AF");

  const selfHuman = formatAuthorDisplay(
    "human/oidc-aff8ee509f51141aeaba2f12433f7740",
    "oidc-aff8ee509f51141aeaba2f12433f7740",
  );
  assert.equal(selfHuman.label, "You");
  assert.equal(selfHuman.isSelf, true);
  assert.equal(selfHuman.title, "human/oidc-aff8ee509f51141aeaba2f12433f7740");
  assert.equal(selfHuman.initials, "AF");
});

test("formatAuthorDisplay strips human/service/execution prefixes and truncates OIDC hashes", () => {
  const oidcOther = formatAuthorDisplay(
    "human/oidc-aff8ee509f51141aeaba2f12433f7740",
    "oidc-other",
  );
  assert.equal(oidcOther.label, "oidc-aff8ee50");
  assert.equal(oidcOther.initials, "AF");
  assert.equal(oidcOther.title, "human/oidc-aff8ee509f51141aeaba2f12433f7740");
  assert.equal(oidcOther.isSelf, false);

  const svc = formatAuthorDisplay("service/opencode-pomodoro", "oidc-other");
  assert.equal(svc.label, "opencode-pomodoro");
  assert.equal(svc.initials, "OP");

  const exec = formatAuthorDisplay("execution/exec-1234", "oidc-other");
  assert.equal(exec.label, "exec-1234");
  assert.equal(exec.initials, "E1");

  assert.equal(initialsForAuthor("human/alice"), "AL");
  assert.notEqual(initialsForAuthor("human/oidc-12345678"), "HO");
});
