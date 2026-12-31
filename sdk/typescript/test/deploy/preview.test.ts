// SPDX-License-Identifier: Apache-2.0
// The host preview markers (V44, PD24): one table, each row with its host's documentation link.

import assert from "node:assert/strict";
import { test } from "node:test";

import { PREVIEW_MARKERS, previewMarker } from "../../src/deploy/preview.ts";

test("each marker row names its host, variable, preview values and documentation link", () => {
  assert.deepEqual(
    PREVIEW_MARKERS.map((m) => [m.host, m.variable, [...m.values]]),
    [
      ["Vercel", "VERCEL_ENV", ["preview"]],
      ["Netlify", "CONTEXT", ["deploy-preview", "branch-deploy"]],
    ],
  );
  for (const marker of PREVIEW_MARKERS) {
    assert.ok(marker.docs.startsWith("https://"), marker.docs);
    assert.ok(Object.isFrozen(marker));
  }
  assert.ok(Object.isFrozen(PREVIEW_MARKERS));
});

test("a preview value matches; production and absent values do not", () => {
  assert.equal(previewMarker({ VERCEL_ENV: "preview" })?.host, "Vercel");
  assert.equal(previewMarker({ CONTEXT: "deploy-preview" })?.host, "Netlify");
  assert.equal(previewMarker({ CONTEXT: "branch-deploy" })?.host, "Netlify");
  assert.equal(previewMarker({ VERCEL_ENV: "production", CONTEXT: "production" }), null);
  assert.equal(previewMarker({}), null);
});
