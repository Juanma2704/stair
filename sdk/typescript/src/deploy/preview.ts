// SPDX-License-Identifier: Apache-2.0
// The host preview markers (P19.3 PD24): one row per host. A build with one of these set
// applies nothing. No marker is written as a literal anywhere else in the code (V44).

/** Environment variables by name. */
export type Env = Readonly<Record<string, string | undefined>>;

/** One host's preview variable and the values that mean a preview build. */
export interface PreviewMarker {
  readonly host: string;
  readonly variable: string;
  readonly values: readonly string[];
  /** The host's page that documents the variable. */
  readonly docs: string;
}

/** Read from each host's page on 2026-12-21 (PU-7). */
export const PREVIEW_MARKERS: readonly PreviewMarker[] = Object.freeze([
  Object.freeze({
    host: "Vercel",
    variable: "VERCEL_ENV",
    values: Object.freeze(["preview"]),
    docs: "https://vercel.com/docs/environment-variables/system-environment-variables",
  }),
  Object.freeze({
    host: "Netlify",
    variable: "CONTEXT",
    values: Object.freeze(["deploy-preview", "branch-deploy"]),
    docs: "https://docs.netlify.com/build/configure-builds/environment-variables/",
  }),
]);

/** The first marker whose variable holds a preview value, else `null`. */
export function previewMarker(env: Env): PreviewMarker | null {
  return PREVIEW_MARKERS.find((marker) => marker.values.includes(env[marker.variable] ?? "")) ?? null;
}
