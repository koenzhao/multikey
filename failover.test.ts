import { test } from "node:test";
import assert from "node:assert/strict";
import { createAssistantMessageEventStream } from "@earendil-works/pi-ai/compat";
import { registerApiProvider, unregisterApiProviders, type Api } from "@earendil-works/pi-ai/compat";
import { KeyPool } from "./pool.ts";
import { createRotatingStreamSimple } from "./stream.ts";

const API = "mk-fake" as Api;
// Scripted server: each call pops the next canned response for the key in use.
interface Reply { status: number; body?: string }
const calls: { label: string; key: string; model: string }[] = [];
const script = new Map<string, Reply[]>();
let delayMs = 0;
const keys = new Map<string, string>([["K-A", "primary"], ["K-B", "spare-1"], ["K-C", "spare-2"]]);

registerApiProvider({
  api: API,
  streamSimple(_model: any, _ctx: any, options: any) {
    const key: string = options.apiKey;
    calls.push({ label: keys.get(key)!, key, model: _model.id });
    const s = createAssistantMessageEventStream();
    void (async () => {
      if (delayMs) await new Promise((r) => setTimeout(r, delayMs));
      const reply = script.get(key)?.shift() ?? { status: 200 };
      options.onResponse?.({ status: reply.status, headers: {} });
      s.push({ type: "start" } as any);
      if (reply.body) {
        s.push({ type: "error", reason: "error", error: { role: "assistant", stopReason: "error", errorMessage: reply.body, content: [], usage: {} } } as any);
        s.end();
        return;
      }
      s.push({ type: "done", reason: "stop", message: { role: "assistant", content: [], usage: {} } } as any);
      s.end();
    })();
    return s;
  },
} as any, "mk-test");

function pool(opts: { invalidKeyCooldownMs?: number; cooldownMs?: number } = {}) {
  return new KeyPool({
    id: "t", name: "t", baseUrl: "http://fake", api: API as any, auth: "bearer",
    cooldownMs: opts.cooldownMs ?? 40, invalidKeyCooldownMs: opts.invalidKeyCooldownMs ?? 600_000,
    keys: [
      { key: "K-A", label: "primary", enabled: true },
      { key: "K-B", label: "spare-1", enabled: true },
      { key: "K-C", label: "spare-2", enabled: true },
    ],
  } as any);
}
const mkModel = (id: string) => ({ id, name: id, api: API, provider: "t", baseUrl: "http://fake", reasoning: false, input: ["text"], cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 1000, maxTokens: 16 } as any);

async function run(stream: any, model: any, signal?: AbortSignal) {
  const s = stream(model, { messages: [{ role: "user", content: "x" }] }, { maxTokens: 16, signal });
  let out = "?";
  for await (const e of s as any) {
    if (e.type === "done") out = "done";
    if (e.type === "error") out = "error:" + (e.reason ?? "") + ":" + (e.error?.errorMessage ?? "");
  }
  return out;
}
const CLAUDE = "aws/anthropic/bedrock-claude-sonnet-5-5";
const OTHER = "openai/openai/gpt-6-luna";
const NOT_AVAIL = "The requested model 'X' is not available for this API key, or the model name is invalid.";
const reset = () => { calls.length = 0; script.clear(); delayMs = 0; };

test("403 model-not-available blocks key+model only, key keeps serving other models", async () => {
  reset(); const p = pool(); const notes: string[] = [];
  const ss = createRotatingStreamSimple(p, API, (m) => notes.push(m));
  script.set("K-A", [{ status: 403, body: NOT_AVAIL }]);
  assert.equal(await run(ss, mkModel(CLAUDE)), "done");
  assert.deepEqual(calls.map((c) => c.label), ["primary", "spare-1"]);
  let row = p.statusRows().find((r) => r.label === "primary")!;
  assert.equal(row.modelUnavailable, 1);
  assert.equal(row.invalid, 0);
  assert.equal(row.cooldownRemainingMs, 0, "primary must not be cooled");
  calls.length = 0;
  assert.equal(await run(ss, mkModel(CLAUDE)), "done");
  assert.ok(!calls.some((c) => c.label === "primary"), "blocked model must not re-hit primary");
  calls.length = 0;
  assert.equal(await run(ss, mkModel(OTHER)), "done");
  assert.deepEqual(calls.map((c) => c.label), ["primary"], "primary still serves other models");
  row = p.statusRows().find((r) => r.label === "primary")!;
  assert.equal(row.ok, 1);
});

test("401 still cools the whole key", async () => {
  reset(); const p = pool();
  const ss = createRotatingStreamSimple(p, API, () => {});
  script.set("K-A", [{ status: 401, body: "unauthorized" }]);
  assert.equal(await run(ss, mkModel(CLAUDE)), "done");
  const row = p.statusRows().find((r) => r.label === "primary")!;
  assert.equal(row.invalid, 1);
  assert.ok(row.cooldownRemainingMs > 500_000, `expected ~600s cooldown, got ${row.cooldownRemainingMs}`);
  assert.equal(row.modelUnavailable, 0);
  calls.length = 0;
  assert.equal(await run(ss, mkModel(OTHER)), "done");
  assert.ok(!calls.some((c) => c.label === "primary"), "cooled key skipped for every model");
});

test("403 with a different body keeps the whole-key path", async () => {
  reset(); const p = pool();
  const ss = createRotatingStreamSimple(p, API, () => {});
  script.set("K-A", [{ status: 403, body: "forbidden: policy denies this request" }]);
  assert.equal(await run(ss, mkModel(CLAUDE)), "done");
  const row = p.statusRows().find((r) => r.label === "primary")!;
  assert.equal(row.invalid, 1);
  assert.equal(row.modelUnavailable, 0);
  assert.ok(row.cooldownRemainingMs > 500_000);
});

test("with spares at 429 the request waits for a spare instead of re-hitting the blocked key", async () => {
  reset(); const p = pool({ cooldownMs: 300 });
  const ss = createRotatingStreamSimple(p, API, () => {});
  script.set("K-A", [{ status: 403, body: NOT_AVAIL }]);
  await run(ss, mkModel(CLAUDE)); // primary blocked for CLAUDE
  script.set("K-B", [{ status: 429, body: "rate limit" }, { status: 429, body: "rate limit" }]);
  script.set("K-C", [{ status: 429, body: "rate limit" }, { status: 429, body: "rate limit" }]);
  calls.length = 0;
  const t0 = Date.now();
  const out = await run(ss, mkModel(CLAUDE));
  const waited = Date.now() - t0;
  assert.match(out, /all 3 keys exhausted/, `3 attempts give up and hand back to pi retry: ${out}`);
  assert.ok(waited >= 250, `waited for the spare cooldown before the last attempt, waited ${waited}ms`);
  assert.ok(!calls.some((c) => c.label === "primary"), "blocked key never re-hit while a spare can serve the model");
  calls.length = 0;
  assert.equal(await run(ss, mkModel(CLAUDE)), "done", "served after the cooldowns expire");
});

test("abort during the wait ends as aborted", async () => {
  reset(); const p = pool({ invalidKeyCooldownMs: 60_000, cooldownMs: 60_000 });
  const ss = createRotatingStreamSimple(p, API, () => {});
  script.set("K-A", [{ status: 403, body: NOT_AVAIL }]);
  await run(ss, mkModel(CLAUDE)); // primary blocked for the model
  script.set("K-B", [{ status: 429, body: "rate limit" }, { status: 429, body: "rate limit" }]);
  script.set("K-C", [{ status: 429, body: "rate limit" }, { status: 429, body: "rate limit" }]);
  const ac = new AbortController();
  setTimeout(() => ac.abort(), 150);
  const s = ss(mkModel(CLAUDE), { messages: [{ role: "user", content: "x" }] }, { maxTokens: 16, signal: ac.signal });
  const events: string[] = [];
  for await (const e of s as any) events.push(e.type + "/" + (e.reason ?? "") + "/" + (e.error?.errorMessage ?? ""));
  assert.ok(events.some((x) => /abort/i.test(x)), `expected an aborted error, got ${JSON.stringify(events)}`);
});

test("when every key refuses the model the blocks are ignored and the error is finite", async () => {
  reset(); const p = pool(); const ss = createRotatingStreamSimple(p, API, () => {});
  for (const k of ["K-A", "K-B", "K-C"]) script.set(k, [{ status: 403, body: NOT_AVAIL }]);
  const out = await run(ss, mkModel(CLAUDE));
  assert.match(out, /all 3 keys exhausted/);
  assert.equal(calls.length, 3, "one attempt per key, no infinite loop");
});

test("model block expires after invalidKeyCooldownMs and the key is eligible again", async () => {
  reset(); const p = pool({ invalidKeyCooldownMs: 120 });
  const ss = createRotatingStreamSimple(p, API, () => {});
  script.set("K-A", [{ status: 403, body: NOT_AVAIL }]);
  assert.equal(await run(ss, mkModel(CLAUDE)), "done");
  calls.length = 0;
  assert.equal(await run(ss, mkModel(CLAUDE)), "done");
  assert.ok(!calls.some((c) => c.label === "primary"), "still blocked right after the 403");
  await new Promise((r) => setTimeout(r, 200));
  calls.length = 0;
  script.set("K-A", [{ status: 403, body: NOT_AVAIL }]);
  assert.equal(await run(ss, mkModel(CLAUDE)), "done");
  assert.equal(calls[0]!.label, "primary", "expired block is retried");
});

test.after(() => unregisterApiProviders("mk-test"));
