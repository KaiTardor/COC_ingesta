import assert from "node:assert/strict";
import { timingSafeEqual } from "node:crypto";
import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import worker from "./index.mjs";

test("inbox remains pending until authenticated approval and both SQL operations succeed", async (t) => {
  const sqlite = new DatabaseSync(":memory:");
  for (const migration of ["0001_inbox", "0002_moderation"]) {
    sqlite.exec(readFileSync(new URL(`./migrations/${migration}.sql`, import.meta.url), "utf8"));
  }
  const db = {
    withSession: () => db,
    prepare(sql) {
      const statement = sqlite.prepare(sql);
      const bind = (...args) => Object.fromEntries(args.map((arg, index) => [`?${index + 1}`, arg]));
      return {
        bind: (...args) => ({
          first: async () => statement.get(bind(...args)),
          run: async () => ({ meta: statement.run(bind(...args)) }),
          all: async () => ({ results: statement.all(bind(...args)) }),
        }),
      };
    },
  };
  Object.defineProperty(crypto.subtle, "timingSafeEqual", {
    configurable: true, value: (a, b) => timingSafeEqual(Buffer.from(a), Buffer.from(b)),
  });
  t.after(() => { delete crypto.subtle.timingSafeEqual; });
  let writeRecovery = false;
  const calls = [];
  t.mock.method(globalThis, "fetch", async (url, options) => {
    calls.push(url);
    if (url.includes("siteverify")) return Response.json({
      success: true, action: "clan_request", hostname: "dev.example.test",
    });
    if (url.includes("/clans/")) return Response.json({});
    const body = JSON.parse(options.body);
    const success = !body.statement.includes("clan_war_recovery_requests") || writeRecovery;
    return Response.json({ status: { state: success ? "SUCCEEDED" : "FAILED" } });
  });
  const env = {
    REQUESTS_DB: db, COC_ACTIVATION_CATALOG: "dev_coc", PUBLIC_SITE_ORIGIN: "https://dev.example.test",
    COC_ACTIVATION_TOKEN: "admin-only", TURNSTILE_SECRET_KEY: "turnstile", IP_HASH_SECRET: "test-key",
    DATABRICKS_HOST: "https://sql.example.test",
  };
  function call(path, body, admin = false) {
    return worker.fetch(new Request(`https://worker.example.test${path}`, {
      method: body ? "POST" : "GET",
      headers: {
        ...(admin ? { Authorization: "Bearer admin-only" } : {}),
        "Content-Type": "application/json", Origin: env.PUBLIC_SITE_ORIGIN, "CF-Connecting-IP": "192.0.2.1",
      },
      body: body && JSON.stringify(body),
    }), env);
  }
  const payload = {
    clan_tag: "#2PY", request_type: "reactivate", contact: "private@example.test",
    comment: "private note", turnstile_token: "fixture",
  };
  assert.equal((await call("/request", payload)).status, 202);
  assert.equal(calls.length, 1);
  assert.equal((await call("/admin/requests")).status, 401);
  const [{ id, contact }] = (await (await call("/admin/requests", null, true)).json()).requests;
  assert.equal(contact, payload.contact);
  assert.equal((await call("/activate", { request_id: id }, true)).status, 503);
  assert.equal(sqlite.prepare("SELECT status FROM public_requests").get().status, "received");
  assert.equal((await call("/admin/requests", { request_id: id }, true)).status, 409);

  writeRecovery = true;
  assert.equal((await call("/activate", { request_id: id }, true)).status, 200);
  const count = calls.length;
  assert.equal((await call("/activate", { request_id: id }, true)).status, 200);
  assert.equal(calls.length, count);
  const resolved = sqlite.prepare("SELECT status, contact, comment FROM public_requests").get();
  assert.deepEqual({ ...resolved }, { status: "approved", contact: null, comment: null });

  assert.equal((await call("/request", { ...payload, clan_tag: "#2PP" })).status, 202);
  const [pending] = (await (await call("/admin/requests", null, true)).json()).requests;
  assert.equal((await call("/admin/requests", { request_id: pending.id }, true)).status, 200);
  assert.equal((await call("/activate", { request_id: pending.id }, true)).status, 409);
  sqlite.close();
});
