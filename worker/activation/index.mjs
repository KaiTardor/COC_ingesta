const json = (body, status = 200) => Response.json(body, { status });

const encoder = new TextEncoder();
const sha256 = (value) => crypto.subtle.digest("SHA-256", encoder.encode(value));

async function authorized(request, token) {
  const header = request.headers.get("Authorization");
  if (!token || !header?.startsWith("Bearer ")) return false;
  const [expected, supplied] = await Promise.all([token, header.slice(7)].map(sha256));
  return crypto.subtle.timingSafeEqual(expected, supplied);
}

async function hashIp(secret, ip) {
  const key = await crypto.subtle.importKey("raw", encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const bytes = await crypto.subtle.sign("HMAC", key, encoder.encode(ip));
  return Array.from(new Uint8Array(bytes), (b) => b.toString(16).padStart(2, "0")).join("");
}

const recoveryLookback = (env) => {
  const value = Number.parseInt(env.COC_RECOVERY_LOOKBACK_MONTHS ?? "3", 10);
  return Number.isInteger(value) && value >= 1 && value <= 24 ? value : 3;
};

const activateClan = (catalog) => `
  MERGE INTO ${catalog}.control.clan_tracking AS t
  USING (SELECT :clan_tag AS clan_tag, cast(:started_at AS timestamp) AS started_at) AS s
  ON t.clan_tag = s.clan_tag
  WHEN MATCHED AND NOT coalesce(t.manual_tracking, false)
    AND (t.tracking_status <> 'ACTIVE' OR t.tracking_until <= s.started_at)
    THEN UPDATE SET
      tracking_status = 'ACTIVE', priority = 1,
      tracking_until = s.started_at + INTERVAL 30 DAYS,
      last_seen_at = greatest(t.last_seen_at, s.started_at),
      warlog_next_fetch_at = coalesce(t.warlog_next_fetch_at, s.started_at),
      currentwar_next_fetch_at = coalesce(t.currentwar_next_fetch_at, s.started_at),
      updated_at = s.started_at
  WHEN NOT MATCHED THEN INSERT (
      clan_tag, tracking_status, priority, discovery_source,
      first_seen_at, last_seen_at, tracking_until, manual_tracking,
      warlog_next_fetch_at, currentwar_next_fetch_at, updated_at
  ) VALUES (
      s.clan_tag, 'ACTIVE', 1, 'USER',
      s.started_at, s.started_at, s.started_at + INTERVAL 30 DAYS, false,
      s.started_at, s.started_at, s.started_at
  )
`;

const RECOVERY_PREFIX = { warlog: "chw", cwl: "ccwl" };

const cwlRecoveryEnabled = (env) => String(env.COC_CWL_RECOVERY_ENABLED ?? "false") === "true";

const registerRecovery = (catalog, lookback, kind = "warlog") => `
  MERGE INTO ${catalog}.control.clan_war_recovery_requests AS t
  USING (
    SELECT
      concat('${RECOVERY_PREFIX[kind]}-', upper(replace(:clan_tag, '#', ''))) AS request_id,
      :clan_tag AS clan_tag, '${kind}' AS kind, 'QUEUED' AS request_status, 'pending' AS recovery_status,
      1 AS priority, null AS not_before_at, cast(:started_at AS timestamp) AS activation_started_at,
      date_format(add_months(cast(:started_at AS timestamp), -${lookback}), 'yyyy-MM') AS months_from,
      date_format(add_months(cast(:started_at AS timestamp),
        ${kind === "cwl" ? "0" : "-1"}), 'yyyy-MM') AS months_to,
      3000 AS max_requests, 2 AS max_429_retries, null AS warlog_from,
      0 AS attempt_count, null AS last_attempt_at, null AS next_attempt_at,
      null AS last_error_code, null AS last_error_message,
      null AS run_id, null AS claim_expires_at, null AS last_recovered_month,
      current_timestamp() AS created_at, current_timestamp() AS updated_at
  ) AS s
  ON t.clan_tag = s.clan_tag AND coalesce(t.kind, 'warlog') = s.kind
  WHEN MATCHED AND :reopen = 'true' AND t.request_status IN ('DONE', 'EXPIRED')
    AND coalesce(t.activation_started_at, t.created_at) < s.activation_started_at
    THEN UPDATE SET request_status = 'QUEUED', recovery_status = 'pending',
      activation_started_at = s.activation_started_at, months_from = s.months_from,
      months_to = s.months_to, last_recovered_month = null, attempt_count = 0,
      run_id = null, claim_expires_at = null, not_before_at = null, next_attempt_at = null,
      last_error_code = null, last_error_message = null, updated_at = s.updated_at
  WHEN NOT MATCHED THEN INSERT (
    request_id, clan_tag, kind, request_status, recovery_status, priority,
    activation_started_at, months_from, months_to, max_requests,
    max_429_retries, attempt_count, created_at, updated_at
  ) VALUES (
    s.request_id, s.clan_tag, s.kind, s.request_status, s.recovery_status,
    s.priority, s.activation_started_at, s.months_from, s.months_to,
    s.max_requests, s.max_429_retries, s.attempt_count,
    s.created_at, s.updated_at
  )
`;

const normalizeTag = (value, minimum = 3, maximum = 12) => {
  const raw = typeof value === "string" ? value.trim().toUpperCase() : "";
  const tag = "#" + raw.replace(/^#/, "");
  return /^#[0289PYLQGRJCUV]+$/.test(tag) && tag.length > minimum && tag.length <= maximum + 1
    ? tag : null;
};

const REQUEST_TYPES = new Set(["activate", "reactivate", "review"]);

async function verifyTurnstile(env, token, ip) {
  if (!env.TURNSTILE_SECRET_KEY) return false;
  const body = new FormData();
  body.set("secret", env.TURNSTILE_SECRET_KEY);
  body.set("response", token || "");
  if (ip) body.set("remoteip", ip);
  const response = await fetch("https://challenges.cloudflare.com/turnstile/v0/siteverify", {
    method: "POST",
    body,
    signal: AbortSignal.timeout(10000),
  });
  if (!response.ok) return false;
  const result = await response.json();
  return result.success === true && result.action === "clan_request"
    && result.hostname === new URL(env.PUBLIC_SITE_ORIGIN).hostname;
}

async function activate(env, tag, startedAt, reopen = false) {
  const catalog = env.COC_ACTIVATION_CATALOG ?? "dev_coc";
  if (catalog !== "dev_coc" && catalog !== "pro_coc") {
    return json({ status: "retry" }, 503);
  }

  let upstream = "clash_api";
  try {
    const apiBase = (env.COC_API_BASE_URL ?? "https://api.clashofclans.com/v1").replace(/\/+$/, "");
    const clan = await fetch(`${apiBase}/clans/${encodeURIComponent(tag)}`, {
      headers: { Authorization: `Bearer ${env.COC_API_TOKEN}` },
      signal: AbortSignal.timeout(10000),
    });
    if (clan.status === 404) return json({ status: "not_found", clan_tag: tag }, 404);
    if (!clan.ok) return json({ status: "retry", upstream }, 503);

    upstream = "databricks";
    const host = env.DATABRICKS_HOST.replace(/\/+$/, "");
    const runStatement = async (statement, extra = []) => {
      const response = await fetch(`${host}/api/2.0/sql/statements/`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${env.DATABRICKS_TOKEN}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          statement,
          warehouse_id: env.COC_DATABRICKS_WAREHOUSE_ID,
          parameters: [{ name: "clan_tag", value: tag }, { name: "started_at", value: startedAt }, ...extra],
          wait_timeout: "30s",
          on_wait_timeout: "CANCEL",
        }),
        signal: AbortSignal.timeout(35000),
      });
      return response.ok && (await response.json()).status?.state === "SUCCEEDED";
    };

    if (await runStatement(activateClan(catalog))) {
      const register = async (kind) => {
        let registered = false;
        for (let attempt = 0; attempt < 3 && !registered; attempt++) {
          try {
            registered = await runStatement(registerRecovery(catalog, recoveryLookback(env), kind), [
              { name: "reopen", value: String(reopen) },
            ]);
          } catch { registered = false; }
        }
        return registered;
      };
      const registered = await register("warlog");
      const cwlEnabled = cwlRecoveryEnabled(env);
      const cwlRegistered = cwlEnabled ? await register("cwl") : null;
      const body = { status: "active", clan_tag: tag, recovery: registered ? "registered" : "pending" };
      if (cwlEnabled) body.cwl_recovery = cwlRegistered ? "registered" : "pending";
      return json(body);
    }
  } catch {
    return json({ status: "retry", upstream }, 503);
  }
  return json({ status: "retry", upstream }, 503);
}

function cors(env) {
  return {
    "Access-Control-Allow-Origin": env.PUBLIC_SITE_ORIGIN,
    "Vary": "Origin",
  };
}

// D1 executes this single SQLite write transaction on the primary. Neither
// condition depends on a separate read that can go stale before insertion.
export const insertRequest = `
  INSERT INTO public_requests
    (id, clan_tag, request_type, contact, comment, status, created_at, ip_hash, turnstile_ok)
  SELECT ?1, ?2, ?3, ?4, ?5, 'received', datetime('now'), ?6, 1
  WHERE NOT EXISTS (
    SELECT 1 FROM public_requests WHERE clan_tag = ?2 AND request_type = ?3
    AND (status = 'received' OR created_at > datetime('now', '-24 hours'))
  ) AND (
    SELECT count(*) FROM public_requests WHERE ip_hash = ?6
    AND created_at > datetime('now', '-1 hour')
  ) < 10
`;

async function handlePublicRequest(request, env) {
  const headers = cors(env);
  const reply = (body, status = 200) => Response.json(body, { status, headers });
  if (!env.IP_HASH_SECRET) return reply({ status: "unavailable" }, 503);
  if (!request.headers.get("Content-Type")?.toLowerCase().startsWith("application/json")) {
    return reply({ error: "invalid_request" }, 415);
  }

  let body;
  try {
    const stream = request.body?.getReader();
    if (!stream) return reply({ error: "invalid_request" }, 400);
    const decoder = new TextDecoder("utf-8", { fatal: true });
    let text = "", size = 0;
    for (let part; !(part = await stream.read()).done;) {
      size += part.value.byteLength;
      if (size > 8192) {
        await stream.cancel();
        return reply({ error: "invalid_request" }, 413);
      }
      text += decoder.decode(part.value, { stream: true });
    }
    body = JSON.parse(text + decoder.decode());
  } catch { return reply({ error: "invalid_json" }, 400); }

  const tag = normalizeTag(body?.clan_tag);
  const requestType = REQUEST_TYPES.has(body?.request_type) ? body.request_type : null;
  const contact = body?.contact ?? "";
  const comment = body?.comment ?? "";
  const turnstileToken = typeof body?.turnstile_token === "string" ? body.turnstile_token : "";

  if (!tag || !requestType || !turnstileToken || turnstileToken.length > 2048
    || typeof contact !== "string" || contact.length > 120
    || typeof comment !== "string" || comment.length > 500) {
    return reply({ error: "invalid_request" }, 400);
  }

  const ip = request.headers.get("CF-Connecting-IP");
  if (!ip) return reply({ error: "verification_failed" }, 400);
  try {
    if (!await verifyTurnstile(env, turnstileToken, ip)) {
      return reply({ error: "verification_failed" }, 400);
    }
    const db = env.REQUESTS_DB.withSession("first-primary");
    const result = await db.prepare(insertRequest).bind(crypto.randomUUID(), tag, requestType,
      contact.trim() || null, comment.trim() || null, await hashIp(env.IP_HASH_SECRET, ip)).run();
    if (!result.meta.changes) {
      // Only used to choose the response; the write has already been denied.
      const duplicate = await db.prepare(`SELECT 1 FROM public_requests
        WHERE clan_tag = ?1 AND request_type = ?2
          AND (status = 'received' OR created_at > datetime('now', '-24 hours')) LIMIT 1`)
        .bind(tag, requestType).first();
      if (!duplicate) return reply({ error: "rate_limited" }, 429);
    }
    return reply({ status: "received" }, 202);
  } catch {
    return reply({ error: "unavailable" }, 503);
  }
}

async function approve(db, env, id) {
  const owner = crypto.randomUUID();
  const row = await db.prepare(`UPDATE public_requests SET
    approved_at = coalesce(approved_at, datetime('now')), claim_owner = ?1,
    claim_until = datetime('now', '+5 minutes')
    WHERE id = ?2 AND status = 'received'
      AND (claim_until IS NULL OR claim_until <= datetime('now'))
    RETURNING clan_tag, request_type, approved_at`).bind(owner, id).first();
  if (!row) {
    const existing = await db.prepare("SELECT status FROM public_requests WHERE id = ?1").bind(id).first();
    return existing?.status === "approved" ? json({ status: "approved" })
      : json({ error: existing ? "not_pending" : "not_found" }, existing ? 409 : 404);
  }

  const response = await activate(env, row.clan_tag, row.approved_at.replace(" ", "T") + "Z",
    row.request_type !== "activate");
  const result = await response.json();
  const success = response.ok && result.recovery === "registered";
  const write = await db.prepare(`UPDATE public_requests SET
    status = ?1, resolved_at = CASE WHEN ?1 = 'approved' THEN datetime('now') END,
    contact = CASE WHEN ?1 = 'approved' THEN NULL ELSE contact END,
    comment = CASE WHEN ?1 = 'approved' THEN NULL ELSE comment END,
    claim_owner = NULL, claim_until = NULL
    WHERE id = ?2 AND status = 'received' AND claim_owner = ?3`)
    .bind(success ? "approved" : "received", id, owner).run();
  return success && write.meta.changes ? json({ status: "approved" }) : json({ status: "retry" }, 503);
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const inbox = env.REQUESTS_DB && (env.COC_ACTIVATION_CATALOG === "dev_coc" || env.COC_ACTIVATION_CATALOG === "pro_coc")
      ? env.REQUESTS_DB
      : undefined;
    if (inbox && url.pathname === "/request") {
      if (!env.PUBLIC_SITE_ORIGIN || request.headers.get("Origin") !== env.PUBLIC_SITE_ORIGIN) {
        return json({ error: "forbidden" }, 403);
      }
      if (request.method === "POST") return handlePublicRequest(request, env);
      if (request.method === "OPTIONS") {
        return new Response(null, { status: 204, headers: {
          ...cors(env), "Access-Control-Allow-Methods": "POST, OPTIONS",
          "Access-Control-Allow-Headers": "Content-Type", "Access-Control-Max-Age": "600",
        }});
      }
    }
    const activation = url.pathname === "/activate" && request.method === "POST";
    if (activation || (inbox && url.pathname === "/admin/requests")) {
      if (!await authorized(request, env.COC_ACTIVATION_TOKEN)) {
        return json({ error: "unauthorized" }, 401);
      }
      try {
        const db = inbox && inbox.withSession("first-primary");
        if (!activation && request.method === "GET") {
          const status = url.searchParams.get("status") ?? "received";
          const offset = Number(url.searchParams.get("offset") ?? 0);
          if (!["received", "approved", "rejected"].includes(status)
            || !Number.isSafeInteger(offset) || offset < 0 || offset > 10000) {
            return json({ error: "invalid_request" }, 400);
          }
          const { results } = await db.prepare(`SELECT id, clan_tag, request_type, contact, comment,
            created_at, approved_at, resolved_at FROM public_requests WHERE status = ?1
            ORDER BY created_at, id LIMIT 50 OFFSET ?2`).bind(status, offset).all();
          return Response.json({ requests: results }, { headers: { "Cache-Control": "no-store" } });
        }
        if (request.method !== "POST") return json({ error: "not_found" }, 404);
        let body;
        try { body = await request.json(); } catch { return json({ error: "invalid_json" }, 400); }
        if (activation && !body?.request_id) {
          const tag = normalizeTag(body?.clan_tag, 1, 31);
          return tag ? activate(env, tag, new Date().toISOString()) : json({ error: "invalid_tag" }, 400);
        }
        const id = body?.request_id;
        if (!db || typeof id !== "string" || !/^[0-9a-f-]{36}$/.test(id)) {
          return json({ error: "invalid_request" }, 400);
        }
        if (activation) return await approve(db, env, id);
        const result = await db.prepare(`UPDATE public_requests SET status = 'rejected',
          resolved_at = datetime('now'), contact = NULL, comment = NULL
          WHERE id = ?1 AND status = 'received' AND approved_at IS NULL`).bind(id).run();
        if (result.meta.changes) return json({ status: "rejected" });
        const row = await db.prepare("SELECT status FROM public_requests WHERE id = ?1").bind(id).first();
        return row?.status === "rejected" ? json({ status: "rejected" })
          : json({ error: row ? "not_pending" : "not_found" }, row ? 409 : 404);
      } catch {
        return json({ status: "retry" }, 503);
      }
    }
    return json({ error: "not_found" }, 404);
  },
  async scheduled(_event, env) {
    if (!env.REQUESTS_DB || (env.COC_ACTIVATION_CATALOG !== "dev_coc" && env.COC_ACTIVATION_CATALOG !== "pro_coc")) return;
    await env.REQUESTS_DB.batch([
      env.REQUESTS_DB.prepare(`UPDATE public_requests SET ip_hash = NULL
        WHERE ip_hash IS NOT NULL AND created_at <= datetime('now', '-1 hour')`),
      env.REQUESTS_DB.prepare(`UPDATE public_requests SET contact = NULL, comment = NULL
        WHERE created_at <= datetime('now', '-30 days') AND (contact IS NOT NULL OR comment IS NOT NULL)`),
      env.REQUESTS_DB.prepare(`DELETE FROM public_requests
        WHERE coalesce(resolved_at, created_at) <= datetime('now', '-30 days')
        AND (claim_until IS NULL OR claim_until <= datetime('now'))`),
    ]);
  },
};
