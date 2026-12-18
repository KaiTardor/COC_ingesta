const json = (body, status = 200) => Response.json(body, { status });

const sha256 = async (value) => {
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(value));
  return Array.from(new Uint8Array(bytes), (b) => b.toString(16).padStart(2, "0")).join("");
};

async function authorized(request, token) {
  const header = request.headers.get("Authorization");
  if (!token || !header?.startsWith("Bearer ")) return false;
  const [expected, supplied] = await Promise.all([token, header.slice(7)].map(sha256));
  return expected === supplied;
}

const recoveryLookback = (env) => {
  const value = Number.parseInt(env.COC_RECOVERY_LOOKBACK_MONTHS ?? "3", 10);
  return Number.isInteger(value) && value >= 1 && value <= 24 ? value : 3;
};

const activateClan = (catalog) => `
  MERGE INTO ${catalog}.control.clan_tracking AS t
  USING (SELECT :clan_tag AS clan_tag, current_timestamp() AS started_at) AS s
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

const registerRecovery = (catalog, lookback) => `
  MERGE INTO ${catalog}.control.clan_war_recovery_requests AS t
  USING (
    SELECT
      concat('chw-', upper(replace(:clan_tag, '#', ''))) AS request_id,
      :clan_tag AS clan_tag, 'QUEUED' AS request_status, 'pending' AS recovery_status,
      1 AS priority, null AS not_before_at, current_timestamp() AS activation_started_at,
      date_format(add_months(current_date(), -${lookback}), 'yyyy-MM') AS months_from,
      date_format(add_months(current_date(), -1), 'yyyy-MM') AS months_to,
      3000 AS max_requests, 2 AS max_429_retries, null AS warlog_from,
      0 AS attempt_count, null AS last_attempt_at, null AS next_attempt_at,
      null AS last_error_code, null AS last_error_message,
      null AS run_id, null AS claim_expires_at, null AS last_recovered_month,
      current_timestamp() AS created_at, current_timestamp() AS updated_at
  ) AS s
  ON t.clan_tag = s.clan_tag
  WHEN MATCHED THEN UPDATE SET t.updated_at = t.updated_at
  WHEN NOT MATCHED THEN INSERT (
    request_id, clan_tag, request_status, recovery_status, priority,
    activation_started_at, months_from, months_to, max_requests,
    max_429_retries, attempt_count, created_at, updated_at
  ) VALUES (
    s.request_id, s.clan_tag, s.request_status, s.recovery_status,
    s.priority, s.activation_started_at, s.months_from, s.months_to,
    s.max_requests, s.max_429_retries, s.attempt_count,
    s.created_at, s.updated_at
  )
`;

const normalizeTag = (value) => {
  const raw = typeof value === "string" ? value.trim().toUpperCase() : "";
  const tag = "#" + raw.replace(/^#/, "");
  return /^#[0289PYLQGRJCUV]{3,12}$/.test(tag) ? tag : null;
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
  return result.success === true;
}

async function handleActivate(request, env) {
  if (!await authorized(request, env.COC_ACTIVATION_TOKEN)) {
    return json({ error: "unauthorized" }, 401);
  }

  let body;
  try { body = await request.json(); } catch { return Response.json({ error: "invalid_json" }, { status: 400, headers }); }

  const tag = normalizeTag(body?.clan_tag);
  if (!tag) return json({ error: "invalid_tag" }, 400);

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
    const runStatement = async (statement) => {
      const response = await fetch(`${host}/api/2.0/sql/statements/`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${env.DATABRICKS_TOKEN}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          statement,
          warehouse_id: env.COC_DATABRICKS_WAREHOUSE_ID,
          parameters: [{ name: "clan_tag", value: tag }],
          wait_timeout: "30s",
          on_wait_timeout: "CANCEL",
        }),
        signal: AbortSignal.timeout(35000),
      });
      return response.ok && (await response.json()).status?.state === "SUCCEEDED";
    };

    if (await runStatement(activateClan(catalog))) {
      let registered = false;
      for (let attempt = 0; attempt < 3 && !registered; attempt++) {
        try {
          registered = await runStatement(registerRecovery(catalog, recoveryLookback(env)));
        } catch { registered = false; }
      }
      return json({ status: "active", clan_tag: tag, recovery: registered ? "registered" : "pending" });
    }
  } catch {
    return json({ status: "retry", upstream }, 503);
  }
  return json({ status: "retry", upstream }, 503);
}

function cors(env) {
  const origin = env.PUBLIC_SITE_ORIGIN || "https://clanreport.net";
  return {
    "Access-Control-Allow-Origin": origin,
    "Vary": "Origin",
  };
}

async function handlePublicRequest(request, env) {
  const headers = cors(env);
  if (!env.REQUESTS_DB) return Response.json({ status: "unavailable" }, { status: 503, headers });

  let body;
  try { body = await request.json(); } catch { return json({ error: "invalid_json" }, 400); }

  const tag = normalizeTag(body?.clan_tag);
  const requestType = REQUEST_TYPES.has(body?.request_type) ? body.request_type : null;
  const contact = typeof body?.contact === "string" ? body.contact.trim().slice(0, 120) : "";
  const comment = typeof body?.comment === "string" ? body.comment.trim().slice(0, 500) : "";
  const turnstileToken = typeof body?.turnstile_token === "string" ? body.turnstile_token : "";

  if (!tag || !requestType) return Response.json({ error: "invalid_request" }, { status: 400, headers });

  const ip = request.headers.get("CF-Connecting-IP") || "";
  const ipHash = ip ? await sha256(`clanreport:${ip}`) : "unknown";

  const turnstileOk = await verifyTurnstile(env, turnstileToken, ip);
  if (!turnstileOk) return Response.json({ error: "verification_failed" }, { status: 400, headers });

  // Dedup/rate limit: same tag+type in 24h, or same IP too many requests.
  const recent = await env.REQUESTS_DB.prepare(
    `SELECT COUNT(*) AS n FROM public_requests
     WHERE clan_tag = ?1 AND request_type = ?2 AND created_at > datetime('now', '-24 hours')`
  ).bind(tag, requestType).first();
  if ((recent?.n ?? 0) > 0) {
    return Response.json({ status: "received", clan_tag: tag, deduped: true }, { headers });
  }

  const ipRecent = await env.REQUESTS_DB.prepare(
    `SELECT COUNT(*) AS n FROM public_requests
     WHERE ip_hash = ?1 AND created_at > datetime('now', '-1 hour')`
  ).bind(ipHash).first();
  if ((ipRecent?.n ?? 0) >= 10) {
    return Response.json({ error: "rate_limited" }, { status: 429, headers });
  }

  const id = crypto.randomUUID();
  await env.REQUESTS_DB.prepare(
    `INSERT INTO public_requests
      (id, clan_tag, request_type, contact, comment, status, created_at, ip_hash, turnstile_ok)
     VALUES (?1, ?2, ?3, ?4, ?5, 'received', datetime('now'), ?6, 1)`
  ).bind(id, tag, requestType, contact || null, comment || null, ipHash).run();

  return Response.json({ status: "received", clan_tag: tag }, { headers });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "POST" && url.pathname === "/activate") {
      return handleActivate(request, env);
    }
    if (request.method === "POST" && url.pathname === "/request") {
      return handlePublicRequest(request, env);
    }
    if (request.method === "OPTIONS" && url.pathname === "/request") {
      return new Response(null, { status: 204, headers: {
        "Access-Control-Allow-Origin": env.PUBLIC_SITE_ORIGIN || "https://clanreport.net",
        "Access-Control-Allow-Methods": "POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type",
        "Access-Control-Max-Age": "86400",
      }});
    }
    return json({ error: "not_found" }, 404);
  },
};
