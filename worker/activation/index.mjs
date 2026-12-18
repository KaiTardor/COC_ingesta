const recoveryLookback = (env) => {
    const value = Number.parseInt(env.COC_RECOVERY_LOOKBACK_MONTHS ?? "3", 10);
    return Number.isInteger(value) && value >= 1 && value <= 24 ? value : 3;
};

const registerRecovery = (catalog, lookback) => `
    MERGE INTO ${catalog}.control.clan_war_recovery_requests AS t
    USING (
        SELECT
            concat('chw-', upper(replace(:clan_tag, '#', ''))) AS request_id,
            :clan_tag AS clan_tag,
            'QUEUED' AS request_status,
            'pending' AS recovery_status,
            1 AS priority,
            null AS not_before_at,
            current_timestamp() AS activation_started_at,
            date_format(add_months(current_date(), -${lookback}), 'yyyy-MM') AS months_from,
            date_format(add_months(current_date(), -1), 'yyyy-MM') AS months_to,
            3000 AS max_requests,
            2 AS max_429_retries,
            null AS warlog_from,
            0 AS attempt_count,
            null AS last_attempt_at,
            null AS next_attempt_at,
            null AS last_error_code,
            null AS last_error_message,
            null AS run_id,
            null AS claim_expires_at,
            null AS last_recovered_month,
            current_timestamp() AS created_at,
            current_timestamp() AS updated_at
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

const activateClan = (catalog) => `
    MERGE INTO ${catalog}.control.clan_tracking AS t
    USING (
        SELECT :clan_tag AS clan_tag, current_timestamp() AS started_at
    ) AS s
    ON t.clan_tag = s.clan_tag
    WHEN MATCHED AND NOT coalesce(t.manual_tracking, false)
        AND (t.tracking_status <> 'ACTIVE' OR t.tracking_until <= s.started_at)
        THEN UPDATE SET
            tracking_status = 'ACTIVE',
            priority = 1,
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

async function authorized(request, token) {
    const header = request.headers.get("Authorization");
    if (!token || !header?.startsWith("Bearer ")) return false;

    const encoder = new TextEncoder();
    const [expected, supplied] = await Promise.all(
        [token, header.slice(7)].map((value) =>
            crypto.subtle.digest("SHA-256", encoder.encode(value))
        )
    );
    return crypto.subtle.timingSafeEqual(expected, supplied);
}

export default {
    async fetch(request, env) {
        if (request.method !== "POST" || new URL(request.url).pathname !== "/activate") {
            return Response.json({ error: "not_found" }, { status: 404 });
        }
        if (!await authorized(request, env.COC_ACTIVATION_TOKEN)) {
            return Response.json({ error: "unauthorized" }, { status: 401 });
        }

        let body;
        try {
            body = await request.json();
        } catch {
            return Response.json({ error: "invalid_json" }, { status: 400 });
        }

        const rawTag = typeof body?.clan_tag === "string" ? body.clan_tag.trim().toUpperCase() : "";
        const tag = "#" + rawTag.replace(/^#/, "");
        if (!/^#[0289PYLQGRJCUV]{1,31}$/.test(tag)) {
            return Response.json({ error: "invalid_tag" }, { status: 400 });
        }

        const catalog = env.COC_ACTIVATION_CATALOG ?? "dev_coc";
        if (catalog !== "dev_coc" && catalog !== "pro_coc") {
            return Response.json({ status: "retry", upstream: "configuration" }, { status: 503 });
        }

        let upstream = "clash_api";
        try {
            const apiBase = (env.COC_API_BASE_URL ?? "https://api.clashofclans.com/v1").replace(/\/+$/, "");
            const clan = await fetch(`${apiBase}/clans/${encodeURIComponent(tag)}`, {
                headers: { Authorization: `Bearer ${env.COC_API_TOKEN}` },
                signal: AbortSignal.timeout(10000),
            });
            if (clan.status === 404) {
                return Response.json({ status: "not_found", clan_tag: tag }, { status: 404 });
            }
            if (!clan.ok) {
                return Response.json({ status: "retry", upstream }, { status: 503 });
            }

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
                // Registro idempotente (MERGE): reintenta si otra activación
                // concurrente del mismo clan provoca un conflicto de escritura.
                let registered = false;
                for (let attempt = 0; attempt < 3 && !registered; attempt++) {
                    try {
                        registered = await runStatement(
                            registerRecovery(catalog, recoveryLookback(env))
                        );
                    } catch {
                        registered = false;
                    }
                }
                return Response.json({
                    status: "active",
                    clan_tag: tag,
                    recovery: registered ? "registered" : "pending",
                });
            }
        } catch {
            return Response.json({ status: "retry", upstream }, { status: 503 });
        }
        return Response.json({ status: "retry", upstream }, { status: 503 });
    },
};
