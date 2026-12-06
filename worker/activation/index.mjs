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
            const response = await fetch(`${host}/api/2.0/sql/statements/`, {
                method: "POST",
                headers: {
                    Authorization: `Bearer ${env.DATABRICKS_TOKEN}`,
                    "Content-Type": "application/json",
                },
                body: JSON.stringify({
                    statement: activateClan(catalog),
                    warehouse_id: env.COC_DATABRICKS_WAREHOUSE_ID,
                    parameters: [{ name: "clan_tag", value: tag }],
                    wait_timeout: "30s",
                    on_wait_timeout: "CANCEL",
                }),
                signal: AbortSignal.timeout(35000),
            });
            if (response.ok && (await response.json()).status?.state === "SUCCEEDED") {
                return Response.json({ status: "active", clan_tag: tag });
            }
        } catch {
            return Response.json({ status: "retry", upstream }, { status: 503 });
        }
        return Response.json({ status: "retry", upstream }, { status: 503 });
    },
};
