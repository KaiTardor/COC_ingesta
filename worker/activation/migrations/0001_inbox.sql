CREATE TABLE IF NOT EXISTS public_requests (
  id TEXT PRIMARY KEY,
  clan_tag TEXT NOT NULL,
  request_type TEXT NOT NULL,
  contact TEXT,
  comment TEXT,
  status TEXT NOT NULL DEFAULT 'received',
  created_at TEXT NOT NULL,
  ip_hash TEXT,
  turnstile_ok INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_public_requests_tag_time
  ON public_requests(clan_tag, request_type, created_at);
CREATE INDEX IF NOT EXISTS idx_public_requests_ip_time
  ON public_requests(ip_hash, created_at);
