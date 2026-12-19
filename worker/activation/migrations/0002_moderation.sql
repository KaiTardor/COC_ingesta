ALTER TABLE public_requests ADD COLUMN approved_at TEXT;
ALTER TABLE public_requests ADD COLUMN resolved_at TEXT;
ALTER TABLE public_requests ADD COLUMN claim_owner TEXT;
ALTER TABLE public_requests ADD COLUMN claim_until TEXT;

-- Hashes from the first implementation were not keyed.
UPDATE public_requests SET ip_hash = NULL;

CREATE INDEX IF NOT EXISTS idx_public_requests_status_time
  ON public_requests(status, created_at, id);
