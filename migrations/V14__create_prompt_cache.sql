CREATE TABLE prompt_cache (
  id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
  cache_key     TEXT        NOT NULL UNIQUE,
  model         TEXT        NOT NULL,
  input_tokens  INTEGER     NOT NULL,
  output_tokens INTEGER     NOT NULL,
  response      JSONB       NOT NULL,
  cost_usd      REAL        NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  expires_at    TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '24 hours',
  hit_count     INTEGER     NOT NULL DEFAULT 0,
  tenant_id     UUID        NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001'
);

CREATE INDEX idx_prompt_cache_key ON prompt_cache(cache_key);
CREATE INDEX idx_prompt_cache_expires ON prompt_cache(expires_at);
