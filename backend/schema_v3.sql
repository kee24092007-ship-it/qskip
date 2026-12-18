CREATE TABLE IF NOT EXISTS users (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  email      VARCHAR(160) NOT NULL,
  role       VARCHAR(10) NOT NULL CHECK (role IN ('guest', 'staff')),
  created_at TIMESTAMPTZ DEFAULT now(),
  UNIQUE (email, role)
);

ALTER TABLE shops
  ADD COLUMN IF NOT EXISTS shop_type        VARCHAR(60) DEFAULT 'Retail / Other',
  ADD COLUMN IF NOT EXISTS address          TEXT,
  ADD COLUMN IF NOT EXISTS peak_hours       VARCHAR(120) DEFAULT '5:00 PM – 8:00 PM',
  ADD COLUMN IF NOT EXISTS festive_days     TEXT[] DEFAULT '{}',
  ADD COLUMN IF NOT EXISTS peak_mode_active BOOLEAN DEFAULT false,
  ADD COLUMN IF NOT EXISTS services_json    JSONB DEFAULT '[]'::jsonb;

ALTER TABLE queue_tokens
  ADD COLUMN IF NOT EXISTS cancel_reason    VARCHAR(160),
  ADD COLUMN IF NOT EXISTS bill_amount      INT,
  ADD COLUMN IF NOT EXISTS payment_status   VARCHAR(16) NOT NULL DEFAULT 'none'
    CHECK (payment_status IN ('none', 'pending', 'paid')),
  ADD COLUMN IF NOT EXISTS payment_method   VARCHAR(32),
  ADD COLUMN IF NOT EXISTS payment_order_id VARCHAR(80),
  ADD COLUMN IF NOT EXISTS paid_at          TIMESTAMPTZ;
