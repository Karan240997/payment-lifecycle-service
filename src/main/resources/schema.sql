CREATE TABLE IF NOT EXISTS merchants (id VARCHAR(48) PRIMARY KEY);
INSERT INTO merchants(id) SELECT 'demo-merchant' WHERE NOT EXISTS (SELECT 1 FROM merchants WHERE id='demo-merchant');
CREATE TABLE IF NOT EXISTS payment_intent_locks (
  merchant VARCHAR(48) NOT NULL REFERENCES merchants(id), kind VARCHAR(16) NOT NULL, idem_key VARCHAR(96) NOT NULL,
  PRIMARY KEY (merchant,kind,idem_key)
);
CREATE TABLE IF NOT EXISTS payments (
  merchant VARCHAR(48) NOT NULL REFERENCES merchants(id), id VARCHAR(48) NOT NULL,
  currency CHAR(3) NOT NULL CHECK (currency IN ('USD','EUR')),
  authorized BIGINT NOT NULL DEFAULT 0,
  captured BIGINT NOT NULL DEFAULT 0,
  refunded BIGINT NOT NULL DEFAULT 0,
  capture_held BIGINT NOT NULL DEFAULT 0,
  refund_held BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (merchant,id),
  CHECK (authorized >= 0 AND captured >= 0 AND refunded >= 0 AND capture_held >= 0 AND refund_held >= 0),
  CHECK (captured + capture_held <= authorized AND refunded + refund_held <= captured)
);
CREATE TABLE IF NOT EXISTS operations (
  id VARCHAR(40) PRIMARY KEY, merchant VARCHAR(48) NOT NULL, payment VARCHAR(48) NOT NULL,
  kind VARCHAR(16) NOT NULL, idem_key VARCHAR(96) NOT NULL, fingerprint CHAR(64) NOT NULL,
  currency CHAR(3) NOT NULL, minor BIGINT NOT NULL CHECK (minor > 0),
  operation_state VARCHAR(12) NOT NULL CHECK (operation_state IN ('PENDING','SUCCEEDED')),
  UNIQUE(merchant,kind,idem_key), FOREIGN KEY(merchant,payment) REFERENCES payments(merchant,id)
);
CREATE TABLE IF NOT EXISTS processor_effects (
  id VARCHAR(40) PRIMARY KEY, fingerprint CHAR(64) NOT NULL, minor BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS ledger (
  operation_id VARCHAR(40) NOT NULL REFERENCES operations(id), line INTEGER NOT NULL CHECK (line IN (1,2)),
  currency CHAR(3) NOT NULL, account VARCHAR(32) NOT NULL, signed_minor BIGINT NOT NULL CHECK (signed_minor <> 0),
  PRIMARY KEY(operation_id,line)
);
CREATE TABLE IF NOT EXISTS outbox (
  event_id VARCHAR(40) PRIMARY KEY REFERENCES operations(id),
  acknowledged BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE TABLE IF NOT EXISTS inbox (
  event_id VARCHAR(40) PRIMARY KEY, received_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
-- Additive migration for existing files/databases created before lease support.
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lease_token VARCHAR(36);
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lease_until TIMESTAMP WITH TIME ZONE;
CREATE INDEX IF NOT EXISTS outbox_ready ON outbox(acknowledged,event_id);
CREATE INDEX IF NOT EXISTS operations_payment ON operations(merchant,payment,operation_state);
