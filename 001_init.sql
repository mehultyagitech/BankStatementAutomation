-- transaction_batches tracks each webhook payload we receive.
-- batch_id is the external API's dedup key — we use it to skip replays.
CREATE TABLE IF NOT EXISTS transaction_batches (
  id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  batch_id      VARCHAR(128) NOT NULL UNIQUE,  -- from the banking API
  account_id    VARCHAR(128) NOT NULL,
  status        ENUM('processing', 'completed', 'failed') NOT NULL DEFAULT 'processing',
  txn_count     INT DEFAULT 0,
  created_at    DATETIME NOT NULL,
  completed_at  DATETIME,
  INDEX idx_account (account_id),
  INDEX idx_status (status)
);

-- transactions is the ledger. transaction_id is globally unique per the banking API.
-- UNIQUE constraint is our hard idempotency guard — even if worker logic breaks,
-- the DB will reject a duplicate insert.
CREATE TABLE IF NOT EXISTS transactions (
  id              BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  transaction_id  VARCHAR(128) NOT NULL UNIQUE,  -- from the banking API
  account_id      VARCHAR(128) NOT NULL,
  amount          DECIMAL(18, 4) NOT NULL,        -- positive = credit, negative = debit
  running_balance DECIMAL(18, 4),                 -- recalculated after each batch
  currency        CHAR(3) NOT NULL DEFAULT 'PHP',
  description     VARCHAR(512),
  category        VARCHAR(64),
  transacted_at   DATETIME NOT NULL,
  batch_id        VARCHAR(128) NOT NULL,
  created_at      DATETIME NOT NULL,
  INDEX idx_account_date (account_id, transacted_at),
  INDEX idx_batch (batch_id)
);
