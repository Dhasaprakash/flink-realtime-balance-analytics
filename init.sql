CREATE TABLE IF NOT EXISTS account_balance (
  account_id VARCHAR(50) PRIMARY KEY,
  current_balance DOUBLE PRECISION DEFAULT 0
);

CREATE TABLE IF NOT EXISTS account_avg_balance (
  account_id VARCHAR(50),
  period VARCHAR(20),
  avg_balance DOUBLE PRECISION,
  window_start BIGINT,
  window_end BIGINT,
  PRIMARY KEY (account_id, period)
);
