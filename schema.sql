-- FinSent schema (reconstructed from Fin_ingester queries)
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS tracked_symbols (
  symbol TEXT PRIMARY KEY,
  type   TEXT NOT NULL DEFAULT 'stock'
);

CREATE TABLE IF NOT EXISTS prices (
  time   TIMESTAMPTZ NOT NULL,
  symbol TEXT NOT NULL,
  price  DOUBLE PRECISION,
  volume DOUBLE PRECISION,
  PRIMARY KEY (time, symbol)
);
SELECT create_hypertable('prices', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS news_articles (
  time            TIMESTAMPTZ NOT NULL,
  symbol          TEXT,
  headline        TEXT,
  source_name     TEXT,
  sentiment_score DOUBLE PRECISION,
  url             TEXT,
  finnhub_id      BIGINT,
  UNIQUE (finnhub_id, time)
);
SELECT create_hypertable('news_articles', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS google_trends (
  time   TIMESTAMPTZ NOT NULL,
  symbol TEXT NOT NULL,
  score  INTEGER,
  PRIMARY KEY (time, symbol)
);
SELECT create_hypertable('google_trends', 'time', if_not_exists => TRUE);

INSERT INTO tracked_symbols (symbol, type) VALUES
  ('TSLA','stock'), ('AAPL','stock'), ('NVDA','stock'), ('MSFT','stock'),
  ('GOOGL','stock'), ('AMZN','stock'), ('BTC','crypto'), ('ETH','crypto')
ON CONFLICT (symbol) DO NOTHING;
