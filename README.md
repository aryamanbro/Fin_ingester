# FinSent: Financial Sentiment Backend (Fin_ingester)

The FastAPI backend and ingestion pipelines behind the **[FinSent Dashboard](https://finsent-gules.vercel.app/dashboard)**, a real-time stock and crypto dashboard that combines price data, news sentiment and search-interest trends.

## Architecture

```
GitHub Actions (cron) ──POST──▶ FastAPI /tasks/* ──▶ ingest_prices.py ─┐
                                                     ingest_news.py ───┼──▶ PostgreSQL + TimescaleDB
                                                     ingest_trends.py ─┘          (hypertables)
                                                                                     │
React + TypeScript dashboard (Vercel) ◀──── REST API (/api/v1/*) ◀──────────────────┘
```

- **Prices**: stock and crypto price history, ingested every 4 hours
- **News + sentiment**: company and crypto news from Finnhub, each headline scored with **FinBERT** (`ProsusAI/finbert` via Hugging Face Inference), ingested hourly
- **Trends**: Google Trends search interest via `pytrends`, ingested daily
- Time-series data lives in **TimescaleDB hypertables**, which keeps chart queries over long timeframes fast

## API

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/v1/live-price?symbol=` | Latest price for a symbol |
| GET | `/api/v1/chart-data?symbol=&timeframe=1Y` | Price and sentiment series for the chart |
| GET | `/api/v1/positive-news?symbol=` | Most positive recent headlines |
| GET | `/api/v1/negative-news?symbol=` | Most negative recent headlines |
| GET | `/api/v1/search?query=` | Search tracked symbols |
| POST | `/api/v1/add-symbol` | Track a new symbol (admin header required) |
| POST | `/api/v1/tasks/run-{prices,news,trends}` | Trigger ingestion (task-secret header required) |
| GET | `/ping` | Health check |

## Run locally

```bash
pip install -r requirements.txt
# create a .env file with the variables below
uvicorn main:app --reload
```

| Variable | Purpose |
|---|---|
| `DATABASE_URL` | PostgreSQL connection string (TimescaleDB extension enabled) |
| `FINNHUB_API_KEY` | News and quote data |
| `FMP_API_KEY`, `CG_API_KEY` | Stock / crypto price data |
| `TASK_SECRET_KEY` | Protects the ingestion task endpoints |
| `ADMIN_PASSWORD` | Protects `/add-symbol` |

## Stack
Python · FastAPI · PostgreSQL · TimescaleDB · psycopg2 · Finnhub · FinBERT · pytrends · GitHub Actions · Render
