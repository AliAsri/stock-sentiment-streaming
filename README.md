# Real-time stock sentiment pipeline — Kafka, Spark Structured Streaming, FinBERT, PostgreSQL, Grafana

Personal data engineering project: stream financial news and stock prices, score news sentiment with a pre-trained
FinBERT model, store both in PostgreSQL and monitor them in Grafana.

![Architecture](docs/project%20diagram.PNG)

## Architecture

1. **Producers** — `news_producer.py` (NewsAPI) and `stock_price_producer.py` (Finnhub) publish to two Kafka topics
   for 6 tickers: GOOGL, AMZN, TSLA, NVDA, MSFT, AAPL.
2. **Spark Structured Streaming** — `stream_processor.py` parses news, calls the sentiment API and writes batches to
   PostgreSQL (JDBC, 30-second micro-batches); `price_processor.py` writes prices.
3. **Sentiment service** — `sentiment_service.py`: FastAPI service exposing `/analyze` and `/health` with the
   pre-trained `ProsusAI/finbert` model (no fine-tuning).
4. **Analytics and monitoring** — `metrics_exporter.py` and `analysis_exporter.py` (ADF stationarity test and Granger
   test) expose metrics to Prometheus; dashboards in Grafana.

![Dashboard](docs/dashboard.PNG)

## Run

```powershell
Copy-Item .env.example .env      # then fill in your own keys and passwords
docker compose up -d --build     # Kafka, Zookeeper, PostgreSQL, sentiment API, exporters, Prometheus, Grafana
python news_producer.py
python stock_price_producer.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.6.0 stream_processor.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.6.0 price_processor.py
```

All credentials are read from environment variables (`NEWS_API_KEY`, `FINNHUB_API_KEY`, `DB_CONNECTION_STR`,
`POSTGRES_PASSWORD`, `GF_ADMIN_PASSWORD`).

## Limits

- Producers and Spark jobs run on the host; the other services run in Docker.
- No throughput or latency benchmark yet; 30 s is the configured trigger, not a measured latency.
- `historical_data_generator.py` creates synthetic history for demos: Granger results on it are not financial findings.
- Failed sentiment calls default to `neutral` and should be monitored separately.

## Stack

Python · Apache Kafka · PySpark Structured Streaming · FastAPI · PyTorch / Transformers (FinBERT) · PostgreSQL ·
Prometheus · Grafana · Docker Compose

## Author

Mohamed-Ali ASRI — [LinkedIn](https://linkedin.com/in/mohamed-ali-asri)
