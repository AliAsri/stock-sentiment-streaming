# metrics_exporter.py - FIXED VERSION
import time
from prometheus_client import start_http_server, Gauge
from sqlalchemy import create_engine
import pandas as pd
import os

# --- Configuration ---
# FIX: Use the Docker service name 'postgres_db'
DB_CONNECTION_STR = os.getenv("DB_CONNECTION_STR", "postgresql://sparkuser:change_me@localhost:5432/stock_data")
POLLING_INTERVAL_SECONDS = 15

# You can adjust this timeframe based on your needs
SENTIMENT_TIMEFRAME_HOURS = 48  # Look back 48 hours instead of 24

# --- Prometheus Metrics Setup ---
AVG_SENTIMENT_GAUGE = Gauge('avg_sentiment_score', 'Average sentiment score per stock symbol.', ['symbol'])
LATEST_PRICE_GAUGE = Gauge('latest_stock_price', 'Latest price per stock symbol.', ['symbol'])
# Optional: Add a gauge to track how many sentiment records were found
SENTIMENT_RECORDS_GAUGE = Gauge('sentiment_records_count', 'Number of sentiment records used for calculation.',
                                ['symbol'])


def fetch_data():
    """Retrieve data from PostgreSQL and update metrics."""
    print("Fetching data from PostgreSQL...")
    try:
        db_engine = create_engine(DB_CONNECTION_STR)

        # --- Sentiment Data with Flexible Timeframe ---
        print(f"Fetching sentiment data from last {SENTIMENT_TIMEFRAME_HOURS} hours...")
        df_sentiment = pd.read_sql_query(f"""
            SELECT symbol, 
                   AVG(CASE sentiment 
                       WHEN 'positive' THEN 1 
                       WHEN 'negative' THEN -1 
                       ELSE 0 END) as avg_score,
                   COUNT(*) as record_count
            FROM news_sentiment
            WHERE published_at > NOW() - INTERVAL '{SENTIMENT_TIMEFRAME_HOURS} hours'
            GROUP BY symbol
        """, con=db_engine)

        if len(df_sentiment) > 0:
            for index, row in df_sentiment.iterrows():
                AVG_SENTIMENT_GAUGE.labels(symbol=row['symbol']).set(row['avg_score'])
                SENTIMENT_RECORDS_GAUGE.labels(symbol=row['symbol']).set(row['record_count'])
            print(f"Updated sentiment metrics for {len(df_sentiment)} symbols.")
        else:
            print(f"No sentiment data found in last {SENTIMENT_TIMEFRAME_HOURS} hours.")
            # Fallback: try last 7 days
            print("Trying fallback: last 7 days...")
            df_sentiment_fallback = pd.read_sql_query("""
                SELECT symbol, 
                       AVG(CASE sentiment 
                           WHEN 'positive' THEN 1 
                           WHEN 'negative' THEN -1 
                           ELSE 0 END) as avg_score,
                       COUNT(*) as record_count
                FROM news_sentiment
                WHERE published_at > NOW() - INTERVAL '7 days'
                GROUP BY symbol
            """, con=db_engine)

            if len(df_sentiment_fallback) > 0:
                for index, row in df_sentiment_fallback.iterrows():
                    AVG_SENTIMENT_GAUGE.labels(symbol=row['symbol']).set(row['avg_score'])
                    SENTIMENT_RECORDS_GAUGE.labels(symbol=row['symbol']).set(row['record_count'])
                print(f"Updated sentiment metrics using 7-day fallback for {len(df_sentiment_fallback)} symbols.")
            else:
                print("No sentiment data found even in last 7 days!")

        # --- Price Data ---
        df_prices = pd.read_sql_query("""
            SELECT DISTINCT ON (symbol) symbol, price
            FROM stock_prices
            ORDER BY symbol, price_at DESC
        """, con=db_engine)

        for index, row in df_prices.iterrows():
            LATEST_PRICE_GAUGE.labels(symbol=row['symbol']).set(row['price'])
        print(f"Updated price metrics for {len(df_prices)} symbols.")

    except Exception as e:
        print(f"Error fetching data: {e}")


if __name__ == '__main__':
    # Start the metrics server
    start_http_server(8001)
    print("Metrics exporter started on port 8001.")
    print(f"Using sentiment timeframe: {SENTIMENT_TIMEFRAME_HOURS} hours")

    while True:
        fetch_data()
        time.sleep(POLLING_INTERVAL_SECONDS)