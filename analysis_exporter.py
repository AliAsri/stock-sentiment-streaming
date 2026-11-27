# analysis_exporter.py
import pandas as pd
from sqlalchemy import create_engine
from statsmodels.tsa.stattools import grangercausalitytests, adfuller
import time
from prometheus_client import start_http_server, Gauge
import os

# --- Configuration ---
# FIX: Use the Docker service name 'postgres_db'
DB_CONNECTION_STR = os.getenv("DB_CONNECTION_STR", "postgresql://sparkuser:change_me@localhost:5432/stock_data")
POLLING_INTERVAL_SECONDS = 120  # Run analysis every 5 minutes
ANALYSIS_PORT = 8002  # Port for this exporter to run on
# --- FIX: Define all symbols to track ---
SYMBOLS_TO_TRACK = ['GOOGL', 'AMZN', 'TSLA', 'NVDA', 'MSFT', 'AAPL']

# --- Prometheus Metrics Setup ---
# A Gauge to hold the p-value from the Granger test. The label will be the symbol.
GRANGER_P_VALUE = Gauge('granger_causality_p_value', 'P-value from the Granger causality test for sentiment causing price.', ['symbol'])


def run_analysis_and_export():
    """Fetches all data, runs the full analysis for each symbol, and exports the p-value."""
    print("--- Running periodic analysis ---")
    try:
        db_engine = create_engine(DB_CONNECTION_STR)
        df_sentiment_raw = pd.read_sql_query('SELECT * FROM news_sentiment', con=db_engine)
        df_prices_raw = pd.read_sql_query('SELECT * FROM stock_prices', con=db_engine)
        print(f"Loaded {len(df_sentiment_raw)} sentiment records and {len(df_prices_raw)} price records.")

        # --- Process Sentiment Data ---
        sentiment_map = {'positive': 1, 'neutral': 0, 'negative': -1}
        df_sentiment_raw['sentiment_score'] = df_sentiment_raw['sentiment'].str.lower().map(sentiment_map)
        df_sentiment_raw.rename(columns={'published_at': 'timestamp'}, inplace=True)
        df_sentiment_raw.dropna(subset=['timestamp', 'sentiment_score'], inplace=True)
        df_sentiment_raw['timestamp'] = pd.to_datetime(df_sentiment_raw['timestamp'])
        df_sentiment_raw.set_index('timestamp', inplace=True)
        df_daily_sentiment = df_sentiment_raw.groupby('symbol')['sentiment_score'].resample('D').mean().dropna()

        # --- Process Price Data ---
        df_prices_raw.rename(columns={'price_at': 'timestamp'}, inplace=True)
        df_prices_raw.dropna(subset=['timestamp', 'price'], inplace=True)
        df_prices_raw['timestamp'] = pd.to_datetime(df_prices_raw['timestamp'])
        df_prices_raw.set_index('timestamp', inplace=True)
        df_daily_prices = df_prices_raw.groupby('symbol')['price'].resample('D').last().dropna()

        # --- FIX: Loop through each symbol to perform analysis ---
        for symbol in SYMBOLS_TO_TRACK:
            print(f"\n--- Analyzing data for symbol: {symbol} ---")
            sentiment_data_raw = df_daily_sentiment[df_daily_sentiment.index.get_level_values('symbol') == symbol]
            price_data_raw = df_daily_prices[df_daily_prices.index.get_level_values('symbol') == symbol]
            sentiment_data = sentiment_data_raw.reset_index(level=0, drop=True)
            price_data = price_data_raw.reset_index(level=0, drop=True)

            if sentiment_data.empty or price_data.empty:
                print(f"Not enough data for {symbol} to create a date range.")
                continue

            full_date_range = pd.date_range(start=min(sentiment_data.index.min(), price_data.index.min()),
                                            end=max(sentiment_data.index.max(), price_data.index.max()),
                                            freq='D')

            sentiment_data = sentiment_data.reindex(full_date_range).ffill()
            price_data = price_data.reindex(full_date_range).ffill()
            df_analysis = pd.concat([sentiment_data, price_data], axis=1).dropna()

            if len(df_analysis) < 5:
                print(f"Not enough overlapping data points for {symbol}.")
                continue

            is_price_stationary = adfuller(df_analysis['price'])[1] <= 0.05
            is_sentiment_stationary = adfuller(df_analysis['sentiment_score'])[1] <= 0.05
            df_test = pd.DataFrame()
            df_test['sentiment'] = df_analysis['sentiment_score'].diff() if not is_sentiment_stationary else df_analysis['sentiment_score']
            df_test['price'] = df_analysis['price'].diff() if not is_price_stationary else df_analysis['price']
            df_test.dropna(inplace=True)

            if len(df_test) < 5:
                print(f"Not enough data points for {symbol} after processing.")
                continue

            # --- Perform Test and Extract P-Value ---
            max_lag = min(4, (len(df_test) // 2) - 1)
            if max_lag > 0:
                test_result = grangercausalitytests(df_test[['price', 'sentiment']], maxlag=max_lag, verbose=False)
                p_value = test_result[1][0]['ssr_ftest'][1]
                print(f"Granger causality p-value for {symbol} is: {p_value}")
                # EXPORT THE P-VALUE TO PROMETHEUS using the correct label
                GRANGER_P_VALUE.labels(symbol=symbol).set(p_value)
            else:
                print(f"Cannot run Granger test for {symbol}, not enough observations.")

    except Exception as e:
        print(f"An error occurred during analysis: {e}")


if __name__ == '__main__':
    start_http_server(ANALYSIS_PORT)
    print(f"Analysis exporter started on port {ANALYSIS_PORT}.")

    while True:
        run_analysis_and_export()
        print(f"\nWaiting for {POLLING_INTERVAL_SECONDS} seconds before next run...")
        time.sleep(POLLING_INTERVAL_SECONDS)