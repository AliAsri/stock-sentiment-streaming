import os
# analysis.py
import pandas as pd
from sqlalchemy import create_engine
from statsmodels.tsa.stattools import grangercausalitytests, adfuller
import numpy as np

# --- Database Connection ---
db_connection_str = os.getenv("DB_CONNECTION_STR", "postgresql://sparkuser:change_me@localhost:5432/stock_data")
db_engine = create_engine(db_connection_str)

print("Loading data from PostgreSQL...")
try:
    df_sentiment_raw = pd.read_sql_query('SELECT * FROM news_sentiment', con=db_engine)
    df_prices_raw = pd.read_sql_query('SELECT * FROM stock_prices', con=db_engine)
    print(f"Loaded {len(df_sentiment_raw)} sentiment records and {len(df_prices_raw)} price records.")
except Exception as e:
    print(f"Could not load data from the database. Error: {e}")
    exit()

# --- Process Sentiment Data ---
# Convert sentiment labels to numerical scores
sentiment_map = {'positive': 1, 'neutral': 0, 'negative': -1}
df_sentiment_raw['sentiment_score'] = df_sentiment_raw['sentiment'].str.lower().map(sentiment_map)
df_sentiment_raw.rename(columns={'published_at': 'timestamp'}, inplace=True)
df_sentiment_raw.dropna(subset=['timestamp', 'sentiment_score'], inplace=True)
df_sentiment_raw['timestamp'] = pd.to_datetime(df_sentiment_raw['timestamp'])
df_sentiment_raw.set_index('timestamp', inplace=True)

# Resample sentiment to get a daily average score
df_daily_sentiment = df_sentiment_raw.groupby('symbol')['sentiment_score'].resample('D').mean().dropna()

# --- Process Price Data ---
df_prices_raw.rename(columns={'price_at': 'timestamp'}, inplace=True)
df_prices_raw.dropna(subset=['timestamp', 'price'], inplace=True)
df_prices_raw['timestamp'] = pd.to_datetime(df_prices_raw['timestamp'])
df_prices_raw.set_index('timestamp', inplace=True)

# Resample prices to get the last price for each day
df_daily_prices = df_prices_raw.groupby('symbol')['price'].resample('D').last().dropna()

# --- Join Data and Analyze per Symbol ---
all_symbols = df_daily_prices.index.get_level_values('symbol').unique()

for symbol in all_symbols:
    print(f"\n--- Analyzing data for symbol: {symbol} ---")

    # Select the data for the current symbol
    sentiment_data_raw = df_daily_sentiment[df_daily_sentiment.index.get_level_values('symbol') == symbol]
    price_data_raw = df_daily_prices[df_daily_prices.index.get_level_values('symbol') == symbol]

    # Drop the 'symbol' level from the index to work with a simple time series
    sentiment_data = sentiment_data_raw.reset_index(level=0, drop=True)
    price_data = price_data_raw.reset_index(level=0, drop=True)

    # --- FIX: FORWARD-FILL TO HANDLE SPARSE DATA ---
    # This section creates a complete daily date range and fills missing values
    # by carrying the last known value forward. This helps create overlapping data.
    if sentiment_data.empty or price_data.empty:
        print("Not enough data to create a date range.")
        continue

    full_date_range = pd.date_range(start=min(sentiment_data.index.min(), price_data.index.min()),
                                    end=max(sentiment_data.index.max(), price_data.index.max()),
                                    freq='D')

    # FIX: Add parentheses to call the ffill method
    sentiment_data = sentiment_data.reindex(full_date_range).ffill()
    price_data = price_data.reindex(full_date_range).ffill()  # Also add here for consistency