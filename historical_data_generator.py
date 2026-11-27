import os
# historical_data_generator.py
import pandas as pd
from sqlalchemy import create_engine
from datetime import datetime, timedelta
import random

# --- Configuration ---
DB_CONNECTION_STR = os.getenv("DB_CONNECTION_STR", "postgresql://sparkuser:change_me@localhost:5432/stock_data")
SYMBOLS = ['GOOGL', 'AMZN', 'TSLA', 'NVDA', 'MSFT', 'AAPL']
START_DATE = datetime.now() - timedelta(days=30) # Generate data for the last 30 days
SENTIMENT_OPTIONS = ['positive', 'negative', 'neutral']

def generate_data():
    """Generates 30 days of fake historical data and writes it to PostgreSQL."""
    print("--- Generating fake historical data for the last 30 days... ---")

    price_records = []
    sentiment_records = []

    for symbol in SYMBOLS:
        # Start with a random price
        current_price = random.uniform(150, 350)

        for i in range(30):
            # Get the date for the current iteration
            current_date = START_DATE + timedelta(days=i)

            # --- Create a fake price record ---
            # Add a small random fluctuation to the price
            current_price += random.uniform(-5, 5)
            price_records.append({
                'symbol': symbol,
                'price': round(current_price, 2),
                'price_at': current_date
            })

            # --- Create a fake sentiment record ---
            sentiment_records.append({
                'published_at': current_date,
                'symbol': symbol,
                'title': f"Mock title for {symbol} on {current_date.date()}",
                'sentiment': random.choice(SENTIMENT_OPTIONS)
            })

    # Convert lists of records to pandas DataFrames
    df_prices = pd.DataFrame(price_records)
    df_sentiment = pd.DataFrame(sentiment_records)

    print(f"Generated {len(df_prices)} price records and {len(df_sentiment)} sentiment records.")

    try:
        db_engine = create_engine(DB_CONNECTION_STR)
        print("Writing price data to PostgreSQL...")
        df_prices.to_sql('stock_prices', con=db_engine, if_exists='append', index=False)

        print("Writing sentiment data to PostgreSQL...")
        df_sentiment.to_sql('news_sentiment', con=db_engine, if_exists='append', index=False)

        print("--- Fake data generation complete! ---")
    except Exception as e:
        print(f"An error occurred while writing to the database: {e}")
        print("Please ensure your PostgreSQL container is running.")


if __name__ == "__main__":
    generate_data()