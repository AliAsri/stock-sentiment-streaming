# stock_price_producer.py
import requests
import json
from kafka import KafkaProducer
import time
import os
from dotenv import load_dotenv
load_dotenv()
from datetime import datetime

# --- Configuration ---
# Get your free API key from https://finnhub.io/
API_KEY = os.getenv("FINNHUB_API_KEY")
SYMBOLS_TO_TRACK = ['GOOGL', 'AMZN', 'TSLA', 'NVDA', 'MSFT', 'AAPL']
KAFKA_TOPIC = 'live-stock-prices'

# --- Kafka Producer Setup ---
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


def fetch_and_send_prices():
    """Fetches the latest stock price for each symbol from Finnhub and sends it to Kafka."""
    print("Fetching stock prices from Finnhub...")
    for symbol in SYMBOLS_TO_TRACK:
        # Construct the Finnhub API URL for quotes
        url = f'https://finnhub.io/api/v1/quote?symbol={symbol}&token={API_KEY}'

        try:
            response = requests.get(url)
            response.raise_for_status()

            data = response.json()

            # Finnhub returns a current price 'c' of 0 if the symbol is invalid or data is unavailable
            if not data or data.get('c') == 0:
                print(f"Could not retrieve a valid quote for {symbol}. Response: {data}")
                continue

            # Prepare the message for Kafka
            # Finnhub's 't' is a Unix timestamp, which is great for time series data
            price_message = {
                'symbol': symbol,
                'price': float(data.get('c')),
                'timestamp': data.get('t'),
                'human_readable_time': datetime.utcfromtimestamp(data.get('t')).isoformat()
            }

            # [cite_start]Use the stock symbol as the key to ensure order [cite: 54, 55]
            message_key = symbol.encode('utf-8')

            # Send the price data to the Kafka topic
            producer.send(KAFKA_TOPIC, key=message_key, value=price_message)
            print(f"Sent price for {symbol}: {price_message['price']}")

        except requests.exceptions.RequestException as e:
            print(f"Error fetching price for {symbol}: {e}")

        # Finnhub's free tier is generous (e.g., 60 calls/minute).
        # A 2-second delay is safe and allows for quick updates.
        time.sleep(2)

    producer.flush()
    print("Stock price fetching cycle complete.")


if __name__ == "__main__":
    while True:
        fetch_and_send_prices()
        # The wait time is now much shorter
        print(f"\nWaiting... Next price fetch cycle will start shortly.\n")
        time.sleep(60)  # Wait 30 seconds before running the whole loop again