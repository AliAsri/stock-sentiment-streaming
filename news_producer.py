# news_producer.py
import os
import json
import time
import requests
from kafka import KafkaProducer
from dotenv import load_dotenv
from urllib.parse import quote

# Load environment variables from a .env file
load_dotenv()

# --- Configuration ---
# Get your free API key from https://newsapi.org/
# The API key is now securely loaded from an environment variable
API_KEY = os.getenv("NEWS_API_KEY")
if not API_KEY:
    raise ValueError("NEWS_API_KEY environment variable not set. Please create a .env file.")

# Define the symbols you want to track
SYMBOLS_TO_TRACK = ['GOOGL', 'AMZN', 'TSLA', 'NVDA', 'MSFT', 'AAPL']
KAFKA_TOPIC = 'raw-news-articles'

# Use more specific search queries for ambiguous symbols to improve relevance
SEARCH_QUERIES = {
    'GOOGL': 'Alphabet OR Google'
}

# --- Kafka Producer Setup ---
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


def fetch_and_send_news():
    """Fetches news for each symbol from News API and sends it to a Kafka topic."""
    print("Fetching news from News API...")
    for symbol in SYMBOLS_TO_TRACK:
        # Get the specific search term for the symbol, or default to the symbol itself
        search_term = SEARCH_QUERIES.get(symbol, symbol)

        # URL-encode the search term to handle special characters correctly
        encoded_search_term = quote(search_term)

        # Construct the News API URL with the encoded search term
        url = f"https://newsapi.org/v2/everything?q={encoded_search_term}&sortBy=publishedAt&language=en&apiKey={API_KEY}"

        try:
            response = requests.get(url)
            response.raise_for_status()  # Raises an exception for bad status codes

            news_data = response.json()
            articles = news_data.get('articles', [])

            if not articles:
                print(f"No new articles found for {symbol}.")
                continue

            for article in articles:
                # Use the stock symbol as the key. Kafka guarantees that all messages
                # with the same key go to the same partition, ensuring order for each stock.
                message_key = symbol.encode('utf-8')

                # Adapt the article structure to match our Spark schema
                adapted_article = {
                    "uuid": article.get("url"),
                    "title": article.get("title"),
                    "snippet": article.get("description"),
                    "url": article.get("url"),
                    "published_on": article.get("publishedAt"),
                    "entities": [{"symbol": symbol}]
                }

                producer.send(KAFKA_TOPIC, key=message_key, value=adapted_article)
                print(f"Sent news for {symbol}: {adapted_article.get('title')}")

        except requests.exceptions.RequestException as e:
            print(f"Error fetching news for {symbol}: {e}")

        # Add a small delay to be respectful to the API.
        time.sleep(2)

    producer.flush()
    print("News fetching cycle complete.")


if __name__ == "__main__":
    while True:
        fetch_and_send_news()
        print("\nWaiting for 5 minutes before the next fetch cycle...\n")
        time.sleep(60 * 5)
