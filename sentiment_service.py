# sentiment_service.py
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from transformers import pipeline, AutoTokenizer, AutoModelForSequenceClassification
import torch

# --- Application Setup ---
app = FastAPI(
    title="Financial Sentiment Analysis API",
    description="An API to analyze financial text using the FinBERT model."
)

# --- Model Loading ---
# This downloads and caches the model on first run.
# It's a state-of-the-art model fine-tuned on financial text,
# making it far superior to generic models. [cite: 128, 137]
try:
    print("Loading FinBERT model...")
    tokenizer = AutoTokenizer.from_pretrained("ProsusAI/finbert")
    model = AutoModelForSequenceClassification.from_pretrained("ProsusAI/finbert")
    sentiment_pipeline = pipeline("sentiment-analysis", model=model, tokenizer=tokenizer)
    print("Model loaded successfully.")
except Exception as e:
    print(f"Failed to load model: {e}")
    sentiment_pipeline = None

# --- API Data Models ---
# These models define the structure of requests and responses,
# providing automatic validation and documentation. [cite: 182]
class TextRequest(BaseModel):
    text: str

class SentimentResponse(BaseModel):
    label: str
    score: float

@app.post("/analyze", response_model=SentimentResponse)
def analyze_sentiment(request: TextRequest):
    """
    Analyzes the sentiment of a given text.
    - **text**: The financial text (e.g., news headline) to analyze.
    """
    if sentiment_pipeline is None:
        raise HTTPException(status_code=503, detail="Sentiment analysis model is not available.")
    
    if not request.text or not request.text.strip():
        raise HTTPException(status_code=400, detail="Text for analysis cannot be empty.")

    try:
        results = sentiment_pipeline(request.text)
        # The pipeline returns a list containing one dictionary
        sentiment_result = results[0]
        return SentimentResponse(label=sentiment_result['label'], score=sentiment_result['score'])
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"An error occurred during analysis: {e}")

@app.get("/health")
def health_check():
    """Returns a health check status."""
    return {"status": "ok" if sentiment_pipeline else "model_not_loaded"}