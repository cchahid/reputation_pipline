"""
Sentiment Analysis Module

Provides a pluggable sentiment analysis interface that supports multiple models:
- VADER (Valence Aware Dictionary and sEntiment Reasoner): Fast, lexicon-based
- TextBlob: Simple polarity/subjectivity scoring
- Hugging Face Transformers: Advanced deep learning models

This module abstracts the sentiment scoring logic for the Flink transformation job.
"""

import os
from typing import Dict, Any, Optional
from abc import ABC, abstractmethod

from src.utils.logger import get_logger

logger = get_logger(__name__)


class BaseSentimentAnalyzer(ABC):
    """Abstract base class for sentiment analyzers."""

    @abstractmethod
    def analyze(self, text: str) -> Dict[str, Any]:
        """
        Analyze sentiment of given text.

        Returns:
            dict with keys: 'score' (float -1 to 1), 'label' (str), 'confidence' (float 0 to 1)
        """
        pass

    @abstractmethod
    def get_model_version(self) -> str:
        """Get model version identifier."""
        pass


class VADERSentimentAnalyzer(BaseSentimentAnalyzer):
    """
    VADER (Valence Aware Dictionary and sEntiment Reasoner) sentiment analyzer.

    Fast, lexicon-based sentiment analysis suitable for social media text.
    - No training required
    - Real-time inference
    - Handles emoticons and slang
    """

    def __init__(self, confidence_threshold: float = 0.05):
        """
        Initialize VADER sentiment analyzer.

        Args:
            confidence_threshold (float): Confidence threshold for neutral classification
        """
        try:
            from nltk.sentiment import SentimentIntensityAnalyzer
            import nltk

            # Download required VADER lexicon
            try:
                nltk.data.find('sentiment/vader_lexicon')
            except LookupError:
                logger.info("Downloading VADER lexicon...")
                nltk.download('vader_lexicon')

            self.analyzer = SentimentIntensityAnalyzer()
            self.confidence_threshold = confidence_threshold
            logger.info("VADER sentiment analyzer initialized")
        except ImportError:
            logger.error("nltk not installed. Install with: pip install nltk")
            raise

    def analyze(self, text: str) -> Dict[str, Any]:
        """
        Analyze sentiment using VADER.

        Args:
            text (str): Text to analyze

        Returns:
            dict: {
                'score': compound score (-1 to 1),
                'label': 'positive', 'negative', or 'neutral',
                'confidence': confidence of classification (0 to 1)
            }
        """
        if not text or not isinstance(text, str):
            return {'score': 0.0, 'label': 'neutral', 'confidence': 0.0}

        # Get VADER scores
        scores = self.analyzer.polarity_scores(text)
        compound = scores['compound']

        # Classify based on compound score
        if compound >= self.confidence_threshold:
            label = 'positive'
        elif compound <= -self.confidence_threshold:
            label = 'negative'
        else:
            label = 'neutral'

        # Calculate confidence based on dominant class score
        confidence = max(scores['pos'], scores['neg'], scores['neu'])

        return {
            'score': compound,
            'label': label,
            'confidence': confidence,
            'raw_scores': scores  # Include detailed scores for debugging
        }

    def get_model_version(self) -> str:
        """Return model version."""
        return 'vader-nltk'


class TextBlobSentimentAnalyzer(BaseSentimentAnalyzer):
    """
    TextBlob sentiment analyzer.

    Simple polarity (-1 to 1) and subjectivity (0 to 1) scoring.
    Good for quick, lightweight sentiment analysis.
    """

    def __init__(self, confidence_threshold: float = 0.1):
        """
        Initialize TextBlob sentiment analyzer.

        Args:
            confidence_threshold (float): Threshold for neutral classification
        """
        try:
            from textblob import TextBlob
            self.TextBlob = TextBlob
            self.confidence_threshold = confidence_threshold
            logger.info("TextBlob sentiment analyzer initialized")
        except ImportError:
            logger.error("textblob not installed. Install with: pip install textblob")
            raise

    def analyze(self, text: str) -> Dict[str, Any]:
        """
        Analyze sentiment using TextBlob.

        Args:
            text (str): Text to analyze

        Returns:
            dict: {
                'score': polarity (-1 to 1),
                'label': 'positive', 'negative', or 'neutral',
                'confidence': subjectivity (0 to 1)
            }
        """
        if not text or not isinstance(text, str):
            return {'score': 0.0, 'label': 'neutral', 'confidence': 0.0}

        blob = self.TextBlob(text)
        polarity = blob.sentiment.polarity
        subjectivity = blob.sentiment.subjectivity

        # Classify based on polarity
        if polarity > self.confidence_threshold:
            label = 'positive'
        elif polarity < -self.confidence_threshold:
            label = 'negative'
        else:
            label = 'neutral'

        return {
            'score': polarity,
            'label': label,
            'confidence': subjectivity,
            'subjectivity': subjectivity
        }

    def get_model_version(self) -> str:
        """Return model version."""
        return 'textblob'


class HuggingFaceSentimentAnalyzer(BaseSentimentAnalyzer):
    """
    Hugging Face Transformers-based sentiment analyzer.

    Uses pre-trained models like distilbert-base-uncased-finetuned-sst-2-english
    for more accurate sentiment analysis. Slower but more accurate than VADER.
    """

    def __init__(self, model_name: str = 'distilbert-base-uncased-finetuned-sst-2-english'):
        """
        Initialize Hugging Face sentiment analyzer.

        Args:
            model_name (str): HuggingFace model identifier
        """
        try:
            from transformers import pipeline
            self.pipeline = pipeline("sentiment-analysis", model=model_name)
            self.model_name = model_name
            logger.info(f"Hugging Face sentiment analyzer initialized with model: {model_name}")
        except ImportError:
            logger.error("transformers not installed. Install with: pip install transformers torch")
            raise

    def analyze(self, text: str) -> Dict[str, Any]:
        """
        Analyze sentiment using Hugging Face model.

        Args:
            text (str): Text to analyze

        Returns:
            dict: {
                'score': normalized score (-1 to 1),
                'label': 'positive' or 'negative',
                'confidence': confidence score (0 to 1)
            }
        """
        if not text or not isinstance(text, str):
            return {'score': 0.0, 'label': 'neutral', 'confidence': 0.0}

        # Truncate text if needed (model has max length)
        text = text[:512]

        result = self.pipeline(text)[0]

        # Convert label to standardized format and create -1 to 1 score
        label = result['label'].lower()
        score = result['score']

        if label == 'negative':
            score = -score

        return {
            'score': score,
            'label': label if label in ['positive', 'negative'] else 'neutral',
            'confidence': result['score']
        }

    def get_model_version(self) -> str:
        """Return model version."""
        return f"huggingface-{self.model_name.split('/')[-1]}"


class SentimentAnalyzer:
    """
    Factory class for sentiment analysis.

    Selects and initializes the appropriate sentiment analyzer based on configuration.
    Provides a consistent interface regardless of backend model.
    """

    MODELS = {
        'vader': VADERSentimentAnalyzer,
        'textblob': TextBlobSentimentAnalyzer,
        'huggingface': HuggingFaceSentimentAnalyzer,
    }

    def __init__(
        self,
        model_type: str = 'vader',
        confidence_threshold: float = 0.05,
        **kwargs
    ):
        """
        Initialize sentiment analyzer.

        Args:
            model_type (str): Type of model ('vader', 'textblob', 'huggingface')
            confidence_threshold (float): Confidence threshold for classification
            **kwargs: Additional arguments passed to model initializer

        Raises:
            ValueError: If model_type is not supported
        """
        if model_type not in self.MODELS:
            raise ValueError(f"Unsupported model type: {model_type}. Supported: {list(self.MODELS.keys())}")

        logger.info(f"Initializing sentiment analyzer with model: {model_type}")

        analyzer_class = self.MODELS[model_type]
        self.analyzer = analyzer_class(confidence_threshold=confidence_threshold, **kwargs)

    def analyze(self, text: str) -> Dict[str, Any]:
        """
        Analyze sentiment of text.

        Args:
            text (str): Text to analyze

        Returns:
            dict: Sentiment analysis result with score, label, and confidence
        """
        return self.analyzer.analyze(text)

    def get_model_version(self) -> str:
        """Get model version identifier."""
        return self.analyzer.get_model_version()


# Example usage for testing
if __name__ == '__main__':
    # Test different analyzers
    test_texts = [
        "I love this product! It's amazing!",
        "This is terrible and I hate it.",
        "It's an okay product, nothing special.",
    ]

    # Test VADER
    try:
        analyzer = SentimentAnalyzer(model_type='vader')
        for text in test_texts:
            result = analyzer.analyze(text)
            print(f"Text: {text}")
            print(f"Result: {result}\n")
    except Exception as e:
        logger.error(f"Error testing VADER: {e}")

