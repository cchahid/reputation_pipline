"""
Twitter Stream Producer Module

This module contains the TwitterStreamer class which extends tweepy.StreamingClient
to capture real-time tweets and push them to Apache Kafka for downstream processing.

Architecture Principle:
- EXTRACTION ONLY: This module is responsible solely for extracting data from Twitter API.
- NO TRANSFORMATION: Sentiment analysis, enrichment, or any business logic belongs in the transform layer.
- Kafka Producer: Sends raw tweet data to Kafka topic for processing by Flink.
"""

import json
import logging
import os
from typing import Optional

import tweepy
from kafka import KafkaProducer
from kafka.errors import KafkaError

from src.utils.logger import get_logger
from src.utils.config_loader import load_config

# Configure module logger
logger = get_logger(__name__)


class TwitterStreamer(tweepy.StreamingClient):
    """
    Extends tweepy.StreamingClient to stream tweets in real-time and produce to Kafka.

    This class is responsible for:
    1. Authenticating with Twitter API v2 using Bearer token
    2. Filtering and streaming tweets based on specified keywords/rules
    3. Forwarding raw tweet data to Kafka topic without any transformation

    The raw tweets are sent to Kafka as JSON messages, where they will be consumed
    by the Flink transformation pipeline for sentiment analysis and enrichment.

    Attributes:
        kafka_producer (KafkaProducer): Kafka producer instance for sending tweets
        kafka_topic (str): Target Kafka topic for raw tweets
        config (dict): Configuration dictionary loaded from config.yaml
        error_count (int): Counter for failed message sends
    """

    def __init__(
        self,
        bearer_token: str,
        kafka_brokers: str = "localhost:9092",
        kafka_topic: str = "raw_tweets",
        config_path: Optional[str] = None
    ):
        """
        Initialize TwitterStreamer with Twitter API credentials and Kafka producer.

        Args:
            bearer_token (str): Twitter API v2 Bearer token (from environment variable)
            kafka_brokers (str): Kafka broker address(es), comma-separated if multiple
            kafka_topic (str): Target Kafka topic for raw tweets
            config_path (str, optional): Path to config.yaml file

        Raises:
            ValueError: If bearer_token is None or empty
            KafkaError: If Kafka producer fails to connect
        """
        if not bearer_token:
            raise ValueError("bearer_token cannot be None or empty. Set TWITTER_BEARER_TOKEN env var.")

        # Initialize parent tweepy.StreamingClient
        super().__init__(bearer_token=bearer_token, wait_on_rate_limit=True)

        self.kafka_topic = kafka_topic
        self.error_count = 0
        self.success_count = 0

        # Load configuration
        self.config = load_config(config_path) if config_path else {}

        # Initialize Kafka Producer with optimized settings
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=kafka_brokers.split(','),
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',  # Wait for all in-sync replicas to acknowledge
                retries=3,
                max_in_flight_requests_per_connection=1,  # Ensure ordering
                compression_type='snappy',
                request_timeout_ms=30000,
            )
            logger.info(f"Kafka producer initialized for topic: {kafka_topic}")
        except KafkaError as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
            raise

    def on_tweet(self, tweet):
        """
        Callback method invoked when a tweet is received from the stream.

        This method is called by tweepy for each tweet matching the stream rules.
        Raw tweet data is serialized to JSON and sent to Kafka without any modification.

        Args:
            tweet (tweepy.tweet_object): Tweet object containing all tweet fields

        Note:
            - No transformation or validation occurs here (extraction only)
            - Tweets are sent as-is to Kafka for processing by Flink pipeline
            - Failed sends are logged but don't interrupt the stream
        """
        try:
            # Extract tweet data - we receive the raw object with requested fields
            tweet_data = {
                'tweet_id': tweet.id,
                'text': tweet.text,
                'author_id': tweet.author_id,
                'created_at': tweet.created_at.isoformat() if tweet.created_at else None,
                'lang': getattr(tweet, 'lang', None),
                # Public metrics (likes, retweets, replies, quotes)
                'public_metrics': tweet.public_metrics if hasattr(tweet, 'public_metrics') else {},
                # Timestamp when we extracted this tweet (for monitoring extraction lag)
                'extracted_at': self._get_current_timestamp(),
            }

            # Send to Kafka (fire-and-forget by default)
            future = self.kafka_producer.send(
                self.kafka_topic,
                value=tweet_data
            )

            # Add callback for async error handling
            future.add_errback(self._handle_kafka_error)
            future.add_callback(self._handle_kafka_success)

            logger.debug(f"Sent tweet {tweet_data['tweet_id']} to Kafka topic {self.kafka_topic}")

        except Exception as e:
            logger.error(f"Error processing tweet {getattr(tweet, 'id', 'unknown')}: {e}")
            self.error_count += 1

    def on_error(self, status_code):
        """
        Callback method invoked when an error occurs in the stream connection.

        Args:
            status_code (int): HTTP status code of the error

        Returns:
            bool: False to stop the stream, True to continue
        """
        logger.error(f"Twitter API error occurred - Status Code: {status_code}")

        # Rate limit error (429) - Twitter recommends backing off
        if status_code == 429:
            logger.warning("Rate limited by Twitter API. Waiting before reconnect...")
            return True  # Continue streaming (tweepy will handle backoff)

        # Server errors (5xx) - usually temporary
        if 500 <= status_code < 600:
            logger.warning(f"Twitter server error {status_code}. Attempting to reconnect...")
            return True

        # Other errors - stop the stream
        logger.error(f"Fatal error {status_code}. Stopping stream.")
        return False

    def _handle_kafka_success(self, record_metadata):
        """
        Callback for successful Kafka message send.

        Args:
            record_metadata: Metadata about the sent message (topic, partition, offset)
        """
        self.success_count += 1
        if self.success_count % 100 == 0:  # Log every 100 messages
            logger.info(f"Successfully sent {self.success_count} tweets to Kafka")

    def _handle_kafka_error(self, exc):
        """
        Callback for failed Kafka message send.

        Args:
            exc (Exception): The exception that occurred
        """
        self.error_count += 1
        logger.error(f"Failed to send tweet to Kafka: {exc}")

    @staticmethod
    def _get_current_timestamp() -> str:
        """Get current UTC timestamp in ISO format."""
        from datetime import datetime, timezone
        return datetime.now(timezone.utc).isoformat()

    def start_streaming(
        self,
        keywords: list,
        tweet_fields: list = None,
        user_fields: list = None,
        max_results: int = 100
    ):
        """
        Start streaming tweets based on keywords and rules.

        This method sets up stream rules and begins listening for tweets.

        Args:
            keywords (list): List of keywords/hashtags to track
            tweet_fields (list, optional): Fields to retrieve from tweets
            user_fields (list, optional): Fields to retrieve about tweet authors
            max_results (int, optional): Max tweets per request (default 100)

        Example:
            streamer = TwitterStreamer(bearer_token=token)
            streamer.start_streaming(
                keywords=['#python', 'data engineering'],
                tweet_fields=['id', 'text', 'author_id', 'created_at'],
                user_fields=['id', 'name', 'username']
            )
        """
        try:
            # Delete existing rules to avoid duplicates
            self._cleanup_stream_rules()

            # Add new stream rules for keywords
            for keyword in keywords:
                self.add_rules(tweepy.StreamRule(keyword))
                logger.info(f"Added stream rule: {keyword}")

            # Set default fields if not provided
            if tweet_fields is None:
                tweet_fields = ['id', 'text', 'author_id', 'created_at', 'lang', 'public_metrics']
            if user_fields is None:
                user_fields = ['id', 'name', 'username', 'verified']

            # Start listening to the stream
            logger.info(f"Starting Twitter stream on topic: {self.kafka_topic}")
            self.on_connect()

            # Begin the stream - this is a blocking call
            self.connect(
                tweet_fields=tweet_fields,
                user_fields=user_fields,
                max_results=max_results,
                threaded=False  # For production, consider using threaded=True with proper shutdown
            )

        except tweepy.TweepyException as e:
            logger.error(f"Tweepy error during streaming: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error during streaming: {e}")
            raise

    def _cleanup_stream_rules(self):
        """Delete all existing stream rules to avoid duplicates."""
        try:
            existing_rules = self.get_rules()
            if existing_rules.data:
                rule_ids = [rule.id for rule in existing_rules.data]
                self.delete_rules(ids=rule_ids)
                logger.info(f"Deleted {len(rule_ids)} existing stream rules")
        except Exception as e:
            logger.warning(f"Could not clean up existing rules: {e}")

    def on_connect(self):
        """Called when the stream successfully connects."""
        logger.info("Successfully connected to Twitter stream")

    def on_keep_alive(self):
        """Called when a keep-alive signal is received."""
        logger.debug("Keep-alive signal received from Twitter")

    def disconnect(self):
        """
        Gracefully disconnect from the stream and flush Kafka producer.

        Should be called when stopping the application to ensure:
        1. Stream connection is closed
        2. All pending Kafka messages are sent
        3. Producer is properly closed
        """
        try:
            logger.info("Disconnecting from Twitter stream...")
            super().disconnect()

            # Flush and close Kafka producer
            if self.kafka_producer:
                logger.info("Flushing Kafka producer...")
                self.kafka_producer.flush(timeout_ms=10000)
                self.kafka_producer.close()

            logger.info(
                f"Stream disconnected. "
                f"Sent: {self.success_count}, Failed: {self.error_count}"
            )
        except Exception as e:
            logger.error(f"Error during disconnect: {e}")


def main():
    """
    Entry point for the Twitter Producer.

    This function demonstrates how to use the TwitterStreamer class.
    In production, this would be called as part of an orchestration framework.
    """
    # Load configuration from environment
    bearer_token = os.getenv('TWITTER_BEARER_TOKEN')
    if not bearer_token:
        logger.error("TWITTER_BEARER_TOKEN environment variable not set")
        raise ValueError("Missing required environment variable: TWITTER_BEARER_TOKEN")

    kafka_brokers = os.getenv('KAFKA_BROKERS', 'localhost:9092')

    # Initialize streamer
    streamer = TwitterStreamer(
        bearer_token=bearer_token,
        kafka_brokers=kafka_brokers,
        kafka_topic='raw_tweets'
    )

    # Example keywords to track
    keywords = [
        'brand reputation',
        'customer feedback',
        'product review'
    ]

    try:
        # Start streaming
        streamer.start_streaming(
            keywords=keywords,
            tweet_fields=[
                'id', 'text', 'author_id', 'created_at', 'lang', 'public_metrics'
            ],
            user_fields=['id', 'name', 'username', 'verified'],
            max_results=100
        )
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
    finally:
        streamer.disconnect()


if __name__ == '__main__':
    main()

