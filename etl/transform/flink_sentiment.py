"""
PyFlink Sentiment Analysis Job

This module implements a real-time sentiment analysis pipeline using Apache Flink.
It consumes raw tweets from Kafka, applies sentiment analysis, and outputs results
to Elasticsearch for visualization in Kibana.

Architecture:
    Source (Kafka) -> Sentiment Analysis (MapFunction) -> Sink (Elasticsearch/Kafka)

Design Principles:
    - TRANSFORMATION ONLY: This module applies business logic to raw tweets.
    - NO EXTRACTION: Tweet extraction is handled by twitter_producer.py
    - NO STORAGE LOGIC: Direct output to Elasticsearch (storage is separate concern)
    - STATELESS: Each tweet is processed independently for scalability
"""

import json
import logging
from datetime import datetime, timezone
from typing import Dict, Any, Optional

from pyflink.datastream import StreamExecutionEnvironment, KeyedStream
from pyflink.datastream.functions import MapFunction
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.datastream.formats.json import JsonRowDeserializationSchema, JsonRowSerializationSchema
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types

from src.utils.logger import get_logger
from src.utils.sentiment_analyzer import SentimentAnalyzer
from src.utils.config_loader import load_config

# Configure module logger
logger = get_logger(__name__)


class SentimentAnalysisMapFunction(MapFunction):
    """
    MapFunction that applies sentiment analysis to each tweet.

    This function is called for each tweet in the stream. It:
    1. Extracts the text from the raw tweet
    2. Applies sentiment analysis (VADER/TextBlob/Hugging Face model)
    3. Enriches the tweet with sentiment metadata
    4. Outputs enriched tweet to downstream sink

    The sentiment analysis model is initialized once during setup() and reused
    across all invocations for efficiency.

    Attributes:
        sentiment_analyzer (SentimentAnalyzer): Instance of sentiment analysis model
        processed_count (int): Counter for tracking processed tweets
        error_count (int): Counter for tracking processing errors
    """

    def __init__(self, config_path: Optional[str] = None):
        """
        Initialize the MapFunction with configuration.

        Args:
            config_path (str, optional): Path to config.yaml file
        """
        self.config = load_config(config_path) if config_path else {}
        self.sentiment_analyzer = None
        self.processed_count = 0
        self.error_count = 0

    def open(self, runtime_context):
        """
        Called when the function is instantiated at the taskmanager.

        This is the right place to:
        - Initialize expensive resources (sentiment model, connections)
        - Load configuration
        - Set up logging

        Args:
            runtime_context: Runtime context containing task information
        """
        try:
            # Initialize sentiment analyzer based on config
            model_type = self.config.get('app', {}).get('sentiment_analysis', {}).get('model', 'vader')
            confidence_threshold = (
                self.config.get('app', {})
                .get('sentiment_analysis', {})
                .get('confidence_threshold', 0.5)
            )

            self.sentiment_analyzer = SentimentAnalyzer(
                model_type=model_type,
                confidence_threshold=confidence_threshold
            )

            logger.info(
                f"SentimentAnalysisMapFunction initialized with model: {model_type}, "
                f"confidence_threshold: {confidence_threshold}"
            )
        except Exception as e:
            logger.error(f"Error initializing SentimentAnalysisMapFunction: {e}")
            raise

    def map(self, raw_tweet: Dict[str, Any]) -> Dict[str, Any]:
        """
        Transform a raw tweet by applying sentiment analysis.

        This method is called for each tweet in the stream.

        Processing Steps:
            1. Validate tweet data
            2. Extract tweet text
            3. Apply sentiment analysis
            4. Enrich with sentiment metadata
            5. Add processing timestamp
            6. Return enriched tweet

        Args:
            raw_tweet (dict): Raw tweet from Kafka containing:
                - tweet_id: Unique tweet identifier
                - text: Tweet text content
                - author_id: Author's user ID
                - created_at: Tweet creation timestamp (ISO format)
                - lang: Language code
                - public_metrics: Like/retweet/reply counts
                - extracted_at: When the tweet was extracted from Twitter API

        Returns:
            dict: Enriched tweet with sentiment analysis results:
                - All fields from raw_tweet (preserved)
                - sentiment_score: Float between -1 (negative) and 1 (positive)
                - sentiment_label: 'positive', 'negative', or 'neutral'
                - confidence: Confidence score of the sentiment classification
                - sentiment_magnitude: Absolute magnitude of sentiment intensity
                - processed_timestamp: When sentiment analysis was completed
                - processing_lag_ms: Milliseconds between extraction and processing
                - model_version: Version identifier of the sentiment model

        Raises:
            No exceptions are raised. Errors are logged and a default negative
            sentiment is assigned to maintain pipeline flow (circuit breaker pattern).

        Example:
            Input:
            {
                'tweet_id': '12345',
                'text': 'I love this product!',
                'author_id': '99999',
                'created_at': '2026-02-12T10:30:00Z',
                'lang': 'en'
            }

            Output:
            {
                ... (all input fields preserved) ...
                'sentiment_score': 0.87,
                'sentiment_label': 'positive',
                'confidence': 0.92,
                'sentiment_magnitude': 0.87,
                'processed_timestamp': '2026-02-12T10:30:15Z',
                'processing_lag_ms': 15000,
                'model_version': 'vader-3.1'
            }
        """
        try:
            # Validate input
            if not isinstance(raw_tweet, dict) or 'text' not in raw_tweet:
                logger.warning(f"Invalid tweet format: {raw_tweet}")
                self.error_count += 1
                return self._create_error_tweet(raw_tweet)

            # Extract text for sentiment analysis
            tweet_text = raw_tweet.get('text', '')

            # Apply sentiment analysis
            # TODO: BUSINESS LOGIC PLACEHOLDER
            # Implement actual sentiment scoring based on selected model:
            # - VADER: Use nltk.sentiment.vader for quick, lexicon-based sentiment
            # - TextBlob: Use textblob for simple polarity/subjectivity scores
            # - Hugging Face: Use pre-trained transformers (distilbert-base-uncased-finetuned-sst-2-english)
            #   for more accurate but slower inference
            # Consider caching model predictions for identical tweets
            sentiment_result = self.sentiment_analyzer.analyze(tweet_text)

            # Enrich the raw tweet with sentiment data
            enriched_tweet = raw_tweet.copy()
            enriched_tweet.update({
                'sentiment_score': sentiment_result['score'],
                'sentiment_label': sentiment_result['label'],
                'confidence': sentiment_result['confidence'],
                'sentiment_magnitude': abs(sentiment_result['score']),
                'processed_timestamp': self._get_current_timestamp(),
                'processing_lag_ms': self._calculate_lag(raw_tweet.get('extracted_at')),
                'model_version': self.sentiment_analyzer.get_model_version(),
            })

            self.processed_count += 1

            # Log every 100 processed tweets for monitoring
            if self.processed_count % 100 == 0:
                logger.info(f"Processed {self.processed_count} tweets (errors: {self.error_count})")

            return enriched_tweet

        except Exception as e:
            logger.error(f"Error processing tweet {raw_tweet.get('tweet_id', 'unknown')}: {e}")
            self.error_count += 1
            return self._create_error_tweet(raw_tweet)

    def _create_error_tweet(self, raw_tweet: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create a fallback tweet with error sentiment when processing fails.

        This implements a circuit breaker pattern to prevent pipeline failure
        when sentiment analysis encounters errors.

        Args:
            raw_tweet (dict): The original raw tweet that failed processing

        Returns:
            dict: Enriched tweet with neutral/negative sentiment and error flag
        """
        enriched_tweet = raw_tweet.copy()
        enriched_tweet.update({
            'sentiment_score': 0.0,
            'sentiment_label': 'error',
            'confidence': 0.0,
            'sentiment_magnitude': 0.0,
            'processed_timestamp': self._get_current_timestamp(),
            'processing_lag_ms': self._calculate_lag(raw_tweet.get('extracted_at')),
            'model_version': 'error-handler',
            'error_flag': True,  # Mark as error for downstream inspection
        })
        return enriched_tweet

    @staticmethod
    def _get_current_timestamp() -> str:
        """Get current UTC timestamp in ISO format."""
        return datetime.now(timezone.utc).isoformat()

    @staticmethod
    def _calculate_lag(extracted_at: Optional[str]) -> int:
        """
        Calculate processing lag in milliseconds.

        Args:
            extracted_at (str, optional): ISO format timestamp when tweet was extracted

        Returns:
            int: Lag in milliseconds, or -1 if timestamp is missing
        """
        if not extracted_at:
            return -1

        try:
            extracted_time = datetime.fromisoformat(extracted_at.replace('Z', '+00:00'))
            current_time = datetime.now(timezone.utc)
            lag_ms = int((current_time - extracted_time).total_seconds() * 1000)
            return max(lag_ms, 0)  # Ensure non-negative
        except Exception as e:
            logger.warning(f"Could not calculate lag: {e}")
            return -1


class SentimentAnalysisFlink:
    """
    Main Flink job orchestrator for sentiment analysis pipeline.

    This class sets up the complete streaming pipeline:
    1. Creates execution environment
    2. Configures Kafka source (raw tweets)
    3. Applies sentiment analysis transformation
    4. Configures sink (Elasticsearch or Kafka)
    5. Executes the job

    Attributes:
        env (StreamExecutionEnvironment): Flink execution environment
        config (dict): Configuration dictionary
        kafka_brokers (str): Kafka broker addresses
    """

    def __init__(self, config_path: Optional[str] = None):
        """
        Initialize the Flink sentiment analysis job.

        Args:
            config_path (str, optional): Path to config.yaml file
        """
        self.config = load_config(config_path) if config_path else {}
        self.kafka_brokers = self.config.get('kafka', {}).get('brokers', 'localhost:9092')
        self.env = StreamExecutionEnvironment.get_execution_environment()

        # Configure Flink settings
        self._configure_execution_environment()

    def _configure_execution_environment(self):
        """Configure Flink execution environment settings."""
        flink_config = self.config.get('flink', {})

        # Set parallelism
        parallelism = flink_config.get('parallelism', 4)
        self.env.set_parallelism(parallelism)
        logger.info(f"Set Flink parallelism to {parallelism}")

        # Configure checkpointing for fault tolerance
        checkpoint_config = flink_config.get('checkpointing', {})
        if checkpoint_config.get('enabled', True):
            interval = checkpoint_config.get('interval_ms', 60000)
            self.env.enable_checkpointing(interval)

            # Set checkpoint mode
            from pyflink.common.execution_config import ExecutionConfig
            mode = checkpoint_config.get('mode', 'EXACTLY_ONCE')
            logger.info(f"Enabled checkpointing every {interval}ms with mode {mode}")

    def create_kafka_source(self, topic: str = 'raw_tweets') -> FlinkKafkaConsumer:
        """
        Create a Kafka source connector for consuming raw tweets.

        Args:
            topic (str): Kafka topic name to consume from

        Returns:
            FlinkKafkaConsumer: Kafka source connector
        """
        properties = {
            'bootstrap.servers': self.kafka_brokers,
            'group.id': self.config.get('kafka', {}).get('consumer', {}).get('group_id', 'flink_sentiment_job'),
            'auto.offset.reset': 'earliest',
        }

        kafka_source = FlinkKafkaConsumer(
            topic,
            SimpleStringSchema(),
            properties
        )

        logger.info(f"Created Kafka source for topic: {topic}")
        return kafka_source

    def create_kafka_sink(self, topic: str = 'processed_tweets') -> FlinkKafkaProducer:
        """
        Create a Kafka sink connector for outputting processed tweets.

        Args:
            topic (str): Kafka topic name to produce to

        Returns:
            FlinkKafkaProducer: Kafka sink connector
        """
        properties = {
            'bootstrap.servers': self.kafka_brokers,
        }

        kafka_sink = FlinkKafkaProducer(
            topic,
            SimpleStringSchema(),
            properties
        )

        logger.info(f"Created Kafka sink for topic: {topic}")
        return kafka_sink

    def create_elasticsearch_sink(self):
        """
        Create an Elasticsearch sink connector for storing processed tweets.

        Note: This requires elasticsearch-py and flink-connector-elasticsearch dependencies.
        Current implementation is a placeholder for future enhancement.

        Returns:
            Elasticsearch sink connector (implementation varies based on Flink version)
        """
        # TODO: ELASTICSEARCH SINK IMPLEMENTATION
        # Implement Elasticsearch sink using one of:
        # 1. Flink Elasticsearch Connector (for Flink >= 1.11)
        #    - Requires: elasticsearch-py, flink-connector-elasticsearch
        #    - Batches writes for efficiency
        #    - Handles Elasticsearch failures with retry logic
        # 2. Custom sink using elasticsearch-py directly
        #    - More control but requires manual batching and error handling
        #
        # Example using Elasticsearch connector:
        # from pyflink.datastream.connectors.elasticsearch import Elasticsearch7SinkBuilder
        #
        # def create_elasticsearch_sink():
        #     es_hosts = self.config.get('elasticsearch', {}).get('hosts', ['localhost:9200'])
        #     index_name = self.config.get('elasticsearch', {}).get('indices', {}).get('tweets', {}).get('name')
        #
        #     sink_builder = (
        #         Elasticsearch7SinkBuilder()
        #         .set_hosts(es_hosts)
        #         .set_index(index_name)
        #         .set_type('_doc')
        #         .set_bulk_flush_max_size(100)
        #         .set_bulk_flush_interval(1000)
        #         .set_bulk_flush_backoff_delay(3)
        #         .set_bulk_flush_backoff_max_retries(3)
        #     )
        #     return sink_builder.build()

        logger.warning("Elasticsearch sink not yet implemented. Using Kafka sink instead.")
        return self.create_kafka_sink('processed_tweets')

    def run(self, source_topic: str = 'raw_tweets', sink_topic: str = 'processed_tweets'):
        """
        Execute the sentiment analysis Flink job.

        Pipeline Flow:
            1. Consume raw tweets from Kafka
            2. Parse JSON to tweet objects
            3. Apply SentimentAnalysisMapFunction for sentiment scoring
            4. Output enriched tweets to Elasticsearch/Kafka

        Args:
            source_topic (str): Kafka topic containing raw tweets
            sink_topic (str): Kafka topic for processed tweets (if using Kafka sink)

        Raises:
            Exception: If job execution fails
        """
        try:
            # Create Kafka source
            kafka_source = self.create_kafka_source(source_topic)
            data_stream = self.env.add_source(kafka_source)

            # Parse JSON from Kafka
            def parse_json(json_str: str) -> dict:
                """Parse JSON string to dictionary."""
                return json.loads(json_str)

            parsed_stream = data_stream.map(parse_json)

            # Apply sentiment analysis transformation
            sentiment_stream = parsed_stream.map(
                SentimentAnalysisMapFunction(self.config),
                output_type=Types.MAP(Types.STRING(), Types.STRING())
            )

            # Convert enriched tweets back to JSON strings
            def convert_to_json(tweet_dict: dict) -> str:
                """Convert dictionary to JSON string."""
                return json.dumps(tweet_dict)

            output_stream = sentiment_stream.map(convert_to_json)

            # Add sink (output to Kafka or Elasticsearch)
            kafka_sink = self.create_kafka_sink(sink_topic)
            output_stream.add_sink(kafka_sink)

            # TODO: ALTERNATIVE SINK - ELASTICSEARCH
            # Uncomment below to output directly to Elasticsearch
            # es_sink = self.create_elasticsearch_sink()
            # output_stream.add_sink(es_sink)

            logger.info(f"Starting Flink job: {source_topic} -> sentiment analysis -> {sink_topic}")

            # Execute the job
            self.env.execute("Sentiment Analysis Pipeline")

        except Exception as e:
            logger.error(f"Error executing Flink job: {e}")
            raise


def main():
    """
    Entry point for the Flink sentiment analysis job.

    This function demonstrates how to run the sentiment analysis pipeline.
    In production, this would be invoked by the Flink job manager.
    """
    try:
        # Create and run the Flink job
        flink_job = SentimentAnalysisFlink()
        flink_job.run(
            source_topic='raw_tweets',
            sink_topic='processed_tweets'
        )
    except Exception as e:
        logger.error(f"Fatal error in Flink job: {e}")
        raise


if __name__ == '__main__':
    main()

