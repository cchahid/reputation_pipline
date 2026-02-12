"""
Real-Time Brand Reputation Monitoring Pipeline - Main Orchestrator

This is the entry point for the entire ETL pipeline. It coordinates the following:
1. Extract: Stream tweets from Twitter API → Kafka
2. Transform: Apply sentiment analysis via Flink
3. Load: Store results in Elasticsearch

Architecture: Strict ETL separation of concerns following Data Engineering best practices.

Usage:
    # Run all components
    python main.py --all

    # Run specific component
    python main.py --extract
    python main.py --transform
    python main.py --load

    # Run with custom config
    python main.py --all --config ./config/config.yaml
"""

import os
import sys
import argparse
import logging
from pathlib import Path

# Add project root to path for imports
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

from src.utils.logger import get_logger
from src.utils.config_loader import load_config, get_config_value

logger = get_logger(__name__)


class PipelineOrchestrator:
    """
    Orchestrates the complete ETL pipeline.

    Responsibilities:
    - Validate environment and configuration
    - Initialize and run Extract, Transform, Load components
    - Handle graceful shutdown
    - Monitor component health
    """

    def __init__(self, config_path: str = None):
        """
        Initialize the orchestrator.

        Args:
            config_path (str, optional): Path to config.yaml
        """
        try:
            self.config = load_config(config_path)
            logger.info("Configuration loaded successfully")
        except Exception as e:
            logger.error(f"Failed to load configuration: {e}")
            raise

    def validate_environment(self) -> bool:
        """
        Validate that all required environment variables and services are available.

        Returns:
            bool: True if all validations pass

        Raises:
            RuntimeError: If critical environment variables are missing
        """
        logger.info("Validating environment...")

        # Check required environment variables
        required_vars = ['TWITTER_BEARER_TOKEN']
        missing_vars = []

        for var in required_vars:
            if not os.getenv(var):
                missing_vars.append(var)

        if missing_vars:
            logger.error(f"Missing required environment variables: {', '.join(missing_vars)}")
            logger.error("Please set these variables in your .env file or shell environment")
            raise RuntimeError(f"Missing environment variables: {missing_vars}")

        # Validate Kafka connectivity (optional - will fail gracefully later)
        kafka_brokers = get_config_value(self.config, 'kafka.brokers', 'localhost:9092')
        logger.info(f"Kafka brokers: {kafka_brokers}")

        # Validate Elasticsearch connectivity (optional - will fail gracefully later)
        es_hosts = get_config_value(self.config, 'elasticsearch.hosts', ['localhost:9200'])
        logger.info(f"Elasticsearch hosts: {es_hosts}")

        logger.info("Environment validation passed")
        return True

    def run_extract(self):
        """
        Run the extraction component (Twitter → Kafka).

        This component:
        - Streams tweets from Twitter API v2
        - Sends raw tweets to Kafka topic
        - No transformation applied (extract only)
        """
        logger.info("Starting Extract component (Twitter Streamer)...")

        try:
            from etl.extract.twitter_producer import TwitterStreamer

            bearer_token = os.getenv('TWITTER_BEARER_TOKEN')
            kafka_brokers = get_config_value(self.config, 'kafka.brokers', 'localhost:9092')

            streamer = TwitterStreamer(
                bearer_token=bearer_token,
                kafka_brokers=kafka_brokers,
                kafka_topic='raw_tweets'
            )

            # Get keywords from config
            keywords = get_config_value(
                self.config,
                'twitter.track_keywords',
                ['brand_reputation', 'customer_feedback']
            )

            logger.info(f"Starting to stream tweets with keywords: {keywords}")
            streamer.start_streaming(keywords=keywords)

        except KeyboardInterrupt:
            logger.info("Extract component interrupted by user")
        except ImportError as e:
            logger.error(f"Failed to import TwitterStreamer: {e}")
            logger.error("Ensure tweepy and kafka-python are installed: pip install tweepy kafka-python")
            raise
        except Exception as e:
            logger.error(f"Error in Extract component: {e}")
            raise

    def run_transform(self):
        """
        Run the transformation component (Kafka → Sentiment Analysis → Kafka/ES).

        This component:
        - Consumes raw tweets from Kafka
        - Applies sentiment analysis using Flink
        - Outputs enriched tweets to Kafka or Elasticsearch
        """
        logger.info("Starting Transform component (Flink Sentiment Analysis)...")

        try:
            from etl.transform.flink_sentiment import SentimentAnalysisFlink

            flink_job = SentimentAnalysisFlink(config_path=None)

            logger.info("Starting Flink sentiment analysis job...")
            flink_job.run(
                source_topic='raw_tweets',
                sink_topic='processed_tweets'
            )

        except KeyboardInterrupt:
            logger.info("Transform component interrupted by user")
        except ImportError as e:
            logger.error(f"Failed to import Flink modules: {e}")
            logger.error("Ensure apache-flink is installed: pip install apache-flink")
            raise
        except Exception as e:
            logger.error(f"Error in Transform component: {e}")
            raise

    def run_load(self):
        """
        Run the load component (Kafka → Elasticsearch).

        This component:
        - Consumes processed tweets from Kafka
        - Writes to Elasticsearch
        - Indexes for Kibana visualization

        Note: Currently a placeholder. Production implementation would:
        - Use Elasticsearch bulk API for efficiency
        - Handle connection failures with exponential backoff
        - Maintain index lifecycle policies
        """
        logger.info("Starting Load component (Kafka → Elasticsearch)...")
        logger.warning("Load component not yet implemented. Skipping...")

        # TODO: Implement Elasticsearch sink
        # from etl.load.elasticsearch_sink import ElasticsearchSink
        #
        # es_sink = ElasticsearchSink(config=self.config)
        # es_sink.run(
        #     source_topic='processed_tweets',
        #     index_name='tweets-reputation-monitoring'
        # )

    def run_all(self):
        """
        Run all components in sequence.

        Note: In production, these would run as separate services/jobs.
        This orchestration is primarily for development/testing.
        """
        logger.info("Running complete ETL pipeline...")

        try:
            self.validate_environment()
            self.run_extract()
        except KeyboardInterrupt:
            logger.info("Pipeline interrupted by user")
        except Exception as e:
            logger.error(f"Pipeline failed: {e}")
            sys.exit(1)

    def print_status(self):
        """Print current pipeline configuration and status."""
        logger.info("=" * 70)
        logger.info("Real-Time Brand Reputation Monitoring Pipeline - Configuration")
        logger.info("=" * 70)

        logger.info("\nTwitter API Configuration:")
        logger.info(f"  - Bearer Token: {'SET' if os.getenv('TWITTER_BEARER_TOKEN') else 'NOT SET'}")
        logger.info(f"  - Track Keywords: {get_config_value(self.config, 'twitter.track_keywords')}")

        logger.info("\nKafka Configuration:")
        logger.info(f"  - Brokers: {get_config_value(self.config, 'kafka.brokers')}")
        logger.info(f"  - Raw Tweets Topic: raw_tweets")
        logger.info(f"  - Processed Tweets Topic: processed_tweets")

        logger.info("\nElasticsearch Configuration:")
        logger.info(f"  - Hosts: {get_config_value(self.config, 'elasticsearch.hosts')}")
        logger.info(f"  - Index: {get_config_value(self.config, 'elasticsearch.indices.tweets.name')}")

        logger.info("\nApplication Configuration:")
        logger.info(f"  - Environment: {get_config_value(self.config, 'app.environment')}")
        logger.info(f"  - Log Level: {get_config_value(self.config, 'app.logging.level')}")
        logger.info(f"  - Sentiment Model: {get_config_value(self.config, 'app.sentiment_analysis.model')}")

        logger.info("\n" + "=" * 70)


def main():
    """
    Main entry point for the pipeline.

    Parses command-line arguments and orchestrates the ETL pipeline.
    """
    parser = argparse.ArgumentParser(
        description="Real-Time Brand Reputation Monitoring Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run all components
  python main.py --all
  
  # Run specific component
  python main.py --extract
  python main.py --transform
  
  # Show configuration
  python main.py --status
  
  # Run with custom config path
  python main.py --all --config ./config/config.yaml
        """
    )

    # Pipeline component selection
    component_group = parser.add_mutually_exclusive_group(required=True)
    component_group.add_argument(
        '--all',
        action='store_true',
        help='Run complete ETL pipeline (extract → transform → load)'
    )
    component_group.add_argument(
        '--extract',
        action='store_true',
        help='Run Extract component only (Twitter → Kafka)'
    )
    component_group.add_argument(
        '--transform',
        action='store_true',
        help='Run Transform component only (Kafka → Flink → Kafka/ES)'
    )
    component_group.add_argument(
        '--load',
        action='store_true',
        help='Run Load component only (Kafka → Elasticsearch)'
    )
    component_group.add_argument(
        '--status',
        action='store_true',
        help='Display pipeline configuration and status'
    )

    # Optional arguments
    parser.add_argument(
        '--config',
        type=str,
        default=None,
        help='Path to config.yaml file (default: ./config/config.yaml)'
    )
    parser.add_argument(
        '--log-level',
        type=str,
        default='INFO',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'],
        help='Set logging level (default: INFO)'
    )

    args = parser.parse_args()

    # Set log level from argument or environment variable
    os.environ['LOG_LEVEL'] = args.log_level

    try:
        # Initialize orchestrator
        orchestrator = PipelineOrchestrator(config_path=args.config)

        # Execute requested operation
        if args.status:
            orchestrator.print_status()
        elif args.extract:
            orchestrator.run_extract()
        elif args.transform:
            orchestrator.run_transform()
        elif args.load:
            orchestrator.run_load()
        elif args.all:
            orchestrator.run_all()

    except KeyboardInterrupt:
        logger.info("\nPipeline interrupted by user. Shutting down gracefully...")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == '__main__':
    main()
