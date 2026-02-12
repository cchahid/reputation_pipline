"""
Centralized Logging Configuration

Provides a consistent logging format across the entire pipeline.
Uses structured JSON logging for better searchability in Elasticsearch/Kibana.
"""

import logging
import sys
import os
from typing import Optional


def get_logger(name: str, log_level: Optional[str] = None) -> logging.Logger:
    """
    Get a configured logger instance.

    Args:
        name (str): Logger name (typically __name__)
        log_level (str, optional): Log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)

    Returns:
        logging.Logger: Configured logger instance
    """
    logger = logging.getLogger(name)

    # Only configure if not already configured
    if not logger.handlers:
        # Get log level from parameter or environment variable
        if log_level is None:
            log_level = os.getenv('LOG_LEVEL', 'INFO')

        logger.setLevel(getattr(logging, log_level.upper(), logging.INFO))

        # Console handler with formatted output
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(getattr(logging, log_level.upper(), logging.INFO))

        # Formatter
        formatter = logging.Formatter(
            '[%(asctime)s] [%(name)s] [%(levelname)s] %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        console_handler.setFormatter(formatter)

        logger.addHandler(console_handler)

    return logger

