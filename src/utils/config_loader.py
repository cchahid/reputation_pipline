"""
Configuration Loader Module

Loads and validates YAML configuration from config/config.yaml
Supports environment variable interpolation for sensitive values.
"""

import os
import yaml
from typing import Dict, Any, Optional
from pathlib import Path

from src.utils.logger import get_logger

logger = get_logger(__name__)


def load_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """
    Load configuration from YAML file.

    Supports environment variable interpolation using ${VAR_NAME} syntax.
    Example: kafka_broker: ${KAFKA_BROKERS:-localhost:9092}

    Args:
        config_path (str, optional): Path to config.yaml. If None, uses default location.

    Returns:
        dict: Configuration dictionary

    Raises:
        FileNotFoundError: If config file is not found
        yaml.YAMLError: If YAML is invalid
    """
    if config_path is None:
        # Default to config/config.yaml relative to project root
        config_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
            'config',
            'config.yaml'
        )

    config_path = Path(config_path).resolve()

    if not config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    logger.info(f"Loading configuration from: {config_path}")

    try:
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)

        # Interpolate environment variables
        config = _interpolate_env_vars(config)

        logger.debug(f"Configuration loaded successfully")
        return config

    except yaml.YAMLError as e:
        logger.error(f"Invalid YAML in config file: {e}")
        raise
    except Exception as e:
        logger.error(f"Error loading configuration: {e}")
        raise


def _interpolate_env_vars(obj: Any) -> Any:
    """
    Recursively interpolate environment variables in configuration.

    Supports ${VAR_NAME} and ${VAR_NAME:-default_value} syntax.

    Args:
        obj: Configuration object (dict, list, or string)

    Returns:
        Configuration object with environment variables interpolated
    """
    if isinstance(obj, dict):
        return {key: _interpolate_env_vars(value) for key, value in obj.items()}
    elif isinstance(obj, list):
        return [_interpolate_env_vars(item) for item in obj]
    elif isinstance(obj, str):
        return _interpolate_string(obj)
    else:
        return obj


def _interpolate_string(value: str) -> str:
    """
    Interpolate environment variables in a string.

    Supports:
    - ${VAR_NAME} - Required environment variable
    - ${VAR_NAME:-default} - Optional with default value

    Args:
        value (str): String that may contain environment variable references

    Returns:
        str: String with variables interpolated
    """
    import re

    def replace_var(match):
        var_expr = match.group(1)

        # Handle ${VAR:-default} format
        if ':-' in var_expr:
            var_name, default_value = var_expr.split(':-', 1)
            return os.getenv(var_name, default_value)
        else:
            # Handle ${VAR} format
            var_value = os.getenv(var_expr)
            if var_value is None:
                logger.warning(f"Environment variable not set: {var_expr}")
                return match.group(0)  # Return original if not found
            return var_value

    # Replace ${...} patterns
    return re.sub(r'\$\{([^}]+)\}', replace_var, value)


def get_config_value(config: Dict[str, Any], key_path: str, default: Any = None) -> Any:
    """
    Get a nested configuration value using dot notation.

    Args:
        config (dict): Configuration dictionary
        key_path (str): Dot-separated path (e.g., 'kafka.brokers')
        default: Default value if key not found

    Returns:
        Configuration value or default

    Example:
        config = load_config()
        brokers = get_config_value(config, 'kafka.brokers')
    """
    keys = key_path.split('.')
    value = config

    for key in keys:
        if isinstance(value, dict):
            value = value.get(key)
            if value is None:
                return default
        else:
            return default

    return value

