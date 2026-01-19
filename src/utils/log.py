"""
Logging configuration and utilities.

Provides structured logging with node_id and role information.
"""

import logging
import sys
from typing import Callable, Optional


# Default log format including timestamp, level, node info, and message
DEFAULT_FORMAT = (
    "%(asctime)s | %(levelname)-8s | "
    "node=%(node_id)s | role=%(role)s | "
    "%(name)s | %(message)s"
)

# Simple format without node info (for early startup)
SIMPLE_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"

# Date format
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


class NodeLoggerAdapter(logging.LoggerAdapter):
    """
    Logger adapter that adds node_id and role to log records.
    
    Uses supplier functions to get current values, allowing
    the logged values to change as node state changes.
    
    Attributes:
        node_id_supplier: Function returning current node_id
        role_supplier: Function returning current role
    """
    
    def __init__(
        self,
        logger: logging.Logger,
        node_id_supplier: Callable[[], int],
        role_supplier: Callable[[], str]
    ):
        """
        Initialize the logger adapter.
        
        Args:
            logger: Base logger instance
            node_id_supplier: Function returning current node_id
            role_supplier: Function returning current role
        """
        super().__init__(logger, {})
        self.node_id_supplier = node_id_supplier
        self.role_supplier = role_supplier
    
    def process(self, msg, kwargs):
        """Add node_id and role to the log record."""
        extra = kwargs.get("extra", {})
        extra["node_id"] = self.node_id_supplier()
        extra["role"] = self.role_supplier()
        kwargs["extra"] = extra
        return msg, kwargs


class NodeContextFilter(logging.Filter):
    """
    Logging filter that adds node context to all records.
    
    Uses supplier functions for dynamic values.
    """
    
    def __init__(
        self,
        node_id_supplier: Callable[[], int],
        role_supplier: Callable[[], str]
    ):
        """
        Initialize the filter.
        
        Args:
            node_id_supplier: Function returning current node_id
            role_supplier: Function returning current role
        """
        super().__init__()
        self.node_id_supplier = node_id_supplier
        self.role_supplier = role_supplier
    
    def filter(self, record):
        """Add node_id and role to the record."""
        record.node_id = self.node_id_supplier()
        record.role = self.role_supplier()
        return True


def setup_logging(
    level: int = logging.INFO,
    node_id_supplier: Optional[Callable[[], int]] = None,
    role_supplier: Optional[Callable[[], str]] = None
) -> None:
    """
    Configure logging for the application.
    
    Sets up a console handler with appropriate formatting.
    If node_id and role suppliers are provided, includes them
    in the log format.
    
    Args:
        level: Logging level (default: INFO)
        node_id_supplier: Optional function returning current node_id
        role_supplier: Optional function returning current role
    """
    # Get root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(level)
    
    # Remove existing handlers
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
    
    # Create console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(level)
    
    # Choose format based on whether we have node info
    if node_id_supplier and role_supplier:
        formatter = logging.Formatter(DEFAULT_FORMAT, DATE_FORMAT)
        context_filter = NodeContextFilter(node_id_supplier, role_supplier)
        console_handler.addFilter(context_filter)
    else:
        formatter = logging.Formatter(SIMPLE_FORMAT, DATE_FORMAT)
    
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)


def get_logger(
    name: str,
    node_id_supplier: Optional[Callable[[], int]] = None,
    role_supplier: Optional[Callable[[], str]] = None
) -> logging.Logger | NodeLoggerAdapter:
    """
    Get a logger instance, optionally with node context.
    
    If suppliers are provided, returns a NodeLoggerAdapter that
    automatically includes node_id and role in log messages.
    
    Args:
        name: Logger name
        node_id_supplier: Optional function returning current node_id
        role_supplier: Optional function returning current role
        
    Returns:
        Logger or NodeLoggerAdapter instance
    """
    logger = logging.getLogger(name)
    
    if node_id_supplier and role_supplier:
        return NodeLoggerAdapter(logger, node_id_supplier, role_supplier)
    
    return logger


def set_level(level: int) -> None:
    """
    Set the logging level for all loggers.
    
    Args:
        level: New logging level
    """
    logging.getLogger().setLevel(level)
    for handler in logging.getLogger().handlers:
        handler.setLevel(level)
