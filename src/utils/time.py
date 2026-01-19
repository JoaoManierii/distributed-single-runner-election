"""
Time utilities for the distributed election system.

Provides consistent time operations and sleep functions.
"""

import random
import time as time_module


def current_time() -> float:
    """
    Get the current time as Unix timestamp.
    
    Returns:
        Current time in seconds since epoch
    """
    return time_module.time()


def monotonic_time() -> float:
    """
    Get monotonic time for measuring durations.
    
    Monotonic time is not affected by system clock changes
    and is suitable for measuring elapsed time.
    
    Returns:
        Monotonic time in seconds
    """
    return time_module.monotonic()


def sleep(seconds: float) -> None:
    """
    Sleep for specified duration.
    
    Args:
        seconds: Duration to sleep in seconds
    """
    if seconds > 0:
        time_module.sleep(seconds)


def sleep_with_jitter(
    base_seconds: float,
    jitter_range: float = 0.5
) -> float:
    """
    Sleep for a duration with random jitter added.
    
    Adds a random value between 0 and jitter_range to the
    base sleep duration. Useful for avoiding thundering herd
    problems in distributed systems.
    
    Args:
        base_seconds: Base sleep duration in seconds
        jitter_range: Maximum jitter to add (default: 0.5s)
        
    Returns:
        Actual sleep duration (base + jitter)
    """
    jitter = random.uniform(0, jitter_range)
    actual_duration = base_seconds + jitter
    
    if actual_duration > 0:
        time_module.sleep(actual_duration)
    
    return actual_duration


def elapsed_since(start_time: float) -> float:
    """
    Calculate elapsed time since a start timestamp.
    
    Args:
        start_time: Start time (from current_time() or monotonic_time())
        
    Returns:
        Elapsed time in seconds
    """
    return time_module.time() - start_time


def is_timeout_exceeded(
    last_time: float,
    timeout: float
) -> bool:
    """
    Check if a timeout has been exceeded.
    
    Args:
        last_time: Timestamp of last event
        timeout: Timeout duration in seconds
        
    Returns:
        True if current_time - last_time > timeout
    """
    return elapsed_since(last_time) > timeout


def format_duration(seconds: float) -> str:
    """
    Format a duration in human-readable form.
    
    Args:
        seconds: Duration in seconds
        
    Returns:
        Formatted string (e.g., "2.5s", "1m 30s", "1h 5m")
    """
    if seconds < 60:
        return f"{seconds:.1f}s"
    elif seconds < 3600:
        minutes = int(seconds // 60)
        secs = seconds % 60
        return f"{minutes}m {secs:.0f}s"
    else:
        hours = int(seconds // 3600)
        minutes = int((seconds % 3600) // 60)
        return f"{hours}h {minutes}m"
