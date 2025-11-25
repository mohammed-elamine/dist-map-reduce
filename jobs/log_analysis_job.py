"""
Log Analysis MapReduce Job

Example of a different MapReduce task: analyze logs by severity level.
Demonstrates how to create custom jobs for the modular framework.

Input format: Each line is a log entry like:
2025-11-16 10:30:45 ERROR Failed to connect to database
2025-11-16 10:30:46 INFO User logged in successfully
"""

import re

def mapper(key, value):
    """
    Map function for log analysis.
    
    Extracts severity level from log lines and emits (level, 1).
    
    Args:
        key (str): Input key (log filename)
        value (str): Input value (log line)
        
    Yields:
        tuple: (severity_level, 1) pairs
    """
    # Parse log line: expect format "YYYY-MM-DD HH:MM:SS LEVEL message"
    # Example: "2025-11-16 10:30:45 ERROR Failed to connect"
    
    parts = value.split(maxsplit=3)
    if len(parts) >= 3:
        # Extract severity level (3rd field)
        severity = parts[2].upper()
        
        # Filter for known log levels
        if severity in ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL']:
            yield (severity, 1)


def reducer(key, values):
    """
    Reduce function for log analysis.
    
    Counts total occurrences of each severity level.
    
    Args:
        key (str): Severity level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        values (list): List of counts [1, 1, 1, ...]
        
    Yields:
        tuple: (severity_level, total_count)
    """
    yield (key, sum(values))


def combiner(key, values):
    """
    Combiner function for log analysis.
    
    Pre-aggregates counts on mapper side to reduce shuffle volume.
    
    Args:
        key (str): Severity level
        values (list): List of counts from local map
        
    Yields:
        tuple: (severity_level, partial_count)
    """
    yield (key, sum(values))
