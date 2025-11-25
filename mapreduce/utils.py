"""
Utility functions for MapReduce framework.
"""

import socket
from typing import Optional


def find_available_port(start_port: int = 5050, max_tries: int = 100, host: str = '0.0.0.0') -> Optional[int]:
    """
    Find the first available TCP port starting from start_port.
    
    Args:
        start_port: Starting port number to try
        max_tries: Maximum number of ports to try
        host: Host address to bind to (default: 0.0.0.0 for all interfaces)
    
    Returns:
        Available port number, or None if no port found
    
    Example:
        >>> port = find_available_port(5050)
        >>> print(f"Found available port: {port}")
    """
    port = start_port
    for _ in range(max_tries):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                s.bind((host, port))
                return port
        except OSError:
            port += 1
    return None


def is_port_available(port: int, host: str = '0.0.0.0') -> bool:
    """
    Check if a specific port is available.
    
    Args:
        port: Port number to check
        host: Host address to check (default: 0.0.0.0)
    
    Returns:
        True if port is available, False otherwise
    """
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((host, port))
            return True
    except OSError:
        return False
