"""
Monitoring Worker for MapReduce Framework

Provides centralized metadata services:
- Path resolution (glob pattern expansion on NFS)
- Worker registry access
- File existence validation

Runs on a machine with NFS access and communicates with scheduler via sockets.
"""

import os
import sys
import json
import glob
import socket
import logging
import threading
import signal
import atexit
from typing import List, Dict, Any, Optional

# Handle imports for both direct execution and module execution
try:
    from .port_registry import PortRegistry
except ImportError:
    from mapreduce.port_registry import PortRegistry


class MonitoringWorker:
    """
    Monitoring worker that provides metadata services to the scheduler.
    
    Services:
    - resolve_paths: Expand glob patterns and validate existence
    - get_workers: Return current worker registry
    - ping: Health check
    """
    
    def __init__(self, host: str, port: int, registry_path: str, log_dir: str = "logs"):
        """
        Initialize monitoring worker.
        
        Args:
            host: Host to bind socket server
            port: Port for socket server
            registry_path: Path to worker registry file
            log_dir: Directory for log files
        """
        self.host = host
        self.port = port
        self.registry_path = registry_path
        self.log_dir = log_dir
        
        # Setup logging
        self.logger = self._setup_logging(log_dir)
        
        # Initialize port registry (local access, not remote)
        self.port_registry = PortRegistry(registry_path, is_remote=False)
        
        # Socket server
        self.server_socket = None
        self.running = False
        self.worker_id = None  # Set during registration
        
        # Register cleanup handlers
        atexit.register(self._cleanup)
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)
        
        self.logger.info(f"MonitoringWorker initialized on {host}:{port}")
    
    def _setup_logging(self, log_dir: str) -> logging.Logger:
        """Setup logging for monitoring worker."""
        os.makedirs(log_dir, exist_ok=True)
        
        # Create logger
        logger = logging.getLogger("MonitoringWorker")
        logger.setLevel(logging.DEBUG)
        logger.handlers.clear()
        
        # Formatter
        formatter = logging.Formatter(
            '%(asctime)s | MonitoringWorker | %(levelname)-8s | %(funcName)-25s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        
        # File handler
        log_file = os.path.join(log_dir, "monitoring_worker.log")
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
        
        # Console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)
        
        return logger
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        self.logger.info(f"Received signal {signum}, shutting down...")
        self.stop()
        sys.exit(0)
    
    def _cleanup(self):
        """Cleanup on shutdown."""
        self.logger.info("Cleaning up monitoring worker...")
        if self.server_socket:
            try:
                self.server_socket.close()
            except:
                pass
        
        # Unregister from port registry
        if self.worker_id:
            try:
                self.port_registry.unregister_worker(worker_id=self.worker_id)
                self.logger.info(f"✓ Unregistered from port registry: {self.worker_id}")
                self.worker_id = None  # Mark as cleaned up
            except Exception as e:
                self.logger.warning(f"Failed to unregister from port registry: {e}")
    
    def start(self):
        """Start the monitoring worker socket server."""
        try:
            # Register with port registry as monitoring worker
            hostname = socket.gethostname()
            self.worker_id = self.port_registry.register_worker(
                hostname=hostname,
                port=self.port,
                worker_type="monitoring"
            )
            self.logger.info(f"Registered as monitoring worker: {self.worker_id}")
            
            # Create socket server
            self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_socket.bind((self.host, self.port))
            self.server_socket.listen(5)
            self.running = True
            
            self.logger.info(f"Monitoring worker listening on {self.host}:{self.port}")
            
            # Accept connections
            while self.running:
                try:
                    client_socket, address = self.server_socket.accept()
                    self.logger.debug(f"Connection from {address}")
                    
                    # Handle in separate thread
                    thread = threading.Thread(
                        target=self._handle_client,
                        args=(client_socket,),
                        daemon=True
                    )
                    thread.start()
                    
                except Exception as e:
                    if self.running:
                        self.logger.error(f"Error accepting connection: {e}")
        
        except Exception as e:
            self.logger.error(f"Failed to start monitoring worker: {e}")
            raise
    
    def stop(self):
        """Stop the monitoring worker."""
        self.running = False
        if self.server_socket:
            try:
                self.server_socket.close()
            except:
                pass
    
    def _handle_client(self, client_socket: socket.socket):
        """
        Handle client request.
        
        Request format (JSON):
        {
            "command": "resolve_paths" | "get_workers" | "ping",
            "patterns": [...],  # For resolve_paths
            "path_type": "file" | "dir"  # For resolve_paths
        }
        
        Response format (JSON):
        {
            "status": "success" | "error",
            "data": ...,
            "error": "error message"  # If status is error
        }
        """
        try:
            # Receive request
            data = b""
            while True:
                chunk = client_socket.recv(4096)
                if not chunk:
                    break
                data += chunk
                # Check if we have complete JSON (simple heuristic)
                try:
                    json.loads(data.decode('utf-8'))
                    break
                except json.JSONDecodeError:
                    continue
            
            if not data:
                return
            
            request = json.loads(data.decode('utf-8'))
            command = request.get('command')
            
            self.logger.debug(f"Received command: {command}")
            
            # Route command
            if command == 'resolve_paths':
                response = self._resolve_paths(
                    request.get('patterns', []),
                    request.get('path_type', 'file')
                )
            elif command == 'get_workers':
                response = self._get_workers()
            elif command == 'get_file_sizes':
                response = self._get_file_sizes(request.get('files', []))
            elif command == 'count_files_in_dir':
                response = self._count_files_in_dir(request.get('directory'))
            elif command == 'ping':
                response = {'status': 'success', 'data': 'pong'}
            else:
                response = {
                    'status': 'error',
                    'error': f'Unknown command: {command}'
                }
            
            # Send response
            response_data = json.dumps(response).encode('utf-8')
            client_socket.sendall(response_data)
            
        except Exception as e:
            self.logger.error(f"Error handling client: {e}")
            error_response = {
                'status': 'error',
                'error': str(e)
            }
            try:
                client_socket.sendall(json.dumps(error_response).encode('utf-8'))
            except:
                pass
        finally:
            client_socket.close()
    
    def _resolve_paths(self, patterns: List[str], path_type: str = 'file') -> Dict[str, Any]:
        """
        Expand glob patterns and validate existence.
        
        Args:
            patterns: List of path patterns (can include glob patterns)
            path_type: 'file' or 'dir'
            
        Returns:
            Response dict with resolved paths
        """
        try:
            self.logger.info(f"🔍 DEBUG: Resolving {len(patterns)} pattern(s) for type='{path_type}'")
            self.logger.info(f"🔍 DEBUG: Patterns: {patterns}")
            self.logger.info(f"🔍 DEBUG: Current working directory: {os.getcwd()}")
            
            results = []
            check_func = os.path.isfile if path_type == 'file' else os.path.isdir
            
            for pattern in patterns:
                self.logger.info(f"🔍 DEBUG: Processing pattern: '{pattern}'")
                
                # Check if pattern contains glob characters
                if '*' in pattern or '?' in pattern or '[' in pattern:
                    self.logger.info(f"🔍 DEBUG: Pattern contains glob characters, expanding...")
                    # Expand glob pattern
                    matches = glob.glob(pattern)
                    self.logger.info(f"🔍 DEBUG: glob.glob('{pattern}') returned {len(matches)} match(es)")
                    if matches:
                        self.logger.info(f"🔍 DEBUG: Matches: {matches[:10]}{'...' if len(matches) > 10 else ''}")
                    
                    # Filter by type
                    valid_matches = [m for m in matches if check_func(m)]
                    self.logger.info(f"🔍 DEBUG: After filtering by type '{path_type}': {len(valid_matches)} valid match(es)")
                    results.extend(valid_matches)
                    self.logger.debug(f"Pattern '{pattern}' matched {len(valid_matches)} {path_type}(s)")
                else:
                    self.logger.info(f"🔍 DEBUG: Literal path (no glob), checking existence...")
                    # Literal path - check if exists
                    if check_func(pattern):
                        self.logger.info(f"🔍 DEBUG: ✓ Path exists: {pattern}")
                        results.append(pattern)
                    else:
                        self.logger.info(f"🔍 DEBUG: ✗ Path not found: {pattern}")
                        self.logger.debug(f"{path_type.capitalize()} not found: {pattern}")
            
            # Remove duplicates and sort
            results = sorted(list(set(results)))
            
            self.logger.info(f"🔍 DEBUG: Final result: {len(results)} {path_type}(s)")
            if results:
                self.logger.info(f"🔍 DEBUG: Results: {results[:10]}{'...' if len(results) > 10 else ''}")
            
            return {
                'status': 'success',
                'data': results,
                'count': len(results)
            }
            
        except Exception as e:
            self.logger.error(f"Error resolving paths: {e}")
            return {
                'status': 'error',
                'error': str(e)
            }
    
    def _get_workers(self) -> Dict[str, Any]:
        """
        Get current worker registry.
        
        Returns:
            Response dict with worker information
        """
        try:
            workers = self.port_registry.get_all_workers()
            return {
                'status': 'success',
                'data': workers,
                'count': len(workers)
            }
        except Exception as e:
            self.logger.error(f"Error getting workers: {e}")
            return {
                'status': 'error',
                'error': str(e)
            }
    
    def _get_file_sizes(self, files: List[str]) -> Dict[str, Any]:
        """
        Get file sizes for multiple files.
        
        Args:
            files: List of file paths
            
        Returns:
            Response dict with file sizes (path -> size in bytes)
        """
        try:
            self.logger.info(f"🔍 DEBUG: Getting sizes for {len(files)} file(s)")
            file_sizes = {}
            
            for fpath in files:
                try:
                    size = os.path.getsize(fpath)
                    file_sizes[fpath] = size
                    self.logger.debug(f"File {fpath}: {size} bytes")
                except OSError as e:
                    self.logger.warning(f"Cannot get size for {fpath}: {e}")
                    file_sizes[fpath] = 0
            
            self.logger.info(f"🔍 DEBUG: Retrieved sizes for {len(file_sizes)} file(s)")
            return {
                'status': 'success',
                'data': file_sizes
            }
        except Exception as e:
            self.logger.error(f"Error getting file sizes: {e}")
            return {
                'status': 'error',
                'error': str(e)
            }
    
    def _count_files_in_dir(self, directory: Optional[str]) -> Dict[str, Any]:
        """
        Count number of files in a directory.
        
        Args:
            directory: Directory path
            
        Returns:
            Response dict with file count
        """
        try:
            if not directory:
                return {
                    'status': 'error',
                    'error': 'No directory specified'
                }
            
            if not os.path.exists(directory):
                self.logger.warning(f"Directory not found: {directory}")
                return {
                    'status': 'success',
                    'data': 0
                }
            
            if not os.path.isdir(directory):
                return {
                    'status': 'error',
                    'error': f'Not a directory: {directory}'
                }
            
            # Count files (not directories)
            file_count = len([f for f in os.listdir(directory) if os.path.isfile(os.path.join(directory, f))])
            
            self.logger.debug(f"Counted {file_count} file(s) in {directory}")
            
            return {
                'status': 'success',
                'data': file_count
            }
            
        except Exception as e:
            self.logger.error(f"Error counting files in directory: {e}")
            return {
                'status': 'error',
                'error': str(e)
            }


class MonitoringWorkerClient:
    """
    Client for communicating with MonitoringWorker.
    
    Used by scheduler to send requests to monitoring worker.
    """
    
    def __init__(self, host: str, port: int, timeout: int = 30):
        """
        Initialize client.
        
        Args:
            host: MonitoringWorker host
            port: MonitoringWorker port
            timeout: Socket timeout in seconds
        """
        self.host = host
        self.port = port
        self.timeout = timeout
        self.logger = logging.getLogger("MonitoringWorkerClient")
    
    def _send_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """
        Send request to monitoring worker and get response.
        
        Args:
            request: Request dictionary
            
        Returns:
            Response dictionary
        """
        try:
            # Create socket
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(self.timeout)
            sock.connect((self.host, self.port))
            
            # Send request
            request_data = json.dumps(request).encode('utf-8')
            sock.sendall(request_data)
            
            # Receive response
            data = b""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                data += chunk
                # Try to parse JSON
                try:
                    response = json.loads(data.decode('utf-8'))
                    break
                except json.JSONDecodeError:
                    continue
            
            sock.close()
            
            if not data:
                raise Exception("Empty response from monitoring worker")
            
            return response
            
        except Exception as e:
            self.logger.error(f"Failed to communicate with monitoring worker: {e}")
            raise
    
    def resolve_paths(self, patterns: List[str], path_type: str = 'file') -> Optional[List[str]]:
        """
        Resolve glob patterns to actual paths.
        
        Args:
            patterns: List of path patterns
            path_type: 'file' or 'dir'
            
        Returns:
            List of resolved paths, or None if error
        """
        try:
            request = {
                'command': 'resolve_paths',
                'patterns': patterns,
                'path_type': path_type
            }
            response = self._send_request(request)
            
            if response['status'] == 'success':
                return response['data']
            else:
                self.logger.error(f"Error from monitoring worker: {response.get('error')}")
                return None
                
        except Exception as e:
            self.logger.error(f"Failed to resolve paths: {e}")
            return None
    
    def get_workers(self) -> Optional[Dict[str, Any]]:
        """
        Get current worker registry.
        
        Returns:
            Worker registry dict, or None if error
        """
        try:
            request = {'command': 'get_workers'}
            response = self._send_request(request)
            
            if response['status'] == 'success':
                return response['data']
            else:
                self.logger.error(f"Error from monitoring worker: {response.get('error')}")
                return None
                
        except Exception as e:
            self.logger.error(f"Failed to get workers: {e}")
            return None
    
    def ping(self) -> bool:
        """
        Check if monitoring worker is alive.
        
        Returns:
            True if alive, False otherwise
        """
        try:
            request = {'command': 'ping'}
            response = self._send_request(request)
            return response['status'] == 'success'
        except:
            return False
    
    def is_alive(self) -> bool:
        """Alias for ping()."""
        return self.ping()
    
    def count_files_in_dir(self, directory: str) -> Optional[int]:
        """
        Count number of files in a directory.
        
        Args:
            directory: Directory path
            
        Returns:
            Number of files, or None if error
        """
        try:
            request = {
                'command': 'count_files_in_dir',
                'directory': directory
            }
            response = self._send_request(request)
            
            if response['status'] == 'success':
                return response['data']
            else:
                self.logger.error(f"Error from monitoring worker: {response.get('error')}")
                return None
                
        except Exception as e:
            self.logger.error(f"Failed to count files: {e}")
            return None
    
    def get_file_sizes(self, files: List[str]) -> Optional[Dict[str, int]]:
        """
        Get file sizes for multiple files.
        
        Args:
            files: List of file paths
            
        Returns:
            Dict mapping file path to size in bytes, or None if error
        """
        try:
            request = {
                'command': 'get_file_sizes',
                'files': files
            }
            response = self._send_request(request)
            
            if response['status'] == 'success':
                return response['data']
            else:
                self.logger.error(f"Error from monitoring worker: {response.get('error')}")
                return None
                
        except Exception as e:
            self.logger.error(f"Failed to get file sizes: {e}")
            return None


def main():
    """Main entry point for running monitoring worker."""
    import argparse
    
    # Import find_available_port for auto-port support
    try:
        from .utils import find_available_port
    except ImportError:
        import sys
        sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        from mapreduce.utils import find_available_port
    
    parser = argparse.ArgumentParser(description='MapReduce Monitoring Worker')
    parser.add_argument('--host', default='0.0.0.0', help='Host to bind to')
    parser.add_argument('--port', type=int, help='Port to listen on')
    parser.add_argument('--auto-port', action='store_true', help='Automatically find available port')
    parser.add_argument('--registry-path', required=True, help='Path to worker registry file')
    parser.add_argument('--log-dir', default='logs', help='Directory for log files')
    
    args = parser.parse_args()
    
    # Determine port
    if args.auto_port:
        port = find_available_port()
        print(f"Auto-selected port: {port}")
    elif args.port:
        port = args.port
    else:
        parser.error("Either --port or --auto-port must be specified")
    
    # Create monitoring worker
    worker = MonitoringWorker(
        host=args.host,
        port=port,
        registry_path=args.registry_path,
        log_dir=args.log_dir
    )
    
    # Start server
    try:
        worker.start()
    except KeyboardInterrupt:
        print("\nShutting down...")
        worker.stop()


if __name__ == '__main__':
    main()
