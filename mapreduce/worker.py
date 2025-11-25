import os
import socket
import threading
import argparse
import hashlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Tuple, Dict, Optional, Callable, Any
import signal
import logging
from datetime import datetime
import json
import shutil
import importlib.util
import sys
import time
import atexit
from .utils import find_available_port
from .port_registry import PortRegistry


DEFAULT_LOG_DIR = "logs"

class MapReduceWorker:
    """
    MapReduce Worker node that processes map and reduce tasks.
    
    Responsibilities:
    - Accept connections from scheduler and other workers
    - Process map tasks on assigned files
    - Shuffle intermediate results to appropriate workers
    - Perform reduce operations on collected data
    - Log all operations with dynamic index assignment
    """
    
    def __init__(self, port: int, cli_index: int, log_dir: str = None):
        """
        Initialize the MapReduce worker.
        
        Args:
            port: Port number to listen on
            cli_index: Initial command-line index (for logging)
            log_dir: Directory for log files (None = only use experiment-specific logs)
        """
        self.port = port
        self.cli_index = cli_index
        self.assigned_index: Optional[int] = None  # Set by scheduler
        
        # Generic key-value partition storage (for map phase)
        self.local_partition: Dict[Any, List[Any]] = {}  # Keys hashed to this worker
        self.lock = threading.Lock()
        
        # Reduce phase storage
        self.word_counts: Dict[str, int] = {}  # Deprecated - for backward compat
        
        # Intermediate storage directory (pull-based shuffle)
        self.intermediate_dir: Optional[str] = None
        
        # Job module and functions (dynamically loaded)
        self.job_module = None
        self.mapper_fn: Optional[Callable] = None
        self.reducer_fn: Optional[Callable] = None
        self.combiner_fn: Optional[Callable] = None
        self.partitioner_fn: Optional[Callable] = None  # Optional custom partitioner
        
        # Shutdown coordination
        self.stop_event = threading.Event()
        
        # Port registry directory: use shared location
        # For local: logs/port_registry (shared with scheduler)
        # For remote: <nfs_logs_dir>/port_registry (NFS shared storage)
        if log_dir is None:
            # No log dir specified - use default worker_logs in project root
            log_dir = os.path.join(DEFAULT_LOG_DIR, "worker_logs")
        if not os.path.isabs(log_dir):
            # Relative path - make absolute based on current working directory
            log_dir = os.path.abspath(log_dir)

        self.log_dir = log_dir
        
        # Remote/absolute path - use parent logs directory
        logs_parent = os.path.dirname(self.log_dir) if self.log_dir.endswith("worker_logs") else self.log_dir
        port_registry_dir = os.path.join(logs_parent, "port_registry")

        # Port registry for coordinator discovery
        self.port_registry = PortRegistry(registry_dir=port_registry_dir)
        self.worker_id: Optional[str] = None
        
        # Logging
        self.logger = self._setup_logging(cli_index, log_dir)
        
        # Signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        # Register cleanup handler for process exit
        atexit.register(self._cleanup_registry)
    
    @staticmethod
    def _get_hostname() -> str:
        """Get hostname: 'localhost' for local machines, actual hostname for remote."""
        hostname = socket.gethostname()
        try:
            # Resolve hostname to IP
            ip = socket.gethostbyname(hostname)
            # If resolves to loopback, we're on a local machine
            if ip.startswith('127.') or ip == '::1':
                return "localhost"
        except:
            pass
        # Remote machine or resolution failed - use short hostname
        return hostname.split('.')[0]
    
    def _setup_logging(self, worker_idx: int, log_dir: Optional[str]) -> logging.Logger:
        """Setup logging for worker with proper formatting.
        
        If log_dir is None, only console logging is enabled (experiment logs added later).
        If log_dir is provided, creates persistent log file.
        """
        hostname = self._get_hostname()
        
        # Create logger
        logger_name = f"MapReduceWorker_{hostname}_{worker_idx}"
        worker_logger = logging.getLogger(logger_name)
        worker_logger.setLevel(logging.DEBUG)
        
        # Clear any existing handlers
        worker_logger.handlers.clear()
        
        # Formatter with hostname and CLI index
        worker_str = f"{hostname}:W{worker_idx}(CLI)"
        defined_length = len(hostname) + 10
        worker_str_fixed = f"{worker_str:<{defined_length}}"   # left-aligned
        formatter = logging.Formatter(
            f'%(asctime)s | {worker_str_fixed} | %(levelname)-8s | %(funcName)-25s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        
        # Create temporary log file for startup (before experiment handler is added)
        # This ensures we capture startup logs even before MAP command arrives
        temp_log_dir = log_dir if log_dir is not None else os.path.join(DEFAULT_LOG_DIR, "worker_logs")
        os.makedirs(temp_log_dir, exist_ok=True)
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        log_file_name = f"worker_{hostname}_{worker_idx}_{timestamp}.log"
        log_file = os.path.join(temp_log_dir, log_file_name)
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(formatter)
        worker_logger.addHandler(file_handler)
        
        # Console handler for critical errors only
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.CRITICAL)
        console_handler.setFormatter(formatter)
        worker_logger.addHandler(console_handler)
        
        return worker_logger
    
    def _update_logger_format(self, actual_idx: int) -> None:
        """Update logger format with the actual worker index assigned by scheduler."""
        hostname = self._get_hostname()
        
        # Create new formatter with hostname and actual index
        worker_str = f"{hostname}:W{actual_idx}"
        defined_length = len(hostname) + 10
        worker_str_fixed = f"{worker_str:<{defined_length}}"   # left-aligned
        formatter = logging.Formatter(
            f'%(asctime)s | {worker_str_fixed} | %(levelname)-8s | %(funcName)-25s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        
        # Update all handlers with new formatter
        for handler in self.logger.handlers:
            handler.setFormatter(formatter)
        
        self.logger.info(f"Logger format updated with assigned worker index: {actual_idx}")
    
    def _add_experiment_log_handler(self, experiment_log_dir: str, worker_idx: int) -> None:
        """
        Add experiment-specific log file handler.
        
        Creates a new log file in the experiment directory for this worker.
        Keeps existing handlers so logs also go to original file.
        
        Args:
            experiment_log_dir: Experiment-specific worker log directory
            worker_idx: Worker index
        """
        hostname = self._get_hostname()
        
        # Create experiment log file
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        log_file_name = f"worker_{hostname}_{worker_idx}_{timestamp}.log"
        log_file = os.path.join(experiment_log_dir, log_file_name)
        
        # Create file handler
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(logging.DEBUG)
        
        # Use same formatter as other handlers
        worker_str = f"{hostname}:W{worker_idx}"
        defined_length = len(hostname) + 10
        worker_str_fixed = f"{worker_str:<{defined_length}}"
        formatter = logging.Formatter(
            f'%(asctime)s | {worker_str_fixed} | %(levelname)-8s | %(funcName)-25s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        file_handler.setFormatter(formatter)
        
        # Add handler to logger
        self.logger.addHandler(file_handler)
        self.logger.info(f"Added experiment log handler: {log_file}")
    
    def _signal_handler(self, sig, frame):
        """Handle shutdown signals gracefully."""
        self.logger.info(f"Received signal {sig}, stopping...")
        self.stop_event.set()
        
        # Clean up port registry immediately on signal
        self._cleanup_registry()
    
    def _cleanup_registry(self) -> None:
        """
        Clean up port registry entry on shutdown.
        
        Removes this worker from the registry to notify other workers and
        the scheduler that this worker is no longer available.
        """
        if self.worker_id:
            try:
                self.port_registry.unregister_worker(self.worker_id)
                self.logger.info(f"✓ Unregistered from port registry: {self.worker_id}")
                self.logger.info(f"   Other workers and schedulers now know port {self.port} is no longer listening")
            except Exception as e:
                self.logger.warning(f"Failed to unregister from port registry: {e}")
            self.worker_id = None  # Mark as cleaned up
    
    def _add_word(self, word: str) -> None:
        """Thread-safe addition of a word to the local store."""
        with self.words_lock:
            self.words_list.append(word)
    
    @staticmethod
    def _stable_hash(key: Any) -> int:
        """
        Generate stable hash for key distribution using MD5.
        
        Uses MD5 hash for better distribution compared to Python's hash().
        This provides more uniform key distribution across reducers,
        reducing data skew (similar to Hadoop's HashPartitioner).
        
        Args:
            key: Key to hash (any hashable type)
            
        Returns:
            Positive integer hash value
        """
        # Convert key to string and compute MD5 hash
        key_str = str(key)
        hash_bytes = hashlib.md5(key_str.encode('utf-8')).digest()
        # Convert first 8 bytes to integer for better distribution
        hash_int = int.from_bytes(hash_bytes[:8], byteorder='big', signed=False)
        return hash_int
    
    def _load_job_module(self, module_path: str, mapper_fn_name: str, 
                        reducer_fn_name: str, combiner_fn_name: Optional[str] = None) -> None:
        """
        Dynamically load user-defined MapReduce functions from module file.
        
        Implements Hadoop-style dynamic code loading for job flexibility.
        
        Args:
            module_path: Path to Python module file (absolute or relative)
            mapper_fn_name: Name of mapper function in module
            reducer_fn_name: Name of reducer function in module
            combiner_fn_name: Optional name of combiner function
            
        Raises:
            FileNotFoundError: If module file doesn't exist
            AttributeError: If function names not found in module
            Exception: If module loading fails
        """
        try:
            # Resolve absolute path
            if not os.path.isabs(module_path):
                # Relative to current working directory
                module_path = os.path.abspath(module_path)
            
            if not os.path.exists(module_path):
                raise FileNotFoundError(f"Job module not found: {module_path}")
            
            self.logger.info(f"Loading job module: {module_path}")
            
            # Load module dynamically using importlib
            module_name = f"user_job_{self.assigned_index}_{os.getpid()}"
            spec = importlib.util.spec_from_file_location(module_name, module_path)
            
            if spec is None or spec.loader is None:
                raise ImportError(f"Failed to load module spec from {module_path}")
            
            module = importlib.util.module_from_spec(spec)
            sys.modules[module_name] = module  # Register in sys.modules
            spec.loader.exec_module(module)
            
            self.job_module = module
            
            # Load mapper function
            if not hasattr(module, mapper_fn_name):
                raise AttributeError(f"Mapper function '{mapper_fn_name}' not found in {module_path}")
            self.mapper_fn = getattr(module, mapper_fn_name)
            self.logger.info(f"Loaded mapper function: {mapper_fn_name}")
            
            # Load reducer function
            if not hasattr(module, reducer_fn_name):
                raise AttributeError(f"Reducer function '{reducer_fn_name}' not found in {module_path}")
            self.reducer_fn = getattr(module, reducer_fn_name)
            self.logger.info(f"Loaded reducer function: {reducer_fn_name}")
            
            # Load optional combiner function
            if combiner_fn_name:
                if not hasattr(module, combiner_fn_name):
                    self.logger.warning(f"Combiner function '{combiner_fn_name}' not found, will skip combiner")
                    self.combiner_fn = None
                else:
                    self.combiner_fn = getattr(module, combiner_fn_name)
                    self.logger.info(f"Loaded combiner function: {combiner_fn_name}")
            else:
                self.combiner_fn = None
                self.logger.debug("No combiner function specified")
            
            # Load optional partitioner function (for custom load balancing)
            if hasattr(module, 'partitioner'):
                self.partitioner_fn = getattr(module, 'partitioner')
                self.logger.info("Loaded custom partitioner function")
            else:
                self.partitioner_fn = None
                self.logger.debug("No custom partitioner found, using default MD5 hash partitioning")
                
        except Exception as e:
            self.logger.error(f"Failed to load job module: {e}")
            raise

    @staticmethod
    def _cleanup(resources: List[Optional[socket.socket]]) -> None:
        """Cleanup resources like sockets.
        Each resource in the list is closed if it is not None.
        Each resource should be a socket or similar object with a close() method."""
        for res in resources:
            if res:
                try:
                    res.close()
                except Exception:
                    pass

    def _process_map_file(self, file_item: any, my_idx: int, nb_workers: int) -> Dict[int, Dict[Any, List[Any]]]:
        """
        Process a single input file or chunk using user-defined mapper function.
        
        Returns dict mapping target_idx -> dict of {key: [values]}.
        This is generic key-value processing, not word-specific.
        
        Args:
            file_item: Either string (whole file path) or dict ({"file", "start", "length"} chunk)
            my_idx: This worker's index
            nb_workers: Total number of worker servers
            
        Returns:
            Dictionary mapping target worker index to key-value dict
        """
        # Initialize per-target storage: target_idx -> {key: [values]}
        per_target: Dict[int, Dict[Any, List[Any]]] = {i: {} for i in range(nb_workers)}
        local_kvs: Dict[Any, List[Any]] = {}  # For keys that hash to this worker
        
        # Determine if whole file or chunk
        if isinstance(file_item, dict):
            # Chunk: {"file": path, "start": offset, "length": bytes}
            filename = file_item["file"]
            start_byte = file_item["start"]
            chunk_length = file_item["length"]
            is_chunk = True
            self.logger.debug(f"Processing chunk: {filename} [{start_byte}:{start_byte+chunk_length}]")
        else:
            # Whole file (backwards compatible)
            filename = file_item
            start_byte = 0
            chunk_length = None
            is_chunk = False
        
        try:
            with open(filename, "r", encoding="utf-8") as f:
                if is_chunk:
                    # === CHUNK MODE: Read specific byte range ===
                    # Seek to chunk start
                    if start_byte > 0:
                        f.seek(start_byte)
                        # Skip partial line at start (unless at file beginning)
                        # Previous chunk will read the complete line
                        f.readline()
                    
                    bytes_read = f.tell() - start_byte if start_byte > 0 else 0
                    
                    # Read lines until we exceed chunk boundary
                    while True:
                        line = f.readline()
                        if not line:
                            break  # EOF
                        line = line.strip()
                        if not line:
                            continue
                        
                        # Process the line
                        try:
                            for key, value in self.mapper_fn(filename, line):
                                if self.partitioner_fn is not None:
                                    tgt = self.partitioner_fn(key, nb_workers) % nb_workers
                                else:
                                    tgt = self._stable_hash(key) % nb_workers
                                
                                if tgt == my_idx:
                                    if key not in local_kvs:
                                        local_kvs[key] = []
                                    local_kvs[key].append(value)
                                else:
                                    if key not in per_target[tgt]:
                                        per_target[tgt][key] = []
                                    per_target[tgt][key].append(value)
                        except Exception as e:
                            self.logger.warning(f"Mapper exception on line from {filename}: {e}")
                        
                        # Check if we've read beyond chunk boundary
                        bytes_read = f.tell() - start_byte
                        if bytes_read >= chunk_length:
                            # Read one more complete line then stop
                            break
                else:
                    # === WHOLE FILE MODE: Read everything ===
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        
                        # Call user-defined mapper: mapper(key=filename, value=line)
                        try:
                            for key, value in self.mapper_fn(filename, line):
                                # Determine target reducer using partitioner
                                if self.partitioner_fn is not None:
                                    tgt = self.partitioner_fn(key, nb_workers) % nb_workers
                                else:
                                    tgt = self._stable_hash(key) % nb_workers
                                
                                if tgt == my_idx:
                                    if key not in local_kvs:
                                        local_kvs[key] = []
                                    local_kvs[key].append(value)
                                else:
                                    if key not in per_target[tgt]:
                                        per_target[tgt][key] = []
                                    per_target[tgt][key].append(value)
                        except Exception as e:
                            self.logger.warning(f"Mapper exception on line from {filename}: {e}")
                        
        except FileNotFoundError:
            self.logger.error(f"Input file not found: {filename}")
        except Exception as e:
            self.logger.error(f"Error processing {filename}: {e}")
        
        # Apply combiner if available (map-side aggregation)
        if self.combiner_fn is not None:
            self.logger.info(f"Applying combiner to {len(per_target)} remote partitions and local data")
            
            # Combine remote partitions
            for tgt_idx, kv_dict in per_target.items():
                combined = {}
                for key, values in kv_dict.items():
                    try:
                        # Combiner reduces values for this key
                        for out_key, out_value in self.combiner_fn(key, values):
                            if out_key not in combined:
                                combined[out_key] = []
                            combined[out_key].append(out_value)
                    except Exception as e:
                        self.logger.warning(f"Combiner exception for key {key}: {e}")
                        # On combiner failure, keep original values
                        combined[key] = values
                per_target[tgt_idx] = combined
            
            # Combine local partition
            combined_local = {}
            for key, values in local_kvs.items():
                try:
                    for out_key, out_value in self.combiner_fn(key, values):
                        if out_key not in combined_local:
                            combined_local[out_key] = []
                        combined_local[out_key].append(out_value)
                except Exception as e:
                    self.logger.warning(f"Combiner exception for local key {key}: {e}")
                    combined_local[key] = values
            local_kvs = combined_local
        
        # Store local partition in instance variable (thread-safe since called in single thread per file)
        with self.lock:
            for key, values in local_kvs.items():
                if key not in self.local_partition:
                    self.local_partition[key] = []
                self.local_partition[key].extend(values)
        
        return per_target

    def _write_partitions_to_disk(self, merged_buffers: Dict[int, Dict[Any, List[Any]]], nb_workers: int) -> None:
        """
        Write partitioned intermediate data to disk for pull-based shuffle.
        
        Creates one JSON file per partition (target reducer) in intermediate directory.
        This implements Hadoop-style disk-based shuffle.
        
        Args:
            merged_buffers: Dictionary mapping target reducer index to key-value dict
            nb_workers: Total number of workers (reducers)
        """
        # Create intermediate directory
        self.intermediate_dir = f"/tmp/mapreduce_worker_{self.assigned_index}"
        try:
            os.makedirs(self.intermediate_dir, exist_ok=True)
            self.logger.info(f"Created intermediate storage: {self.intermediate_dir}")
        except Exception as e:
            self.logger.error(f"Failed to create intermediate directory: {e}")
            raise
        
        # Write one file per partition
        for partition_idx in range(nb_workers):
            kv_dict = merged_buffers.get(partition_idx, {})
            partition_file = os.path.join(self.intermediate_dir, f"partition_{partition_idx}.json")
            
            try:
                # Convert keys to strings for JSON serialization
                json_safe_dict = {str(k): v for k, v in kv_dict.items()}
                
                with open(partition_file, "w", encoding="utf-8") as f:
                    json.dump(json_safe_dict, f)
                self.logger.debug(f"Wrote partition {partition_idx}: {len(kv_dict)} unique keys to {partition_file}")
            except Exception as e:
                self.logger.error(f"Failed to write partition {partition_idx}: {e}")
                raise
        
        self.logger.info(f"Completed writing {nb_workers} partitions to disk")

    def _handle_map_command(self, message: dict, writer, conn) -> None:
        """
        Process map command from scheduler.
        
        Extracts parameters, loads job module, processes files in parallel, and shuffles results.
        
        Args:
            message: Parsed JSON message with map command
            writer: Socket writer for sending response
            conn: Socket connection
        """
        # Start heartbeat thread to prevent idle timeout
        heartbeat_stop = threading.Event()
        
        def send_heartbeat():
            """Send periodic heartbeats to scheduler to prevent timeout"""
            while not heartbeat_stop.is_set():
                try:
                    heartbeat_msg = {"status": "heartbeat", "phase": "map"}
                    json.dump(heartbeat_msg, writer)
                    writer.write("\n")
                    writer.flush()
                    self.logger.debug("Sent heartbeat to scheduler")
                except Exception as e:
                    self.logger.warning(f"Failed to send heartbeat: {e}")
                    break
                # Wait 30 seconds or until stop event
                heartbeat_stop.wait(30)
        
        heartbeat_thread = threading.Thread(target=send_heartbeat, daemon=True)
        heartbeat_thread.start()
        
        try:
            # Log job separator
            self.logger.info("=" * 80)
            self.logger.info("NEW JOB STARTED - MAP PHASE")
            self.logger.info("=" * 80)
            
            # Extract parameters from JSON
            my_idx = message.get("my_idx")
            if my_idx is None:
                self.logger.error("control_map: missing my_idx in message")
                return
            
            # Store assigned index and update logger format
            self.assigned_index = my_idx
            self._update_logger_format(my_idx)
            
            # Add experiment-specific log handler if provided
            experiment_log_dir = message.get("experiment_log_dir")
            if experiment_log_dir and os.path.isdir(experiment_log_dir):
                experiment_log_dir = os.path.join(self.log_dir, experiment_log_dir)
                self._add_experiment_log_handler(experiment_log_dir, my_idx)
                self.logger.info(f"Added experiment log handler: {experiment_log_dir}")
            
            # Load job module and functions
            job_module = message.get("job_module")
            mapper_fn = message.get("mapper_function", "mapper")
            reducer_fn = message.get("reducer_function", "reducer")
            combiner_fn = message.get("combiner_function")
            
            if not job_module:
                self.logger.error("Missing job_module in MAP command")
                raise ValueError("job_module is required")
            
            # Dynamically load user job
            self._load_job_module(job_module, mapper_fn, reducer_fn, combiner_fn)
            
            workers_data = message.get("workers", [])
            workers = [(s["host"], s["port"], s["idx"]) for s in workers_data]
            nb_workers = len(workers)
            
            num_threads = max(1, message.get("num_threads", 1))
            files = message.get("files", [])

            # Clean up any old intermediate directory from previous runs
            old_intermediate_dir = f"/tmp/mapreduce_worker_{self.assigned_index}"
            if os.path.exists(old_intermediate_dir):
                shutil.rmtree(old_intermediate_dir, ignore_errors=True)
                self.logger.debug(f"Cleaned up old intermediate directory: {old_intermediate_dir}")

            # Process files in parallel using ThreadPoolExecutor
            self.logger.info(f"Starting map on {len(files)} files with {num_threads} threads")
            merged_buffers: Dict[int, Dict[Any, List[Any]]] = {i: {} for i in range(nb_workers)}
            
            if files:
                with ThreadPoolExecutor(max_workers=num_threads) as ex:
                    futures = {ex.submit(self._process_map_file, f, my_idx, nb_workers): f for f in files}
                    # Merge results as they complete
                    for fut in as_completed(futures):
                        per_target = fut.result()
                        for target_idx, kv_dict in per_target.items():
                            # Merge key-value pairs
                            for key, values in kv_dict.items():
                                if key not in merged_buffers[target_idx]:
                                    merged_buffers[target_idx][key] = []
                                merged_buffers[target_idx][key].extend(values)

            # Write partitioned data to disk (pull-based shuffle)
            self._write_partitions_to_disk(merged_buffers, nb_workers)

            # Stop heartbeat thread
            heartbeat_stop.set()
            heartbeat_thread.join(timeout=1)
            
            # Notify scheduler map done
            response = {"status": "map_done"}
            json.dump(response, writer)
            writer.write("\n")
            writer.flush()
            self.logger.info("Map phase completed, sent map_done")
            
        except Exception as e:
            self.logger.error(f"handle_control_map exception: {e}")
            # Send error response to scheduler
            try:
                error_response = {"status": "error", "message": str(e)}
                json.dump(error_response, writer)
                writer.write("\n")
                writer.flush()
            except Exception:
                pass
        finally:
            # Stop heartbeat thread
            heartbeat_stop.set()
            try:
                heartbeat_thread.join(timeout=1)
            except Exception:
                pass
            self._cleanup([conn, writer])

    def _fetch_partition_from_mapper(self, mapper_host: str, mapper_port: int, 
                                     my_partition: int, max_retries: int = 3) -> Dict[Any, List[Any]]:
        """
        Fetch partition data from a mapper (pull-based shuffle).
        
        Implements retry logic with exponential backoff for robustness.
        
        Args:
            mapper_host: Mapper hostname
            mapper_port: Mapper port
            my_partition: Partition index to fetch
            max_retries: Maximum number of retry attempts
            
        Returns:
            Dictionary mapping keys to list of values
            
        Raises:
            Exception: If all retry attempts fail
        """
        for attempt in range(max_retries):
            try:
                sock = socket.create_connection((mapper_host, mapper_port), timeout=10)
                reader = sock.makefile("r", encoding="utf-8")
                writer = sock.makefile("w", encoding="utf-8")
                
                # Send fetch request
                fetch_message = {"command": "fetch", "partition": my_partition}
                json.dump(fetch_message, writer)
                writer.write("\n")
                writer.flush()
                
                # Read response
                response_line = reader.readline()
                if not response_line:
                    raise Exception("Connection closed by mapper")
                
                response = json.loads(response_line)
                status = response.get("status")
                
                if status == "ok":
                    kv_dict = response.get("data", {})
                    num_keys = len(kv_dict)
                    total_values = sum(len(v) for v in kv_dict.values())
                    self.logger.debug(f"Fetched {num_keys} keys ({total_values} values) from "
                                    f"{mapper_host}:{mapper_port} partition {my_partition}")
                    
                    # Cleanup
                    try:
                        reader.close()
                        writer.close()
                        sock.close()
                    except Exception:
                        pass
                    
                    return kv_dict
                    
                elif status == "error":
                    error_msg = response.get("message", "unknown error")
                    raise Exception(f"Mapper returned error: {error_msg}")
                else:
                    raise Exception(f"Unexpected status: {status}")
                    
            except Exception as e:
                self.logger.warning(f"Fetch attempt {attempt + 1}/{max_retries} failed from {mapper_host}:{mapper_port}: {e}")
                
                # Cleanup on error
                try:
                    reader.close()
                except Exception:
                    pass
                try:
                    writer.close()
                except Exception:
                    pass
                try:
                    sock.close()
                except Exception:
                    pass
                
                if attempt < max_retries - 1:
                    # Exponential backoff: 1s, 2s, 4s
                    backoff = 2 ** attempt
                    self.logger.info(f"Retrying in {backoff}s...")
                    time.sleep(backoff)
                else:
                    # All retries exhausted
                    self.logger.error(f"Failed to fetch partition {my_partition} from {mapper_host}:{mapper_port} after {max_retries} attempts")
                    raise

    def _handle_reduce_command(self, message: dict, writer, conn) -> None:
        """
        Process reduce command from scheduler.
        
        Fetches partition data from all mappers (pull-based shuffle),
        applies user-defined reducer function, and writes output file.
        
        Args:
            message: Parsed JSON message with reduce command
            writer: Socket writer for sending response
            conn: Socket connection
        """
        # Start heartbeat thread to prevent idle timeout
        heartbeat_stop = threading.Event()
        
        def send_heartbeat():
            """Send periodic heartbeats to scheduler to prevent timeout"""
            while not heartbeat_stop.is_set():
                try:
                    heartbeat_msg = {"status": "heartbeat", "phase": "reduce"}
                    json.dump(heartbeat_msg, writer)
                    writer.write("\n")
                    writer.flush()
                    self.logger.debug("Sent heartbeat to scheduler")
                except Exception as e:
                    self.logger.warning(f"Failed to send heartbeat: {e}")
                    break
                # Wait 30 seconds or until stop event
                heartbeat_stop.wait(30)
        
        heartbeat_thread = threading.Thread(target=send_heartbeat, daemon=True)
        heartbeat_thread.start()
        
        try:
            output_dir = message.get("output_dir")
            if not output_dir:
                self.logger.error("control_reduce: missing output_dir in message")
                return
            
            # Load job module if not already loaded (should be from MAP command)
            job_module = message.get("job_module")
            mapper_fn = message.get("mapper_function", "mapper")
            reducer_fn = message.get("reducer_function", "reducer")
            combiner_fn = message.get("combiner_function")
            
            if not self.reducer_fn and job_module:
                self._load_job_module(job_module, mapper_fn, reducer_fn, combiner_fn)
            
            if not self.reducer_fn:
                raise ValueError("No reducer function loaded")
            
            mappers_info = message.get("mappers", [])
            if not mappers_info:
                self.logger.error("control_reduce: missing mappers info in message")
                return
            
            my_partition = self.assigned_index
            self.logger.info(f"Starting reduce for partition {my_partition}, fetching from {len(mappers_info)} mappers")
            
            # Fetch data from all mappers in parallel
            all_kv_dicts = []
            completed_fetches = 0
            with ThreadPoolExecutor(max_workers=len(mappers_info)) as ex:
                futures = {
                    ex.submit(self._fetch_partition_from_mapper, m["host"], m["port"], my_partition): m
                    for m in mappers_info
                }
                
                for future in as_completed(futures):
                    mapper = futures[future]
                    try:
                        kv_dict = future.result()
                        all_kv_dicts.append(kv_dict)
                        completed_fetches += 1
                        num_keys = len(kv_dict)
                        total_values = sum(len(v) for v in kv_dict.values())
                        self.logger.debug(f"Fetched {num_keys} keys ({total_values} values) from "
                                        f"mapper at {mapper['host']}:{mapper['port']}")
                        
                        # Send progress update to scheduler
                        try:
                            progress_msg = {
                                "status": "progress",
                                "info": f"Fetched {completed_fetches}/{len(mappers_info)} mapper partitions"
                            }
                            json.dump(progress_msg, writer)
                            writer.write("\n")
                            writer.flush()
                        except Exception:
                            pass  # Don't fail if progress update fails
                        
                    except Exception as e:
                        self.logger.error(f"Failed to fetch from mapper {mapper['host']}:{mapper['port']}: {e}")
                        raise  # Fail reduce if any mapper fetch fails
            
            # Merge all key-value dicts from different mappers
            merged: Dict[Any, List[Any]] = {}
            for kv_dict in all_kv_dicts:
                for key, values in kv_dict.items():
                    if key not in merged:
                        merged[key] = []
                    merged[key].extend(values)
            
            # Add local partition (keys that hashed to this worker during map phase)
            with self.lock:
                for key, values in self.local_partition.items():
                    if key not in merged:
                        merged[key] = []
                    merged[key].extend(values)
            
            self.logger.info(f"Merged data: {len(merged)} unique keys, "
                           f"{sum(len(v) for v in merged.values())} total values")
            
            # Send progress update
            try:
                progress_msg = {"status": "progress", "info": f"Starting reduce on {len(merged)} keys"}
                json.dump(progress_msg, writer)
                writer.write("\n")
                writer.flush()
            except Exception:
                pass
            
            # Apply reducer function to each key
            # Ensure output directory exists
            os.makedirs(output_dir, exist_ok=True)
            out_path = os.path.join(output_dir, f"mapreduce_output_{self.assigned_index}.txt")
            
            keys_processed = 0
            total_keys = len(merged)
            last_progress_report = 0
            
            with open(out_path, "w", encoding="utf-8") as out:
                for key, values in merged.items():
                    try:
                        # Call user-defined reducer: reducer(key, values) yields (out_key, out_value)
                        for out_key, out_value in self.reducer_fn(key, values):
                            # Write tab-separated output (Hadoop-style)
                            out.write(f"{out_key}\t{out_value}\n")
                    except Exception as e:
                        self.logger.error(f"Reducer exception for key {key}: {e}")
                        # Continue processing other keys
                    
                    keys_processed += 1
                    # Report progress every 10% or every 1000 keys
                    if keys_processed - last_progress_report >= max(1000, total_keys // 10):
                        try:
                            progress_pct = (keys_processed / total_keys) * 100
                            progress_msg = {
                                "status": "progress",
                                "info": f"Reducing: {keys_processed}/{total_keys} keys ({progress_pct:.1f}%)"
                            }
                            json.dump(progress_msg, writer)
                            writer.write("\n")
                            writer.flush()
                            last_progress_report = keys_processed
                        except Exception:
                            pass  # Don't fail if progress update fails

            # Stop heartbeat thread
            heartbeat_stop.set()
            heartbeat_thread.join(timeout=1)
            
            # Send success response
            response = {"status": "reduce_done"}
            json.dump(response, writer)
            writer.write("\n")
            writer.flush()
            self.logger.info(f"Reduce completed, wrote output to {out_path}")
            
        except Exception as e:
            self.logger.error(f"handle_control_reduce exception: {e}")
            # Send error response to scheduler
            try:
                error_response = {"status": "error", "message": str(e)}
                json.dump(error_response, writer)
                writer.write("\n")
                writer.flush()
            except Exception:
                pass
        finally:
            # Stop heartbeat thread
            heartbeat_stop.set()
            try:
                heartbeat_thread.join(timeout=1)
            except Exception:
                pass
            self._cleanup([conn, writer])

    def _handle_fetch_command(self, message: dict, writer, conn) -> None:
        """
        Process fetch command from reducer (pull-based shuffle).
        
        Reducer requests intermediate data for a specific partition.
        Reads from disk and sends data back.
        
        Args:
            message: Parsed JSON message with fetch command
            writer: Socket writer for sending partition data
            conn: Socket connection
        """
        try:
            partition = message.get("partition")
            if partition is None:
                self.logger.error("fetch: missing partition in message")
                error_response = {"status": "error", "message": "missing partition"}
                json.dump(error_response, writer)
                writer.write("\n")
                writer.flush()
                return
            
            # Read partition file from disk
            if self.intermediate_dir is None:
                self.logger.error(f"fetch: intermediate_dir not set (map phase not completed?)")
                error_response = {"status": "error", "message": "intermediate data not available"}
                json.dump(error_response, writer)
                writer.write("\n")
                writer.flush()
                return
            
            partition_file = os.path.join(self.intermediate_dir, f"partition_{partition}.json")
            
            if not os.path.exists(partition_file):
                self.logger.error(f"fetch: partition file not found: {partition_file}")
                error_response = {"status": "error", "message": f"partition {partition} not found"}
                json.dump(error_response, writer)
                writer.write("\n")
                writer.flush()
                return
            
            # Read and send partition data (key-value dict)
            with open(partition_file, "r", encoding="utf-8") as f:
                kv_dict = json.load(f)
            
            response = {"status": "ok", "data": kv_dict}
            json.dump(response, writer)
            writer.write("\n")
            writer.flush()
            
            num_keys = len(kv_dict)
            total_values = sum(len(v) for v in kv_dict.values())
            self.logger.debug(f"Served partition {partition}: {num_keys} keys ({total_values} values)")
            
        except Exception as e:
            self.logger.error(f"Fetch handler error: {e}")
            try:
                error_response = {"status": "error", "message": str(e)}
                json.dump(error_response, writer)
                writer.write("\n")
                writer.flush()
            except Exception:
                pass
        # Note: Connection cleanup is handled by _handle_client_connection

    def _handle_cleanup_command(self, message: dict, writer, conn) -> None:
        """
        Process cleanup command from scheduler.
        
        Deletes intermediate files from disk after reduce phase completes.
        
        Args:
            message: Parsed JSON message with cleanup command
            writer: Socket writer for sending response
            conn: Socket connection
        """
        try:
            if self.intermediate_dir and os.path.exists(self.intermediate_dir):
                # Delete all partition files (use ignore_errors to handle race conditions
                # when multiple cleanup commands arrive simultaneously)
                shutil.rmtree(self.intermediate_dir, ignore_errors=True)
                self.logger.info(f"Cleaned up intermediate directory: {self.intermediate_dir}")
                self.intermediate_dir = None
            
            # Send success response
            response = {"status": "cleanup_done"}
            json.dump(response, writer)
            writer.write("\n")
            writer.flush()
            
        except Exception as e:
            self.logger.error(f"Cleanup handler error: {e}")
            try:
                error_response = {"status": "error", "message": str(e)}
                json.dump(error_response, writer)
                writer.write("\n")
                writer.flush()
            except Exception:
                pass
        finally:
            self._cleanup([conn, writer])

    def _handle_get_registry_command(self, message: dict, writer, conn) -> None:
        """
        Process get_registry command from scheduler.
        
        Reads the local port registry file and returns its contents.
        This allows remote schedulers to discover workers without direct NFS access.
        
        Args:
            message: Parsed JSON message with get_registry command
            writer: Socket writer for sending response
            conn: Socket connection
        """
        try:
            # Read local registry file
            registry_data = self.port_registry._read_registry()
            
            # Send registry data back
            response = {
                "status": "registry_data",
                "data": registry_data
            }
            json.dump(response, writer)
            writer.write("\n")
            writer.flush()
            
            self.logger.debug(f"Sent registry data ({len(registry_data)} workers) to scheduler")
            
        except Exception as e:
            self.logger.error(f"Get registry handler error: {e}")
            try:
                error_response = {"status": "error", "message": str(e)}
                json.dump(error_response, writer)
                writer.write("\n")
                writer.flush()
            except Exception:
                pass
        finally:
            self._cleanup([conn, writer])

    def _handle_client_connection(self, conn, addr) -> None:
        """
        Handle incoming connection from scheduler or another worker.
        
        Parses JSON command and routes to appropriate handler.
        
        Args:
            conn: Socket connection
            addr: Client address tuple (host, port)
        """
        try:
            reader = conn.makefile("r", encoding="utf-8")
            writer = conn.makefile("w", encoding="utf-8")
            
            # Read and parse JSON command
            first_line = reader.readline()
            if not first_line:
                conn.close()
                return
            
            try:
                message = json.loads(first_line)
                command = message.get("command")
                
                # Route to appropriate handler based on command
                if command == "map":
                    self.logger.info(f"Received MAP command from {addr}")
                    self._handle_map_command(message, writer, conn)
                elif command == "reduce":
                    self.logger.info(f"Received REDUCE command from {addr}")
                    self._handle_reduce_command(message, writer, conn)
                elif command == "fetch":
                    self.logger.debug(f"Received FETCH command from {addr} for partition {message.get('partition')}")
                    self._handle_fetch_command(message, writer, conn)
                elif command == "cleanup":
                    self.logger.info(f"Received CLEANUP command from {addr}")
                    self._handle_cleanup_command(message, writer, conn)
                elif command == "get_registry":
                    self.logger.debug(f"Received GET_REGISTRY command from {addr}")
                    self._handle_get_registry_command(message, writer, conn)
                else:
                    self.logger.warning(f"Unknown command '{command}' from {addr}")
                    self._cleanup([conn, writer, reader])
                    
            except json.JSONDecodeError as e:
                self.logger.error(f"Invalid JSON from {addr}: {e}")
                self._cleanup([conn, writer, reader])
                
        except Exception as e:
            self.logger.error(f"Client thread exception: {e}")
        finally:
            self._cleanup([conn, writer, reader])

    def run(self) -> None:
        """
        Main server loop that accepts connections and spawns handler threads.
        
        Listens on configured port and handles map, reduce, and shuffle commands.
        Runs until shutdown signal is received.
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("0.0.0.0", self.port))
        sock.listen(100)
        sock.settimeout(1.0)  # Allows periodic check for stop_event
        
        # Register port in registry for scheduler discovery
        try:
            self.worker_id = self.port_registry.register_worker(self.port)
            self.logger.info(f"Registered in port registry as: {self.worker_id}")
            
            # Verify registration succeeded by reading back (with retries for NFS sync)
            verified = False
            last_check_workers = {}
            for retry in range(3):
                time.sleep(0.3)  # Allow NFS cache to sync across hosts
                all_workers = self.port_registry.get_all_workers()
                last_check_workers = all_workers
                if self.worker_id in all_workers:
                    registered_port = all_workers[self.worker_id].get('port')
                    if registered_port == self.port:
                        self.logger.info(f"✓ Registration verified: {self.worker_id}")
                        verified = True
                        break
                    else:
                        self.logger.warning(f"⚠ Registry shows different port: expected {self.port}, got {registered_port}")
                        break
            
            if not verified:
                if self.worker_id not in last_check_workers:
                    # Registration not visible yet due to NFS cache, but likely succeeded
                    # Don't treat as error - scheduler will see it when NFS syncs
                    self.logger.info(f"ℹ️  Local verification delayed by NFS cache (registration likely succeeded)")
                    self.logger.info(f"   Scheduler on other hosts will discover this worker from registry")
        except Exception as e:
            self.logger.warning(f"Failed to register port in registry: {e}")
        
        self.logger.info(f"Listening on port {self.port}")
        self.logger.info("="*60)

        try:
            # --- Main accept loop ---
            # Loop until stop_event is set
            while not self.stop_event.is_set():
                try:
                    conn, addr = sock.accept()
                    self.logger.info("─" * 80)
                    self.logger.info(f"🔌 NEW CONNECTION ESTABLISHED from {addr[0]}:{addr[1]}")
                    self.logger.info("─" * 80)
                except socket.timeout:
                    continue
                    
                # Spawn thread to handle connection
                t = threading.Thread(
                    target=self._handle_client_connection,
                    args=(conn, addr),
                    daemon=True,
                )
                t.start()
                
        except KeyboardInterrupt:
            self.logger.info("Shutdown requested (Ctrl+C)")
        finally:
            self.logger.info("Closing socket and stopping worker")
            
            # Clean up port registry (let others know we're shutting down)
            self._cleanup_registry()
            
            try:
                sock.close()
            except Exception:
                pass


def main():
    """Entry point for the MapReduce worker."""
    parser = argparse.ArgumentParser(description="MapReduce Worker Node")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("-p", "--port", type=int, default=None, 
                       help="Port number to listen on (default: auto-select starting from 5050)")
    group.add_argument("--auto-port", action="store_true",
                       help="Automatically find an available port")
    parser.add_argument("-i", "--index", type=int, default=None, 
                       help="Worker index for logging (optional: auto-assigns next available index if omitted)")
    parser.add_argument("--log-dir", type=str, default=None,
                       help="Directory for persistent log files (optional: omit to only use experiment-specific logs)")
    args = parser.parse_args()

    # Determine port registry directory (needed for both port selection and index assignment)
    log_dir = args.log_dir
    if log_dir is None:
        # No log dir specified - use default worker_logs in project root
        log_dir = os.path.join(DEFAULT_LOG_DIR, "worker_logs")
    if not os.path.isabs(log_dir):
        # Relative path - make absolute based on current working directory
        log_dir = os.path.abspath(log_dir)
    
    # Remote/absolute path - use parent logs directory
    logs_parent = os.path.dirname(log_dir) if log_dir.endswith("worker_logs") else log_dir
    port_registry_dir = os.path.join(logs_parent, "port_registry")
    
    # Create temporary registry to check existing workers and ports
    temp_registry = PortRegistry(registry_dir=port_registry_dir)
    
    # Determine hostname: localhost for local, actual hostname for remote
    raw_hostname = socket.gethostname()
    try:
        ip = socket.gethostbyname(raw_hostname)
        hostname = "localhost" if ip.startswith('127.') or ip == '::1' else raw_hostname.split('.')[0]
    except:
        hostname = raw_hostname.split('.')[0]
    
    existing_workers = temp_registry.get_workers_by_hostname(hostname)
    
    # Get all ports already in use (globally across all hosts)
    all_workers = temp_registry.get_all_workers()
    used_ports = {worker_info.get('port') for worker_info in all_workers.values() if worker_info.get('port')}
    
    # Determine port to use
    if args.port is None or args.auto_port:
        # Auto-select available port, avoiding already registered ports
        start_port = args.port if args.port is not None else 5050
        selected_port = None
        
        # Try to find a port that is both locally available AND not in registry
        for attempt in range(100):
            candidate_port = find_available_port(start_port=start_port + attempt)
            if candidate_port is None:
                continue
            
            # Check if this port is already registered (prevents race condition)
            if candidate_port not in used_ports:
                selected_port = candidate_port
                break
        
        if selected_port is None:
            print(f"ERROR: No available ports found starting from {start_port}")
            sys.exit(1)
        
        if len(used_ports) > 0:
            print(f"Auto-selected port {selected_port} (avoiding {len(used_ports)} registered port(s))")
        else:
            print(f"Auto-selected available port: {selected_port}")
    else:
        start_port = args.port

        # Try to find a port that is both locally available
        for attempt in range(100):
            candidate_port = find_available_port(start_port=start_port + attempt)
            if candidate_port is None:
                continue
            selected_port = candidate_port
            break

        if selected_port is None:
            print(f"ERROR: No available ports found starting from {start_port}")
            sys.exit(1)
        elif selected_port != args.port:
            print(f"WARNING: Specified port {args.port} is not available, using {selected_port} instead")
        
        # Warn if manually specified port is already registered
        if selected_port in used_ports:
            print(f"WARNING: Port {selected_port} is already registered in port registry!")

    # Auto-assign CLI index if not provided
    if args.index is None:
        # Assign next available index on this hostname
        cli_index = len(existing_workers)
        print(f"Auto-assigned CLI index: {cli_index} (found {len(existing_workers)} existing worker(s) on {hostname})")
    else:
        cli_index = args.index

    # Create and run worker
    worker = MapReduceWorker(port=selected_port, cli_index=cli_index, log_dir=log_dir)
    worker.logger.info("="*60)
    worker.logger.info(f"MapReduce Worker Starting (CLI index: {cli_index}, awaiting scheduler assignment)")
    worker.logger.info(f"Port: {selected_port}" + (" (auto-selected)" if args.auto_port or args.port is None else ""))
    worker.logger.info(f"Log directory: {log_dir}")
    worker.logger.info(f"Port registry: {worker.port_registry.registry_file}")
    worker.logger.info("="*60)
    print(f"Worker listening on port {selected_port}")
    print(f"Port registered in: {worker.port_registry.registry_file}")

    worker.run()
    
    worker.logger.info("Worker stopped")


if __name__ == "__main__":
    main()
