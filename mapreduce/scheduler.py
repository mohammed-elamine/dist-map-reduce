import os
import socket
import threading
from typing import List, Tuple, Dict, Optional
import glob
import sys
import json
import logging
import re
from datetime import datetime
import time

# Support both direct execution and module import
try:
    from .checkpoint import ExperimentCheckpoint, create_checkpoint_for_run
    from .utils import find_available_port
    from .port_registry import PortRegistry
    from .experiment_logger import ExperimentLogger
    from .monitoring_worker import MonitoringWorkerClient
    from .progress import MapReduceProgressTracker
except ImportError:
    # Add parent directory to path for direct execution
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from mapreduce.checkpoint import ExperimentCheckpoint, create_checkpoint_for_run
    from mapreduce.utils import find_available_port
    from mapreduce.port_registry import PortRegistry
    from mapreduce.experiment_logger import ExperimentLogger
    from mapreduce.monitoring_worker import MonitoringWorkerClient
    from mapreduce.progress import MapReduceProgressTracker

LOCAL_LOG_DIR = "logs"

class MapReduceScheduler:
    """
    MapReduce Scheduler that coordinates distributed word count operations.
    
    Responsibilities:
    - Load configuration and validate setup
    - Partition input files among workers
    - Orchestrate MAP phase across workers
    - Orchestrate REDUCE phase across workers
    - Track worker status and handle failures
    - Provide comprehensive logging
    """
    
    def __init__(self, config_file: str, scheduler_log_dir: Optional[str] = LOCAL_LOG_DIR, worker_log_dir: Optional[str] = None):
        """
        Initialize the MapReduce scheduler.
        
        Args:
            config_file: Path to JSON configuration file
            local_log_dir: Base directory for logs (default: "logs")
        """
        self.config_file = config_file
        
        # Load configuration first to get job name
        self.config = self._load_config(config_file)
        
        # Job module configuration (new for modular MapReduce)
        self.job_name = self.config.get("job_name", "unknown_job")
        self.job_module = self.config.get("job_module")

        self.scheduler_log_dir = scheduler_log_dir or LOCAL_LOG_DIR
        self.worker_log_dir = worker_log_dir or LOCAL_LOG_DIR
        
        # Initialize experiment logger (creates experiment-specific directory structure)
        self.exp_logger = ExperimentLogger(self.job_name, self.scheduler_log_dir)
        
        # Setup detailed scheduler logging
        self.logger = self._setup_logging(self.exp_logger.get_scheduler_log_path())
        
        # Get project root directory (parent of mapreduce package)
        package_dir = os.path.dirname(os.path.abspath(__file__))
        project_root = os.path.dirname(package_dir)
        
        # Support both input_dir (directory) and input_files (single files)
        self.input_dir = self.config.get("input_dir")
        self.input_files = self.config.get("input_files")
        
        if not self.input_dir and not self.input_files:
            self.logger.critical("Neither 'input_dir' nor 'input_files' specified in configuration")
            self.exp_logger.log_summary("SCHEDULER", "ERROR", "Neither 'input_dir' nor 'input_files' specified")
            print("ERROR: Must specify either 'input_dir' or 'input_files' in configuration")
            sys.exit(1)
        
        if self.input_dir and not isinstance(self.input_dir, list):
            self.input_dir = [self.input_dir]
        if self.input_files and not isinstance(self.input_files, list):
            self.input_files = [self.input_files]
        
        if self.input_dir and self.input_files:
            # Check if input_files are relative paths (inside input_dir) or absolute
            # If relative, concatenate with input_dir; otherwise use input_files as-is
            first_file = self.input_files[0]
            if not os.path.isabs(first_file):
                # Relative paths - concatenate with input_dir
                self.logger.info("Both 'input_dir' and 'input_files' specified - treating input_files as relative to input_dir")
                # Will be resolved in _validate_setup()
            else:
                # Absolute paths - ignore input_dir
                self.logger.warning("Both 'input_dir' and 'input_files' specified - using absolute 'input_files'")
                self.input_dir = None
        
        self.output_dir = self.config.get("output_dir")
        self.mapper_function = self.config.get("mapper_function", "mapper")
        self.reducer_function = self.config.get("reducer_function", "reducer")
        self.combiner_function = self.config.get("combiner_function")

        # Determine if running in remote deployment mode (default: True)
        self.is_remote = self.config.get("is_remote", True)

        # Resolve output directory (support templates)
        if self.output_dir is None:
            # Use default template if not specified
            default_template = "outputs/${job_name}/${timestamp}"
            try:
                self.output_dir = self._resolve_output_dir_template(default_template, project_root)
                self.logger.info(f"Using default output template: {default_template} -> {self.output_dir}")
            except Exception as e:
                self.logger.error(f"Failed to resolve default output template: {e}")
                raise
        elif isinstance(self.output_dir, str) and '${' in self.output_dir:
            # User provided a template
            template = self.output_dir
            try:
                self.output_dir = self._resolve_output_dir_template(template, project_root)
                self.logger.info(f"Resolved output template: {template} -> {self.output_dir}")
            except Exception as e:
                self.logger.error(f"Failed to resolve output directory template '{template}': {e}")
                raise ValueError(f"Invalid output_dir template: {e}")
        else:
            # User provided absolute/relative path without template
            if not os.path.isabs(self.output_dir) and not self.is_remote:
                self.output_dir = os.path.join(project_root, self.output_dir)
            self.logger.info(f"Using specified output directory: {self.output_dir}")
        
        # Number of threads for parallel processing
        self.num_threads = self.config.get("num_threads", os.cpu_count() or 1)
        
        # Validate job module path
        if not self.job_module:
            self.logger.error("Missing 'job_module' in config")
            raise ValueError("Configuration must specify 'job_module'")
        
        # Check if job module file exists
        if not os.path.isabs(self.job_module):
            # Try relative to project root directory
            self.job_module_path = os.path.join(project_root, self.job_module)
        else:
            self.job_module_path = self.job_module
        
        if not os.path.exists(self.job_module_path):
            self.logger.error(f"Job module not found: {self.job_module_path}")
            raise FileNotFoundError(f"Job module not found: {self.job_module_path}")
        
        self.logger.info(f"Job: {self.job_name}, Module: {self.job_module_path}")
        self.logger.info(f"Functions - Mapper: {self.mapper_function}, "
                        f"Reducer: {self.reducer_function}, "
                        f"Combiner: {self.combiner_function or 'None'}")
        
        # Extract workers configuration
        workers_config = self.config.get("workers", [])
        self.workers: List[Tuple[str, int]] = []
        self.workers_use_registry: List[bool] = []  # Track which workers need registry lookup
        
        # Auto-discovery mode: If workers field is empty/missing, discover from port registry
        # Works for both local (localhost workers with --auto-port) and remote deployments
        if not workers_config or len(workers_config) == 0:
            self.logger.info("="*60)
            self.logger.info("Workers field empty - discovering from port registry")
            self.logger.info("="*60)
            self.auto_discovery_mode = True
            # Workers will be discovered after port registry is initialized
            # This happens in _discover_all_workers() called from run()
        else:
            self.auto_discovery_mode = False
            
            for worker in workers_config:
                host = worker.get("host")
                port = worker.get("port", "auto")
                use_registry = False
                
                # Support auto-port selection
                if port == "auto" or port is None:
                    # For local workers, check if we should use port registry
                    if host in ["localhost", "127.0.0.1", "0.0.0.0"]:
                        # Mark for registry lookup (port will be discovered at runtime)
                        port = 0  # Placeholder - will be resolved from registry
                        use_registry = True
                        self.logger.info(f"Will discover port for worker on {host} from port registry")
                    else:
                        # For remote workers, use default port (remote will auto-select and register)
                        port = 0  # Placeholder - will be resolved from registry
                        use_registry = True
                        self.logger.info(f"Will discover port for remote worker on {host} from port registry")
                
                if host:
                    self.workers.append((host, port))
                    self.workers_use_registry.append(use_registry)
        
        self.n_workers = len(self.workers)
        
        # Track phase results
        self.map_results: Dict[int, bool] = {}
        self.reduce_results: Dict[int, bool] = {}
        self.cleanup_results: Dict[int, bool] = {}
        
        # Experiment checkpoint
        self.checkpoint_dir = os.path.join(project_root, "experiments")
        self.checkpoint_path: Optional[str] = None
        self.checkpoint_id: Optional[str] = None
        
        # Port registry for worker discovery
        # Must use same directory as workers for coordination
        ssh_config = {}
        if self.is_remote:
            # Remote: Use NFS shared logs directory
            try:
                deployment_config_path = os.path.join(project_root, "deployment_config.json")
                with open(deployment_config_path, 'r') as f:
                    deployment_config = json.load(f)
                nfs_logs_dir = deployment_config['paths']['logs_dir']
                port_registry_dir = os.path.join(nfs_logs_dir, "port_registry")
                
                # Extract SSH config for remote registry access
                ssh_config = {
                    'user': deployment_config.get('ssh', {}).get('user', 'melamine-25'),
                    'opts': deployment_config.get('ssh', {}).get('options', '-o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new')
                }
                
                self.logger.info(f"Using NFS port registry: {port_registry_dir}")
                self.logger.info(f"SSH config for remote access: {ssh_config['user']}@<worker>")
            except Exception as e:
                self.logger.error(f"Could not load NFS path from deployment_config.json: {e}")
                raise
                # self.logger.warning("Falling back to local logs/port_registry")
                # port_registry_dir = os.path.join(LOCAL_LOG_DIR, "port_registry")
        else:
            # Local: Use project root logs/port_registry (shared with workers)
            port_registry_dir = os.path.join(LOCAL_LOG_DIR, "port_registry")
        
        self.port_registry = PortRegistry(
            registry_dir=port_registry_dir, 
            is_remote=self.is_remote, 
            from_scheduler=True,
            ssh_config=ssh_config
            )
        self.logger.info(f"Port registry directory: {port_registry_dir}")
        
        # Initialize monitoring worker client (will be discovered at runtime)
        self.monitoring_worker = None
        
        # Progress tracker (initialized in run() with actual worker count)
        self.progress_tracker: Optional[MapReduceProgressTracker] = None
    
    def _setup_logging(self, log_file_path: str) -> logging.Logger:
        """
        Setup logging for scheduler with proper formatting.
        
        Args:
            log_file_path: Full path to log file (provided by ExperimentLogger)
        """
        os.makedirs(os.path.dirname(log_file_path), exist_ok=True)
        
        # Create logger
        logger = logging.getLogger(f"MapReduceScheduler_{self.exp_logger.experiment_id}")
        logger.setLevel(logging.DEBUG)
        
        # Clear any existing handlers
        logger.handlers.clear()
        
        # File handler
        file_handler = logging.FileHandler(log_file_path)
        file_handler.setLevel(logging.DEBUG)
        
        # Console handler (for critical errors only)
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.CRITICAL)
        
        # Formatter: timestamp | role | level | module | message
        formatter = logging.Formatter(
            '%(asctime)s | SCHEDULER | %(levelname)-8s | %(funcName)-20s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        
        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)
        
        logger.addHandler(file_handler)
        logger.addHandler(console_handler)
        
        return logger
    
    def _load_config(self, path: str) -> dict:
        """Load and return JSON configuration from file."""
        with open(path, 'r') as f:
            return json.load(f)
    
    def _resolve_output_dir_template(self, template: str, project_root: str) -> str:
        """
        Resolve output directory template with config variables and datetime.
        
        Supported template variables:
        - ${job_name}: Job name from config
        - ${config_file}: Config file name (without extension)
        - ${timestamp:format}: Current datetime with custom strftime format
        - ${timestamp}: Current datetime in default format (YYYYMMDD_HHMMSS)
        
        Examples:
        - "outputs/${job_name}/${timestamp}"
        - "results/${job_name}/${timestamp:%Y-%m-%d_%H%M%S}"
        - "/shared/mapreduce/${config_file}/${timestamp:%Y%m%d}"
        
        Args:
            template: Template string with variables
            project_root: Project root directory for relative paths
            
        Returns:
            Resolved absolute or relative path
            
        Raises:
            ValueError: If template contains invalid variables or format
        """
        result = template
        
        # Build context dictionary with available variables
        context = {
            'job_name': self.job_name,
            'config_file': os.path.splitext(os.path.basename(self.config_file))[0],
        }
        
        # Validate template - only allow ${...} syntax
        invalid_patterns = [r'\$\(', r'\$\{[^}]*\$', r'\beval\b', r'\bexec\b', r'__']
        for pattern in invalid_patterns:
            if re.search(pattern, template):
                raise ValueError(f"Invalid template syntax: template contains forbidden pattern '{pattern}'")
        
        # Replace timestamp variables with datetime formatting
        # Pattern: ${timestamp:format} or ${timestamp}
        def replace_timestamp(match):
            fmt = match.group(1)
            if fmt:
                # Custom format provided - validate it produces output
                try:
                    result_str = datetime.now().strftime(fmt)
                    # Validate that format actually produced something
                    if not result_str or result_str == fmt:
                        raise ValueError(f"Format string '{fmt}' did not produce valid output")
                    return result_str
                except Exception as e:
                    raise ValueError(f"Invalid datetime format '{fmt}': {e}")
            else:
                # Default format
                return datetime.now().strftime('%Y%m%d_%H%M%S')
        
        result = re.sub(r'\$\{timestamp(?::([^}]+))?\}', replace_timestamp, result)
        
        # Replace config variables
        for var_name, var_value in context.items():
            pattern = f'${{{var_name}}}'
            result = result.replace(pattern, str(var_value))
        
        # Check for unresolved variables
        unresolved = re.findall(r'\$\{([^}]+)\}', result)
        if unresolved:
            raise ValueError(f"Unresolved template variables: {', '.join(unresolved)}. "
                           f"Available: {', '.join(context.keys())}, timestamp[:format]")
        
        # Handle absolute vs relative paths
        if not os.path.isabs(result) and not self.is_remote:
            result = os.path.join(project_root, result)
        
        return result
    
    def _partition_files_among_workers(self, all_files: List[str]) -> List[List[any]]:
        """
        Partition files among workers using adaptive strategy.
        
        Strategy selection:
        - If files >= workers: Whole-file assignment (optimal for NFS, no contention)
        - If files < workers: Split large files into chunks (utilize all workers)
        
        The whole-file approach is preferred on NFS because:
        - Sequential I/O is much faster than random access
        - Each worker reads different files (no NFS lock contention)
        - Proper NFS client caching (one worker per file)
        
        File splitting is used when files < workers to avoid idle machines.
        Chunks use byte-range reads which are safe on NFS (different byte ranges = no contention).
        
        Args:
            all_files: List of all input file paths
            
        Returns:
            List of file assignments per worker:
            - Each item is either a string (whole file) or dict (chunk with file, start, length)
        """
        num_files = len(all_files)
        
        # Check if we need to split files to utilize all workers
        if num_files < self.n_workers:
            self.logger.warning(f"Only {num_files} file(s) for {self.n_workers} workers - some workers would be idle")
            self.logger.info("Enabling file splitting to utilize all workers")
            return self._partition_with_splitting(all_files)
        else:
            self.logger.info(f"Using whole-file assignment ({num_files} files >= {self.n_workers} workers)")
            return self._partition_whole_files(all_files)
    
    def _partition_whole_files(self, all_files: List[str]) -> List[List[str]]:
        """
        Assign whole files to workers using size-aware greedy algorithm.
        Optimal for NFS: no contention, sequential I/O, proper caching.
        """
        # Get file sizes
        file_sizes = []
        total_size = 0
        
        if self.is_remote and self.monitoring_worker:
            # Use monitoring worker to get remote file sizes
            self.logger.info("🔍 DEBUG: Getting file sizes from monitoring worker")
            size_map = self.monitoring_worker.get_file_sizes(all_files)
            if size_map:
                for fpath in all_files:
                    size = size_map.get(fpath, 0)
                    file_sizes.append((fpath, size))
                    total_size += size
            else:
                self.logger.warning("Failed to get file sizes from monitoring worker, assuming equal sizes")
                for fpath in all_files:
                    file_sizes.append((fpath, 0))
        else:
            # Local: use os.path.getsize
            for fpath in all_files:
                try:
                    size = os.path.getsize(fpath)
                    file_sizes.append((fpath, size))
                    total_size += size
                except OSError as e:
                    self.logger.warning(f"Cannot get size for {fpath}: {e}, assuming 0")
                    file_sizes.append((fpath, 0))
        
        # Sort by size (largest first) - greedy approach
        file_sizes.sort(key=lambda x: x[1], reverse=True)
        
        # Initialize worker assignments
        worker_assignments = [[] for _ in range(self.n_workers)]
        worker_loads = [0] * self.n_workers  # Track total bytes per worker
        
        # Assign each file to worker with smallest current load
        for fpath, size in file_sizes:
            # Find worker with minimum load
            min_load_idx = worker_loads.index(min(worker_loads))
            
            # Assign file to that worker
            worker_assignments[min_load_idx].append(fpath)
            worker_loads[min_load_idx] += size
        
        # Log distribution statistics
        avg_load = total_size / self.n_workers if self.n_workers > 0 else 0
        self.logger.info("Whole-file distribution by size:")
        for i in range(self.n_workers):
            num_files = len(worker_assignments[i])
            load_mb = worker_loads[i] / (1024 * 1024)
            deviation = ((worker_loads[i] - avg_load) / avg_load * 100) if avg_load > 0 else 0
            self.logger.info(f"  Worker {i}: {num_files} files, {load_mb:.2f} MB ({deviation:+.1f}% from avg)")
        
        return worker_assignments
    
    def _partition_with_splitting(self, all_files: List[str]) -> List[List[any]]:
        """
        Split large files into chunks to utilize all workers.
        Used when files < workers to avoid idle machines.
        
        Returns chunks as dicts: {"file": path, "start": byte_offset, "length": num_bytes}
        Workers will use seek() to read specific byte ranges.
        
        NFS Safety: Different byte ranges can be read concurrently without lock contention.
        Each worker seeks to its assigned byte offset and reads its chunk.
        """
        # Target: Create at least n_workers chunks
        # Strategy: Split files proportionally to their size
        
        # Get file sizes
        file_sizes = []
        total_size = 0
        
        # For remote deployments, delegate to monitoring worker
        if self.is_remote and self.monitoring_worker:
            self.logger.debug("🔍 DEBUG: Using monitoring worker to get file sizes for splitting")
            size_map = self.monitoring_worker.get_file_sizes(all_files)
            if size_map:
                for fpath in all_files:
                    size = size_map.get(fpath, 0)
                    if size > 0:
                        file_sizes.append((fpath, size))
                        total_size += size
                    else:
                        self.logger.warning(f"Skipping file with zero/unknown size: {fpath}")
            else:
                self.logger.warning("Monitoring worker failed to get file sizes, cannot split files")
                return []
        else:
            # Local deployment: use os.path.getsize directly
            for fpath in all_files:
                try:
                    size = os.path.getsize(fpath)
                    file_sizes.append((fpath, size))
                    total_size += size
                except OSError as e:
                    self.logger.warning(f"Cannot get size for {fpath}: {e}, assuming 0")
                    file_sizes.append((fpath, 0))
        
        if total_size == 0:
            self.logger.error("Total file size is 0, cannot partition")
            return [[] for _ in range(self.n_workers)]
        
        # Calculate target chunk size to create enough chunks for all workers
        # Aim for 2x workers to allow better load balancing
        target_chunks = self.n_workers * 2
        target_chunk_size = total_size // target_chunks
        min_chunk_size = 1024 * 1024  # 1 MB minimum
        chunk_size = max(target_chunk_size, min_chunk_size)
        
        self.logger.info(f"Splitting files into ~{chunk_size / (1024*1024):.1f} MB chunks")
        
        # Create chunk metadata: {"file": path, "start": offset, "length": bytes}
        chunks = []
        for fpath, size in file_sizes:
            if size == 0:
                continue  # Skip empty files
            
            if size <= chunk_size:
                # Small file, don't split - use whole file
                chunks.append({
                    "file": fpath,
                    "start": 0,
                    "length": size,
                    "_chunk_size": size  # For sorting
                })
            else:
                # Split large file into chunks
                num_chunks = (size + chunk_size - 1) // chunk_size
                actual_chunk_size = size // num_chunks  # Evenly divide
                
                for i in range(num_chunks):
                    start = i * actual_chunk_size
                    length = actual_chunk_size if i < num_chunks - 1 else size - start
                    chunks.append({
                        "file": fpath,
                        "start": start,
                        "length": length,
                        "_chunk_size": length  # For sorting
                    })
                
                self.logger.info(f"  Split {os.path.basename(fpath)} ({size/(1024*1024):.1f} MB) into {num_chunks} chunks")
        
        # Sort chunks by size (largest first)
        chunks.sort(key=lambda x: x["_chunk_size"], reverse=True)
        
        # Assign chunks to workers using greedy algorithm
        worker_assignments = [[] for _ in range(self.n_workers)]
        worker_loads = [0] * self.n_workers
        
        for chunk in chunks:
            # Find worker with minimum load
            min_load_idx = worker_loads.index(min(worker_loads))
            
            # Assign chunk to that worker (remove internal _chunk_size field)
            chunk_data = {"file": chunk["file"], "start": chunk["start"], "length": chunk["length"]}
            worker_assignments[min_load_idx].append(chunk_data)
            worker_loads[min_load_idx] += chunk["length"]
        
        # Log distribution statistics
        avg_load = total_size / self.n_workers if self.n_workers > 0 else 0
        self.logger.info("Split-file distribution by size:")
        active_workers = sum(1 for w in worker_assignments if w)
        self.logger.info(f"  Active workers: {active_workers}/{self.n_workers}")
        for i in range(self.n_workers):
            num_chunks = len(worker_assignments[i])
            load_mb = worker_loads[i] / (1024 * 1024)
            deviation = ((worker_loads[i] - avg_load) / avg_load * 100) if avg_load > 0 else 0
            if num_chunks > 0:
                self.logger.info(f"  Worker {i}: {num_chunks} chunk(s), {load_mb:.2f} MB ({deviation:+.1f}% from avg)")
        
        return worker_assignments
    
    def _discover_monitoring_worker(self) -> bool:
        """
        Discover and connect to monitoring worker from port registry.
        
        Monitoring worker provides centralized metadata services:
        - Path resolution (glob pattern expansion on NFS)
        - Worker registry access
        - File existence validation
        
        Returns:
            True if monitoring worker found and connected, False otherwise
        """
        try:
            # Force refresh to get latest registry
            all_registered = self.port_registry.get_all_workers(force_refresh=True)
            
            if not all_registered:
                self.logger.warning("Port registry is empty, cannot discover monitoring worker")
                return False
            
            # Find monitoring worker
            monitoring_worker_info = None
            for worker_id, info in all_registered.items():
                if info.get('worker_type') == 'monitoring':
                    monitoring_worker_info = info
                    self.logger.info(f"Found monitoring worker: {info['hostname']}:{info['port']}")
                    break
            
            if not monitoring_worker_info:
                self.logger.info("No monitoring worker found in registry (optional - will use fallback)")
                return False
            
            # Create client and test connection
            self.monitoring_worker = MonitoringWorkerClient(
                host=monitoring_worker_info['hostname'],
                port=monitoring_worker_info['port'],
                timeout=30
            )
            
            # Test connection
            if self.monitoring_worker.ping():
                self.logger.info("Successfully connected to monitoring worker")
                return True
            else:
                self.logger.warning("Monitoring worker not responding (will use fallback)")
                self.monitoring_worker = None
                return False
                
        except Exception as e:
            self.logger.warning(f"Could not connect to monitoring worker: {e} (will use fallback)")
            self.monitoring_worker = None
            return False
    
    def _discover_all_workers(self) -> bool:
        """
        Discover all available workers from port registry (auto-discovery mode).
        
        Used when workers field is empty/missing in remote deployments.
        Filters out monitoring worker (only includes job workers).
        
        Returns:
            True if workers discovered successfully, False otherwise
        """
        self.logger.info("="*60)
        self.logger.info("Auto-discovering workers from port registry")
        self.logger.info("="*60)
        
        # First, try to discover monitoring worker
        self._discover_monitoring_worker()
        
        # Get all registered workers (force refresh already done in _discover_monitoring_worker)
        all_registered = self.port_registry.get_all_workers(force_refresh=False)
        
        if not all_registered:
            self.logger.error("No workers found in port registry")
            print(f"ERROR: Port registry is empty at {self.port_registry.registry_file}")
            print("Make sure workers are launched before running the scheduler")
            return False
        
        # Build worker list from registry (exclude monitoring workers)
        discovered_workers = []
        for worker_id, info in all_registered.items():
            worker_type = info.get('worker_type', 'job')
            if worker_type == 'monitoring':
                # Skip monitoring worker (already discovered separately)
                continue
            
            hostname = info['hostname']
            port = info['port']
            discovered_workers.append((hostname, port))
            self.logger.info(f"Discovered job worker: {hostname}:{port} (PID: {info.get('pid', 'unknown')})")
        
        # Update workers list
        self.workers = discovered_workers
        self.n_workers = len(self.workers)
        self.workers_use_registry = [False] * self.n_workers  # Ports already resolved
        
        # Register workers in experiment logger
        for idx, (host, port) in enumerate(self.workers):
            self.exp_logger.add_worker(host, port, idx)
        
        self.logger.info(f"Total workers discovered: {self.n_workers}")
        self.logger.info("="*60)
        self.exp_logger.log_summary("SCHEDULER", "INFO", f"Discovered {self.n_workers} worker(s)")
        
        return True
    
    def _resolve_worker_ports(self) -> bool:
        """
        Resolve worker ports from port registry for workers using auto-port.
        
        Handles multiple workers on the same hostname (local experiments).
        
        Returns:
            True if all ports resolved successfully, False otherwise
        """
        self.logger.info("="*60)
        self.logger.info("Resolving worker ports from registry")
        self.logger.info("="*60)
        
        resolved_workers = []
        used_ports = set()  # Track ports already assigned to avoid duplicates
        
        for idx, ((host, port), use_registry) in enumerate(zip(self.workers, self.workers_use_registry)):
            if use_registry:
                self.logger.info(f"Looking up port for worker {idx} on {host}...")
                
                # Get all workers on this hostname (use cache during port resolution)
                workers_on_host = self.port_registry.get_workers_by_hostname(host, force_refresh=False)
                
                if not workers_on_host:
                    self.logger.error(f"Failed to discover any workers on {host}")
                    self.logger.error(f"Make sure worker is running on {host} with --auto-port")
                    print(f"ERROR: Could not find any workers on {host} in port registry")
                    print(f"Registry file: {self.port_registry.registry_file}")
                    print(f"Tip: Start worker with: python -m mapreduce.worker --auto-port")
                    return False
                
                # Find first unused port on this host
                actual_port = None
                for worker_info in workers_on_host:
                    candidate_port = worker_info['port']
                    if candidate_port not in used_ports:
                        actual_port = candidate_port
                        used_ports.add(actual_port)
                        break
                
                if actual_port is None:
                    self.logger.error(f"No unused ports found for worker {idx} on {host}")
                    self.logger.error(f"Found {len(workers_on_host)} worker(s) but all already assigned")
                    print(f"ERROR: Need more workers on {host} - only {len(workers_on_host)} available")
                    return False
                
                self.logger.info(f"Discovered port {actual_port} for worker {idx} on {host}")
                resolved_workers.append((host, actual_port))
            else:
                # Port was explicitly specified
                resolved_workers.append((host, port))
                used_ports.add(port)  # Track explicitly specified ports too
        
        # Update workers list with resolved ports
        self.workers = resolved_workers
        
        self.logger.info("All worker ports resolved successfully")
        return True
    
    def _batch_check_remote_paths(self, paths: List[str], check_type: str = 'file') -> List[str]:
        """
        Batch check if paths exist on remote filesystem (single SSH call).
        
        Args:
            paths: List of paths to check
            check_type: 'file' or 'dir' to check file or directory existence
            
        Returns:
            List of paths that exist
        """
        if not paths or not self.is_remote:
            return paths
        
        try:
            import subprocess
            import json
            
            # Get a worker to query
            all_workers = self.port_registry.get_all_workers(force_refresh=False)
            if not all_workers:
                self.logger.warning("No workers available for remote path validation, assuming paths exist")
                return paths
            
            # Use first worker
            worker_info = next(iter(all_workers.values()))
            hostname = worker_info['hostname']
            
            # Get SSH config from deployment config
            deployment_config_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "deployment_config.json")
            with open(deployment_config_path, 'r') as f:
                deployment_config = json.load(f)
            
            ssh_user = deployment_config['ssh']['user']
            ssh_opts = deployment_config['ssh']['options']
            
            # Build Python command to check all paths at once
            check_func = 'os.path.isfile' if check_type == 'file' else 'os.path.isdir'
            paths_json = json.dumps(paths)
            python_cmd = f"python3 -c 'import json,os; paths={paths_json}; print(json.dumps([p for p in paths if {check_func}(p)]))'"
            
            # Single SSH call to check all paths
            ssh_cmd = ['ssh', *ssh_opts.split(), f'{ssh_user}@{hostname}', python_cmd]
            
            result = subprocess.run(ssh_cmd, capture_output=True, text=True, timeout=30)
            
            if result.returncode == 0 and result.stdout.strip():
                existing_paths = json.loads(result.stdout)
                return existing_paths
            else:
                self.logger.warning(f"Remote path validation failed, assuming paths exist")
                return paths
                
        except Exception as e:
            self.logger.warning(f"Could not validate remote paths: {e}, assuming paths exist")
            return paths
    
    def _resolve_input_dirs(self, dir_patterns: List[str]) -> List[str]:
        """
        Resolve directory patterns to actual directory paths.
        
        Supports glob patterns like "data_*/", "data/*/", etc.
        For remote deployments, uses monitoring worker for path resolution (with fallback to SSH).
        
        Args:
            dir_patterns: List of directory paths or glob patterns
            
        Returns:
            List of resolved directory paths
        """
        if self.is_remote:
            # Try monitoring worker first
            if self.monitoring_worker:
                self.logger.info("🔍 DEBUG: Using monitoring worker for directory resolution")
                self.logger.info(f"🔍 DEBUG: Sending {len(dir_patterns)} pattern(s) to monitoring worker")
                self.logger.info(f"🔍 DEBUG: Patterns: {dir_patterns}")
                resolved_dirs = self.monitoring_worker.resolve_paths(dir_patterns, path_type='dir')
                if resolved_dirs is not None:
                    self.logger.info(f"🔍 DEBUG: Monitoring worker resolved {len(resolved_dirs)} director(ies)")
                    if resolved_dirs:
                        self.logger.info(f"🔍 DEBUG: Directories: {resolved_dirs}")
                    return sorted(list(set(resolved_dirs)))
                else:
                    self.logger.warning("🔍 DEBUG: Monitoring worker failed, falling back to SSH")
            
            # Fallback to SSH batch check
            resolved_dirs = self._batch_check_remote_paths(dir_patterns, check_type='dir')
            if resolved_dirs:
                self.logger.info(f"Validated {len(resolved_dirs)}/{len(dir_patterns)} remote director(ies) via SSH")
            return sorted(list(set(resolved_dirs)))
        
        # Local resolution with glob support
        resolved_dirs = []
        
        for pattern in dir_patterns:
            # Check if pattern contains glob characters
            if '*' in pattern or '?' in pattern or '[' in pattern:
                # Expand glob pattern
                matches = glob.glob(pattern)
                # Filter to only directories
                dir_matches = [m for m in matches if os.path.isdir(m)]
                resolved_dirs.extend(dir_matches)
                self.logger.info(f"Pattern '{pattern}' matched {len(dir_matches)} director(ies)")
            else:
                # Regular path - check if exists
                if os.path.isdir(pattern):
                    resolved_dirs.append(pattern)
                else:
                    self.logger.warning(f"Directory not found: {pattern}")
        
        return sorted(list(set(resolved_dirs)))
    
    def _resolve_input_files(self, file_patterns: List[str], base_dir: Optional[str]) -> List[str]:
        """
        Resolve file patterns to actual file paths.
        
        Supports glob patterns like "*.log", "file*.txt", etc.
        For remote deployments, uses monitoring worker for path resolution (with fallback to SSH).
        
        Args:
            file_patterns: List of file paths or glob patterns
            base_dir: Base directory to resolve relative patterns (None for absolute)
            
        Returns:
            List of resolved file paths
        """
        # Build all full pattern paths first
        full_patterns = []
        for pattern in file_patterns:
            if base_dir and not os.path.isabs(pattern):
                full_patterns.append(os.path.join(base_dir, pattern))
            else:
                full_patterns.append(pattern)
        
        # For remote: use monitoring worker or fallback to SSH
        if self.is_remote:
            # Try monitoring worker first
            if self.monitoring_worker:
                self.logger.info("🔍 DEBUG: Using monitoring worker for file resolution")
                self.logger.info(f"🔍 DEBUG: Sending {len(full_patterns)} pattern(s) to monitoring worker")
                self.logger.info(f"🔍 DEBUG: Patterns: {full_patterns}")
                resolved_files = self.monitoring_worker.resolve_paths(full_patterns, path_type='file')
                if resolved_files is not None:
                    self.logger.info(f"🔍 DEBUG: Monitoring worker resolved {len(resolved_files)} file(s)")
                    if resolved_files:
                        self.logger.info(f"🔍 DEBUG: Files: {resolved_files[:10]}{'...' if len(resolved_files) > 10 else ''}")
                    return resolved_files
                else:
                    self.logger.warning("🔍 DEBUG: Monitoring worker failed, falling back to SSH")
            
            # Fallback to SSH batch check
            resolved_files = self._batch_check_remote_paths(full_patterns, check_type='file')
            if resolved_files:
                self.logger.info(f"Validated {len(resolved_files)}/{len(full_patterns)} remote file(s) via SSH")
            return resolved_files
        
        # Local resolution with glob support
        resolved_files = []
        
        for pattern, full_pattern in zip(file_patterns, full_patterns):
            # Check if pattern contains glob characters
            if '*' in pattern or '?' in pattern or '[' in pattern:
                # Expand glob pattern
                matches = glob.glob(full_pattern)
                # Filter to only files
                file_matches = [m for m in matches if os.path.isfile(m)]
                resolved_files.extend(file_matches)
                self.logger.debug(f"Pattern '{full_pattern}' matched {len(file_matches)} file(s)")
            else:
                # Regular path - check if exists
                if os.path.isfile(full_pattern):
                    resolved_files.append(full_pattern)
                else:
                    self.logger.warning(f"File not found: {full_pattern}")
        
        return resolved_files
    
    def _validate_setup(self) -> List[str]:
        """
        Validate configuration and return list of input files.
        
        Supports:
        - input_dir: Directory path or glob pattern (e.g., "data_*/", "data/*/")
        - input_files: List of files or glob pattern (e.g., "*.log", "file*.txt")
        - Both: If input_files are relative, concatenate with input_dir
        
        Returns:
            Sorted list of input file paths
            
        Raises:
            FileNotFoundError: If input directory/file doesn't exist
            SystemExit: If validation fails
        """
        all_files = []
        
        # Case 1: Both input_dir and input_files specified
        if self.input_dir and self.input_files:
            # Resolve input_dir (may be glob pattern)
            resolved_dirs = self._resolve_input_dirs(self.input_dir)
            
            if not resolved_dirs:
                if len(self.input_dir) == 1:
                    input_dir_str = self.input_dir[0]
                else:
                    input_dir_str = ', '.join(self.input_dir)
                self.logger.critical(f"No directories matched pattern: {input_dir_str}")
                raise FileNotFoundError(f"No directories matched: {input_dir_str}")
            
            # Process input_files (may contain globs)
            file_patterns = self.input_files
            
            # Check if first file is absolute or relative
            first_pattern = file_patterns[0]
            if os.path.isabs(first_pattern):
                # Absolute paths - use directly
                self.logger.info(f"Using absolute input_files: {file_patterns}")
                all_files = self._resolve_input_files(file_patterns, base_dir=None)
            else:
                # Relative paths - concatenate with each resolved directory
                self.logger.info(f"Concatenating input_files with input_dir: {self.input_dir}")
                for dir_path in resolved_dirs:
                    files_in_dir = self._resolve_input_files(file_patterns, base_dir=dir_path)
                    all_files.extend(files_in_dir)
                    self.logger.info(f"  Found {len(files_in_dir)} file(s) in {dir_path}")
        
        # Case 2: Only input_files specified
        elif self.input_files:
            file_patterns = self.input_files
            self.logger.info(f"Input files/patterns: {file_patterns}")
            all_files = self._resolve_input_files(file_patterns, base_dir=None)
        
        # Case 3: Only input_dir specified
        elif self.input_dir:
            if len(self.input_dir) == 1:
                input_dir_str = self.input_dir[0]
            else:
                input_dir_str = ', '.join(self.input_dir)
            self.logger.info(f"Input directory/pattern: {input_dir_str}")
            resolved_dirs = self._resolve_input_dirs(self.input_dir)
            
            if not resolved_dirs:
                self.logger.critical(f"No directories matched pattern: {input_dir_str}")
                raise FileNotFoundError(f"No directories matched: {input_dir_str}")
            
            # Gather all files from matched directories
            for dir_path in resolved_dirs:
                files_in_dir = sorted([
                    os.path.join(dir_path, f) 
                    for f in os.listdir(dir_path) 
                    if os.path.isfile(os.path.join(dir_path, f))
                ])
                all_files.extend(files_in_dir)
                self.logger.info(f"  Found {len(files_in_dir)} file(s) in {dir_path}")
        
        # Validate results
        if not all_files:
            self.logger.critical(f"No input files found")
            print(f"ERROR: No input files found")
            sys.exit(1)
        
        # Remove duplicates and sort
        all_files = sorted(list(set(all_files)))
        
        self.logger.info(f"Found {len(all_files)} input files total")
        self.exp_logger.set_input_files(len(all_files))
        
        if self.n_workers < 1:
            self.logger.critical("Need at least one worker server")
            self.exp_logger.log_summary("SCHEDULER", "ERROR", "Need at least one worker server")
            print("ERROR: Need at least one worker server")
            sys.exit(1)
        
        self.logger.info(f"Configured {self.n_workers} workers total")
        self.exp_logger.log_summary("SCHEDULER", "INFO", f"Input: {len(all_files)} file(s), Workers: {self.n_workers}")
        
        return all_files
    
    def _send_map_to_worker(self, host: str, port: int, my_idx: int,
                           file_list: List[str]) -> bool:
        """
        Connect to worker and send map command.
        
        Args:
            host: Worker hostname
            port: Worker port
            my_idx: Worker index
            file_list: Files assigned to this worker
            
        Returns:
            True on success, False on failure
        """
        try:
            sock = socket.create_connection((host, port), timeout=10)
        except Exception as e:
            self.logger.error(f"Cannot connect to worker {my_idx} ({host}:{port}): {e}")
            return False

        try:
            reader = sock.makefile("r", encoding="utf-8")
            writer = sock.makefile("w", encoding="utf-8")

            # Build JSON message with job configuration
            message = {
                "command": "map",
                "my_idx": my_idx,
                "workers": [{"host": h, "port": p, "idx": idx} 
                           for idx, (h, p) in enumerate(self.workers)],
                "num_threads": self.num_threads,
                "files": file_list,
                # Job module information
                "job_module": self.job_module,
                "mapper_function": self.mapper_function,
                "reducer_function": self.reducer_function,
                # Experiment logging information
                "experiment_log_dir": self.exp_logger.get_experiment_dir_name(),
            }
            
            # Add combiner if specified
            if self.combiner_function:
                message["combiner_function"] = self.combiner_function
            
            json.dump(message, writer)
            writer.write("\n")
            writer.flush()

            # Set read timeout (300s idle timeout - 5 minutes)
            sock.settimeout(300)
            
            # Loop reading responses until map_done or error
            while True:
                try:
                    response_line = reader.readline()
                except socket.timeout:
                    self.logger.error(f"Worker {my_idx} ({host}:{port}) idle timeout (no data for 300s) during map")
                    return False
                    
                if not response_line:
                    self.logger.error(f"Connection closed by worker {my_idx} ({host}:{port}) during map")
                    return False
                
                try:
                    response = json.loads(response_line.strip())
                    status = response.get("status")
                    
                    if status == "map_done":
                        self.logger.info(f"Received map_done from worker {my_idx} ({host}:{port})")
                        return True
                    elif status == "error":
                        error_msg = response.get("message", "unknown error")
                        self.logger.error(f"Worker {my_idx} ({host}:{port}) reported error: {error_msg}")
                        return False
                    elif status == "progress":
                        progress_info = response.get("info", "")
                        self.logger.info(f"Progress from worker {my_idx} ({host}:{port}): {progress_info}")
                    elif status == "heartbeat":
                        self.logger.debug(f"Heartbeat from worker {my_idx} ({host}:{port})")
                    else:
                        self.logger.warning(f"Unknown status from worker {my_idx} ({host}:{port}): {response}")
                        
                except json.JSONDecodeError:
                    self.logger.debug(f"Non-JSON output from worker {my_idx} ({host}:{port}): {response_line.strip()}")
                    continue
                
        except socket.timeout:
            self.logger.error(f"Timeout waiting for worker {my_idx} ({host}:{port}) during map")
            return False
        except Exception as e:
            self.logger.error(f"Exception during map with worker {my_idx} ({host}:{port}): {e}")
            return False
        finally:
            try:
                reader.close()
            except Exception:
                pass
            try:
                writer.close()
            except Exception:
                pass
            sock.close()
    
    def _send_reduce_to_worker(self, host: str, port: int, 
                               mappers_info: List[Dict[str, any]]) -> bool:
        """
        Connect to worker and send reduce command with mapper information.
        
        For pull-based shuffle, reducers need to know where to fetch data from.
        
        Args:
            host: Worker hostname
            port: Worker port
            mappers_info: List of mapper info dicts with host, port, idx
            
        Returns:
            True on success, False on failure
        """
        try:
            sock = socket.create_connection((host, port), timeout=10)
        except Exception as e:
            self.logger.error(f"Cannot connect to worker ({host}:{port}) for reduce: {e}")
            return False

        try:
            reader = sock.makefile("r", encoding="utf-8")
            writer = sock.makefile("w", encoding="utf-8")
            
            # Build JSON message with mapper info for pull-based shuffle and job config
            message = {
                "command": "reduce",
                "output_dir": self.output_dir,
                "mappers": mappers_info,
                # Job module information
                "job_module": self.job_module,
                "mapper_function": self.mapper_function,
                "reducer_function": self.reducer_function,
            }
            
            # Add combiner if specified
            if self.combiner_function:
                message["combiner_function"] = self.combiner_function
            
            json.dump(message, writer)
            writer.write("\n")
            writer.flush()

            # Set read timeout (300s idle timeout - 5 minutes)
            sock.settimeout(300)
            
            # Loop reading responses until reduce_done or error
            while True:
                try:
                    response_line = reader.readline()
                except socket.timeout:
                    self.logger.error(f"Worker ({host}:{port}) idle timeout (no data for 300s) during reduce")
                    return False
                    
                if not response_line:
                    self.logger.error(f"Connection closed by worker ({host}:{port}) during reduce")
                    return False
                
                try:
                    response = json.loads(response_line.strip())
                    status = response.get("status")
                    
                    if status == "reduce_done":
                        self.logger.info(f"Received reduce_done from worker ({host}:{port})")
                        return True
                    elif status == "error":
                        error_msg = response.get("message", "unknown error")
                        self.logger.error(f"Worker ({host}:{port}) reported error: {error_msg}")
                        return False
                    elif status == "progress":
                        progress_info = response.get("info", "")
                        self.logger.info(f"Progress from worker ({host}:{port}): {progress_info}")
                    elif status == "heartbeat":
                        self.logger.debug(f"Heartbeat from worker ({host}:{port})")
                    else:
                        self.logger.warning(f"Unknown status from worker ({host}:{port}): {response}")
                        
                except json.JSONDecodeError:
                    self.logger.debug(f"Non-JSON output from worker ({host}:{port}): {response_line.strip()}")
                    continue
                
        except socket.timeout:
            self.logger.error(f"Timeout waiting for worker ({host}:{port}) during reduce")
            return False
        except Exception as e:
            self.logger.error(f"Exception during reduce with worker ({host}:{port}): {e}")
            return False
        finally:
            try:
                reader.close()
            except Exception:
                pass
            try:
                writer.close()
            except Exception:
                pass
            sock.close()
    
    def _send_cleanup_to_worker(self, host: str, port: int) -> bool:
        """
        Connect to worker and send cleanup command to delete intermediate files.
        
        Args:
            host: Worker hostname
            port: Worker port
            
        Returns:
            True on success, False on failure
        """
        try:
            sock = socket.create_connection((host, port), timeout=10)
        except Exception as e:
            self.logger.error(f"Cannot connect to worker ({host}:{port}) for cleanup: {e}")
            return False

        try:
            reader = sock.makefile("r", encoding="utf-8")
            writer = sock.makefile("w", encoding="utf-8")
            
            # Build JSON message
            message = {"command": "cleanup"}
            
            json.dump(message, writer)
            writer.write("\n")
            writer.flush()

            # Set read timeout
            sock.settimeout(30)
            
            # Read response
            try:
                response_line = reader.readline()
            except socket.timeout:
                self.logger.error(f"Worker ({host}:{port}) timeout during cleanup")
                return False
                
            if not response_line:
                self.logger.error(f"Connection closed by worker ({host}:{port}) during cleanup")
                return False
            
            try:
                response = json.loads(response_line.strip())
                status = response.get("status")
                
                if status == "cleanup_done":
                    self.logger.info(f"Received cleanup_done from worker ({host}:{port})")
                    return True
                elif status == "error":
                    error_msg = response.get("message", "unknown error")
                    self.logger.error(f"Worker ({host}:{port}) cleanup error: {error_msg}")
                    return False
                else:
                    self.logger.warning(f"Unknown cleanup status from worker ({host}:{port}): {status}")
                    return False
                    
            except json.JSONDecodeError:
                self.logger.error(f"Invalid JSON from worker ({host}:{port}) during cleanup")
                return False
            
        except socket.timeout:
            self.logger.error(f"Timeout waiting for worker ({host}:{port}) during cleanup")
            return False
        except Exception as e:
            self.logger.error(f"Exception during cleanup with worker ({host}:{port}): {e}")
            return False
        finally:
            try:
                reader.close()
            except Exception:
                pass
            try:
                writer.close()
            except Exception:
                pass
            sock.close()
    
    def _map_phase(self, assignments: List[List[str]]) -> bool:
        """
        Execute MAP phase across all workers.
        
        Args:
            assignments: List of file lists, one per worker
            
        Returns:
            True if all workers succeeded, False otherwise
        """
        self.logger.info("="*60)
        self.logger.info("Starting MAP phase")
        self.logger.info("="*60)
        
        # Start MAP phase in progress tracker
        if self.progress_tracker:
            self.progress_tracker.start_map_phase()
        
        map_threads = []
        
        def map_wrapper(idx: int, host: str, port: int, files: List[str]):
            """Wrapper to capture map results in instance variable"""
            result = self._send_map_to_worker(host, port, idx, files)
            self.map_results[idx] = result
            # Report progress
            if self.progress_tracker:
                self.progress_tracker.update_map_progress(idx, completed=result)
        
        # Start all map tasks in parallel (send empty MAP to workers with no files)
        for idx, (host, port) in enumerate(self.workers):
            files_for_worker = assignments[idx]
            
            if not files_for_worker:
                # Send empty MAP to create intermediate directory structure
                # This allows workers to respond to FETCH requests with empty partitions
                self.logger.info(f"Worker {idx} ({host}:{port}) -> 0 files (will create empty partitions for REDUCE)")
            else:
                self.logger.info(f"Assigning worker {idx} ({host}:{port}) -> {len(files_for_worker)} files")
            
            t = threading.Thread(
                target=map_wrapper,
                args=(idx, host, port, files_for_worker),
            )
            t.start()
            map_threads.append(t)

        # Wait for all map tasks to complete
        for t in map_threads:
            t.join()
        
        # Check for failures (only among workers that actually ran MAP)
        map_failures = [idx for idx, success in self.map_results.items() if not success]
        if map_failures:
            self.logger.critical(f"MAP phase failed for workers: {map_failures}")
            self.exp_logger.log_summary("SCHEDULER", "ERROR", f"MAP phase failed for workers: {map_failures}")
            for idx in map_failures:
                self.exp_logger.update_worker_status(idx, "map", "failed")
            print(f"ERROR: MAP phase failed for workers: {map_failures}")
            return False
        
        # Mark successful workers
        for idx in self.map_results.keys():
            if self.map_results[idx]:
                self.exp_logger.update_worker_status(idx, "map", "completed")
        
        self.logger.info("MAP phase completed successfully")
        self.exp_logger.log_summary("SCHEDULER", "INFO", "MAP phase completed successfully")
        return True
    
    def _reduce_phase(self) -> bool:
        """
        Execute REDUCE phase across all workers.
        
        For pull-based shuffle, passes mapper information to each reducer
        so they can fetch their partition data.
        
        Returns:
            True if all workers succeeded, False otherwise
        """
        self.logger.info("="*60)
        self.logger.info("Starting REDUCE phase")
        self.logger.info("="*60)
        
        # Start REDUCE phase in progress tracker
        if self.progress_tracker:
            # Count actual mappers (workers that completed MAP)
            num_reducers = len([idx for idx, success in self.map_results.items() if success])
            self.progress_tracker.start_reduce_phase(num_reducers)
        
        # Build mapper info list for reducers - only include workers that actually ran MAP
        # (Workers that skipped MAP have no partition data to fetch)
        mappers_info = []
        for idx, (host, port) in enumerate(self.workers):
            # Check if this worker participated in MAP phase
            if idx in self.map_results and self.map_results[idx]:
                mappers_info.append({"host": host, "port": port, "idx": idx})
        
        if not mappers_info:
            self.logger.error("No mappers available for REDUCE phase")
            return False
        
        self.logger.info(f"Reducers will fetch from {len(mappers_info)} mapper(s): {[m['idx'] for m in mappers_info]}")
        
        reduce_threads = []
        
        def reduce_wrapper(idx: int, host: str, port: str):
            """Wrapper to capture reduce results in instance variable"""
            result = self._send_reduce_to_worker(host, port, mappers_info)
            self.reduce_results[idx] = result
            # Report progress
            if self.progress_tracker:
                self.progress_tracker.update_reduce_progress(idx, completed=result)
        
        # Start all reduce tasks in parallel - only for mappers that ran MAP
        # (Only they have partition data to reduce)
        for mapper in mappers_info:
            idx = mapper["idx"]
            host = mapper["host"]
            port = mapper["port"]
            self.logger.info(f"Starting REDUCE on worker {idx} ({host}:{port})")
            t = threading.Thread(target=reduce_wrapper, args=(idx, host, port))
            t.start()
            reduce_threads.append(t)

        # Wait for all reduce tasks to complete
        for t in reduce_threads:
            t.join()
        
        # Check for failures
        reduce_failures = [idx for idx, success in self.reduce_results.items() if not success]
        if reduce_failures:
            self.logger.critical(f"REDUCE phase failed for workers: {reduce_failures}")
            self.exp_logger.log_summary("SCHEDULER", "ERROR", f"REDUCE phase failed for workers: {reduce_failures}")
            for idx in reduce_failures:
                self.exp_logger.update_worker_status(idx, "reduce", "failed")
            print(f"ERROR: REDUCE phase failed for workers: {reduce_failures}")
            return False
        
        # Mark successful workers
        for idx in self.reduce_results.keys():
            if self.reduce_results[idx]:
                self.exp_logger.update_worker_status(idx, "reduce", "completed")
        
        self.logger.info("REDUCE phase completed successfully")
        self.exp_logger.log_summary("SCHEDULER", "INFO", "REDUCE phase completed successfully")
        return True
    
    def _cleanup_phase(self) -> bool:
        """
        Execute CLEANUP phase across all workers.
        
        Deletes intermediate files from worker machines after reduce completes.
        
        Returns:
            True if all workers succeeded, False on any failure
        """
        self.logger.info("="*60)
        self.logger.info("Starting CLEANUP phase")
        self.logger.info("="*60)
        
        # Start CLEANUP phase in progress tracker
        if self.progress_tracker:
            self.progress_tracker.start_cleanup_phase()
        
        cleanup_threads = []
        
        def cleanup_wrapper(idx: int, host: str, port: str):
            """Wrapper to capture cleanup results in instance variable"""
            result = self._send_cleanup_to_worker(host, port)
            self.cleanup_results[idx] = result
        
        # Start all cleanup tasks in parallel
        for idx, (host, port) in enumerate(self.workers):
            t = threading.Thread(target=cleanup_wrapper, args=(idx, host, port))
            t.start()
            cleanup_threads.append(t)

        # Wait for all cleanup tasks to complete
        for t in cleanup_threads:
            t.join()
        
        # Update progress tracker with final cleanup count
        if self.progress_tracker:
            completed = sum(1 for v in self.cleanup_results.values() if v)
            self.progress_tracker.update_cleanup_progress(completed)
        
        # Check for failures (log but don't fail job)
        cleanup_failures = [idx for idx, success in self.cleanup_results.items() if not success]
        if cleanup_failures:
            self.logger.warning(f"CLEANUP phase had failures for workers: {cleanup_failures}")
            self.logger.warning("Job succeeded but intermediate files may remain on some workers")
            # Don't fail the job for cleanup failures
        else:
            self.logger.info("CLEANUP phase completed successfully")
        
        return True
    
    def run(self, checkpoint_notes: str = "", show_progress: bool = True) -> bool:
        """
        Execute the complete MapReduce job.
        
        Args:
            checkpoint_notes: Optional notes to include in experiment checkpoint
            show_progress: Show real-time progress bars (default: True)
        
        Returns:
            True if job completed successfully, False otherwise
        """
        self.logger.info("="*60)
        self.logger.info("MapReduce Scheduler Starting")
        self.logger.info("="*60)
        self.logger.info(f"Loading configuration from: {self.config_file}")
        
        # Log to experiment summary
        self.exp_logger.log_summary("SCHEDULER", "INFO", f"Experiment started: {self.exp_logger.experiment_id}")
        self.exp_logger.log_summary("SCHEDULER", "INFO", f"Job: {self.job_name}")
        self.exp_logger.log_summary("SCHEDULER", "INFO", f"Config: {self.config_file}")
        
        # Record start time
        start_time = datetime.now()
        
        # Auto-discover workers if in auto-discovery mode
        if self.auto_discovery_mode:
            if not self._discover_all_workers():
                self._save_run_results(start_time, False, "Worker auto-discovery failed")
                return False
        # Resolve worker ports from registry if using auto-port
        elif any(self.workers_use_registry):
            if not self._resolve_worker_ports():
                self._save_run_results(start_time, False, "Worker port resolution failed")
                return False
        
        # Validate setup and get input files
        all_files = self._validate_setup()
        
        # Initialize progress tracker (now that we know worker count and file count)
        # Disable if output is not a TTY (e.g., piped to file)
        disable_progress = not show_progress or not sys.stdout.isatty()
        self.progress_tracker = MapReduceProgressTracker(
            num_workers=self.n_workers,
            total_files=len(all_files),
            disable=disable_progress
        )
        self.progress_tracker.start()
        
        # Partition files among workers
        assignments = self._partition_files_among_workers(all_files)

        # Create experiment checkpoint before starting
        try:
            self.logger.info("Creating experiment checkpoint...")
            self.checkpoint_path = create_checkpoint_for_run(
                self.checkpoint_dir, self.config_file, all_files, 
                self.job_module_path, checkpoint_notes)
            self.checkpoint_id = os.path.basename(self.checkpoint_path)
            self.logger.info(f"✓ Checkpoint created: {self.checkpoint_id}")
            self.logger.info(f"  Location: {self.checkpoint_path}")
            self.exp_logger.log_summary("SCHEDULER", "INFO", f"Checkpoint created: {self.checkpoint_id}")
        except Exception as e:
            self.logger.warning(f"Failed to create checkpoint: {e}")
            self.logger.warning("Continuing without checkpoint...")
            self.exp_logger.log_summary("SCHEDULER", "WARNING", f"Checkpoint creation failed: {e}")
        
        # Execute MAP phase
        map_start = time.time()
        if not self._map_phase(assignments):
            if self.progress_tracker:
                self.progress_tracker.complete(success=False)
            self._save_run_results(start_time, False, "MAP phase failed")
            self.exp_logger.finalize("failed")
            return False
        map_duration = time.time() - map_start
        self.exp_logger.set_timing("map_phase", map_duration)
        
        # Execute REDUCE phase
        reduce_start = time.time()
        if not self._reduce_phase():
            if self.progress_tracker:
                self.progress_tracker.complete(success=False)
            self._save_run_results(start_time, False, "REDUCE phase failed")
            self.exp_logger.finalize("failed")
            return False
        reduce_duration = time.time() - reduce_start
        self.exp_logger.set_timing("reduce_phase", reduce_duration)
        
        # Execute CLEANUP phase
        self._cleanup_phase()  # Don't fail job if cleanup fails
        
        # Success - save results
        self._save_run_results(start_time, True, "Job completed successfully")
        
        # Count output files
        if self.is_remote and self.monitoring_worker:
            # Remote deployment: use monitoring worker to count files on NFS
            self.logger.info("Counting output files via monitoring worker...")
            output_file_count = self.monitoring_worker.count_files_in_dir(self.output_dir)
            if output_file_count is None:
                self.logger.warning("Failed to count output files via monitoring worker, assuming 0")
                output_file_count = 0
            else:
                self.logger.info(f"Found {output_file_count} output file(s) in {self.output_dir}")
        else:
            # Local deployment: count files directly
            output_file_count = len([f for f in os.listdir(self.output_dir) if os.path.isfile(os.path.join(self.output_dir, f))]) if os.path.exists(self.output_dir) else 0
        self.exp_logger.set_output_files(output_file_count)
        
        # Update checkpoint metadata with actual runtime values
        self._update_checkpoint_metadata(all_files)
        
        # Complete progress tracker
        if self.progress_tracker:
            self.progress_tracker.complete(success=True)
        
        # Finalize experiment logging
        self.exp_logger.finalize("completed")
        
        self.logger.info(f"MapReduce job completed! Output in: {self.output_dir}")
        self.logger.info("="*60)
        self.exp_logger.log_summary("SCHEDULER", "INFO", f"Job completed successfully")
        self.exp_logger.log_summary("SCHEDULER", "INFO", f"Output directory: {self.output_dir}")
        print(f"\nSUCCESS: MapReduce job completed!")
        print(f"Experiment ID: {self.exp_logger.experiment_id}")
        print(f"Logs: {self.exp_logger.get_experiment_dir()}")
        if self.checkpoint_id:
            print(f"Checkpoint: {self.checkpoint_id}")
        print(f"Output: {self.output_dir}")
        return True

    def _update_checkpoint_metadata(self, all_files: List[str]) -> None:
        """Update checkpoint metadata with actual runtime values."""
        if not self.checkpoint_path:
            return
        
        try:
            metadata_path = os.path.join(self.checkpoint_path, "metadata.json")
            if not os.path.exists(metadata_path):
                return
            
            # Load existing metadata
            with open(metadata_path, 'r') as f:
                metadata = json.load(f)
            
            # Update with actual runtime values
            metadata['num_workers'] = self.n_workers
            metadata['output_dir'] = self.output_dir  # Resolved output directory
            metadata['num_input_files'] = len(all_files)
            
            # Calculate total input size
            if self.is_remote and self.monitoring_worker:
                # Remote: get file sizes via monitoring worker
                size_map = self.monitoring_worker.get_file_sizes(all_files)
                if size_map:
                    metadata['total_input_size'] = sum(size_map.values())
                    # Update input manifest with actual sizes
                    metadata['input_manifest'] = [
                        {
                            'path': fpath,
                            'size': size_map.get(fpath, 0)
                        }
                        for fpath in all_files
                    ]
            else:
                # Local: get file sizes directly
                total_size = 0
                input_manifest = []
                for fpath in all_files:
                    try:
                        size = os.path.getsize(fpath) if os.path.isfile(fpath) else 0
                        total_size += size
                        input_manifest.append({
                            'path': fpath,
                            'size': size
                        })
                    except OSError:
                        pass
                metadata['total_input_size'] = total_size
                metadata['input_manifest'] = input_manifest
            
            # Save updated metadata
            with open(metadata_path, 'w') as f:
                json.dump(metadata, f, indent=2)
            
            self.logger.debug("Updated checkpoint metadata with runtime values")
        except Exception as e:
            self.logger.warning(f"Failed to update checkpoint metadata: {e}")
    
    def _save_run_results(self, start_time: datetime, success: bool, message: str) -> None:
        """Save job execution results to checkpoint directory."""
        if not self.checkpoint_path:
            return
        
        try:
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            # Collect output file information if successful
            output_files = []
            if success:
                if self.is_remote and self.monitoring_worker:
                    # Remote: list files via monitoring worker
                    self.logger.debug("Listing output files via monitoring worker...")
                    resolved_files = self.monitoring_worker.resolve_paths([os.path.join(self.output_dir, "*")], path_type='file')
                    if resolved_files:
                        for fpath in resolved_files:
                            fname = os.path.basename(fpath)
                            # Get file sizes via monitoring worker
                            size_map = self.monitoring_worker.get_file_sizes([fpath])
                            size = size_map.get(fpath, 0) if size_map else 0
                            output_files.append({
                                'filename': fname,
                                'size': size,
                                'path': fpath
                            })
                elif os.path.exists(self.output_dir):
                    # Local: list files directly
                    for fname in os.listdir(self.output_dir):
                        fpath = os.path.join(self.output_dir, fname)
                        if os.path.isfile(fpath):
                            output_files.append({
                                'filename': fname,
                                'size': os.path.getsize(fpath),
                                'path': fpath
                            })
            
            # Create results summary
            results = {
                'success': success,
                'message': message,
                'start_time': start_time.strftime('%Y-%m-%d %H:%M:%S'),
                'end_time': end_time.strftime('%Y-%m-%d %H:%M:%S'),
                'duration_seconds': duration,
                'map_phase': {
                    'total_workers': len(self.map_results),
                    'successful': sum(1 for v in self.map_results.values() if v),
                    'failed': sum(1 for v in self.map_results.values() if not v)
                },
                'reduce_phase': {
                    'total_workers': len(self.reduce_results),
                    'successful': sum(1 for v in self.reduce_results.values() if v),
                    'failed': sum(1 for v in self.reduce_results.values() if not v)
                },
                'output_files': output_files,
                'total_output_size': sum(f['size'] for f in output_files)
            }
            
            # Save to checkpoint directory
            results_path = os.path.join(self.checkpoint_path, "run_results.json")
            with open(results_path, 'w') as f:
                json.dump(results, f, indent=2)
            
            self.logger.info(f"Run results saved to checkpoint: {results_path}")
        except Exception as e:
            self.logger.warning(f"Failed to save run results: {e}")


def main():
    """Entry point for the MapReduce scheduler."""
    if len(sys.argv) < 2 or sys.argv[1] in ['-h', '--help']:
        print("Usage: python -m mapreduce.scheduler <config_file> [notes]")
        print("  config_file: Path to job configuration JSON")
        print("  notes: Optional experiment notes (quoted string)")
        print("\nExample:")
        print("  python -m mapreduce.scheduler configs/job_config.json 'Baseline test'")
        sys.exit(0 if len(sys.argv) >= 2 else 1)
    
    config_file = sys.argv[1]
    notes = sys.argv[2] if len(sys.argv) > 2 else ""
    
    # Determine log directory based on config
    # If running remotely with NFS, use NFS logs directory
    try:
        with open(config_file, 'r') as f:
            config = json.load(f)
        
        is_remote = config.get("is_remote", True)
        
        # Try to load deployment config for NFS paths
        deployment_config_path = os.path.join(os.path.dirname(__file__), "deployment_config.json")
        if is_remote and os.path.exists(deployment_config_path):
            with open(deployment_config_path, 'r') as f:
                deployment_config = json.load(f)
            worker_log_dir = deployment_config['paths']['logs_dir']
            print(f"Using NFS log directory: {worker_log_dir}")
        else:
            worker_log_dir = LOCAL_LOG_DIR
    except Exception as e:
        print(f"Warning: Could not determine log directory from config: {e}")
        worker_log_dir = LOCAL_LOG_DIR

    scheduler_log_dir = LOCAL_LOG_DIR
    
    # Create and run scheduler
    scheduler = MapReduceScheduler(
        config_file, 
        scheduler_log_dir=scheduler_log_dir, worker_log_dir=worker_log_dir)
    success = scheduler.run(checkpoint_notes=notes)
    
    if not success:
        sys.exit(1)


if __name__ == "__main__":
    main()
