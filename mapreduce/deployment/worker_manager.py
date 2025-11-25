"""
Worker management via SSH for remote MapReduce workers.
"""

import json
import socket
import subprocess
import time
from typing import Dict, List, Optional, Tuple
from pathlib import Path

from .config import DeploymentConfig


class WorkerManager:
    """Manages remote worker processes via SSH."""
    
    def __init__(self, config: DeploymentConfig):
        """
        Initialize worker manager.
        
        Args:
            config: Deployment configuration
        """
        self.config = config
        self.worker_info: Dict[str, Dict] = {}
    
    @staticmethod
    def normalize_hostname(hostname: str) -> str:
        """
        Normalize hostname for SSH connections.
        
        Converts short hostnames to FQDN for Telecom Paris machines:
        - tp-1a201-23 -> tp-1a201-23.enst.fr
        - tp-3r3-05 -> tp-3r3-05.enst.fr
        
        Preserves:
        - IP addresses (e.g., 192.168.1.1)
        - localhost
        - Already qualified names (e.g., tp-1a201-23.enst.fr)
        - Other global hostnames
        
        Args:
            hostname: Hostname to normalize
            
        Returns:
            Normalized hostname suitable for SSH
        """
        import re
        
        # Already FQDN or has domain
        if '.' in hostname:
            return hostname
        
        # localhost or IP address - keep as-is
        if hostname in ['localhost', '127.0.0.1', '0.0.0.0']:
            return hostname
        
        # Check if it's an IP address
        ip_pattern = r'^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$'
        if re.match(ip_pattern, hostname):
            return hostname
        
        # Telecom Paris machine pattern: tp-XXXX-YY or tp-XrX-YY
        tp_pattern = r'^tp-[0-9a-z]+-[0-9]+$'
        if re.match(tp_pattern, hostname, re.IGNORECASE):
            return f"{hostname}.enst.fr"
        
        # Default: return as-is (might be a global hostname)
        return hostname
    
    def _ssh_command(self, host: str, command: str) -> Tuple[int, str, str]:
        """
        Execute command on remote host via SSH.
        
        Args:
            host: Remote hostname (will be normalized)
            command: Command to execute
            
        Returns:
            Tuple of (return_code, stdout, stderr)
        """
        # Normalize hostname for SSH connectivity
        host = self.normalize_hostname(host)
        
        ssh_opts = self.config.ssh_opts.split()
        ssh_cmd = [
            'ssh',
            *ssh_opts,
            f"{self.config.ssh_user}@{host}",
            command
        ]
        
        try:
            result = subprocess.run(
                ssh_cmd,
                capture_output=True,
                text=True,
                timeout=30
            )
            return result.returncode, result.stdout, result.stderr
        except subprocess.TimeoutExpired:
            return -1, "", "SSH timeout"
        except Exception as e:
            return -1, "", str(e)
    
    def _check_port(self, host: str, port: int, timeout: int = 5) -> bool:
        """
        Check if port is open on remote host.
        
        Args:
            host: Remote hostname
            port: Port number
            timeout: Connection timeout in seconds
            
        Returns:
            True if port is open, False otherwise
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        try:
            result = sock.connect_ex((host, port))
            return result == 0
        finally:
            sock.close()
    
    def _get_worker_pids(self, host: str) -> List[int]:
        """
        Get PIDs of ALL worker processes on remote host.
        
        Args:
            host: Remote hostname
            
        Returns:
            List of PIDs (empty if none found)
        """
        # Find all worker processes - match specifically 'mapreduce.worker' module
        cmd = "pgrep -f 'python.*mapreduce\\.worker'"
        returncode, stdout, _ = self._ssh_command(host, cmd)
        
        if returncode == 0 and stdout.strip():
            try:
                return [int(pid) for pid in stdout.strip().split('\n') if pid]
            except (ValueError, IndexError):
                return []
        return []
    
    @staticmethod
    def _classify_error(error: str, details: str = "") -> str:
        """
        Classify error type to determine if retry should happen.
        
        Args:
            error: Error type string
            details: Additional error details (stderr, etc.)
            
        Returns:
            'connection' - Network/connection issues (should retry)
            'code' - Code execution errors (should not retry)
            'unknown' - Unknown error type (default to retry)
        """
        connection_indicators = [
            'SSH timeout',
            'Connection refused',
            'Connection timed out',
            'No route to host',
            'Network is unreachable',
            'SSH command failed',
            'Could not resolve hostname',
            'Permission denied (publickey',
            'Port not accessible',
            'ssh: connect to host'
        ]
        
        code_execution_indicators = [
            'ImportError',
            'ModuleNotFoundError',
            'SyntaxError',
            'IndentationError',
            'NameError',
            'AttributeError',
            'TypeError',
            'ValueError',
            'KeyError',
            'FileNotFoundError',
            'Python',
            'Traceback',
            'Exception',
        ]
        
        combined = f"{error} {details}".lower()
        
        # Check for connection issues first
        for indicator in connection_indicators:
            if indicator.lower() in combined:
                return 'connection'
        
        # Check for code execution errors
        for indicator in code_execution_indicators:
            if indicator.lower() in combined:
                return 'code'
        
        # Default to retry for unknown errors
        return 'unknown'
    
    def _get_worker_pid(self, host: str) -> Optional[int]:
        """
        Get PID of first worker process on remote host (legacy compatibility).
        
        Args:
            host: Remote hostname
            
        Returns:
            PID if found, None otherwise
        """
        pids = self._get_worker_pids(host)
        return pids[0] if pids else None
    
    def launch_workers(
        self,
        pool_name: str,
        kill_existing: bool = False,
        verbose: bool = True
    ) -> Dict[str, Dict]:
        """
        Launch workers on remote hosts.
        
        Args:
            pool_name: Name of worker pool to launch
            kill_existing: Kill existing workers before launching
            verbose: Print progress messages
            
        Returns:
            Dictionary mapping hostname to worker info
        """
        if verbose:
            print(f"\n{'='*60}")
            print(f"Launching Workers: {pool_name}")
            print(f"{'='*60}")
        
        workers = self.config.get_worker_pool(pool_name)
        
        if kill_existing:
            if verbose:
                print(f"\n🔄 Killing existing workers...")
            self.stop_workers(workers, verbose=False)
            time.sleep(2)
        
        deployment_dir = Path(self.config.deployment_dir)
        logs_dir = Path(self.config.logs_dir)
        
        # Ensure logs directory exists on remote NFS (not locally!)
        # Pick first host to create the directory via SSH
        if workers:
            mkdir_cmd = f'mkdir -p {logs_dir}'
            self._ssh_command(workers[0], mkdir_cmd)
        
        results = {}
        
        for idx, host in enumerate(workers, 1):
            if verbose:
                print(f"\n[{idx}/{len(workers)}] Launching worker on {host}...")
            
            # Build worker launch command
            # Use auto-port if worker_port is "auto" or None
            port_arg = "--auto-port" if self.config.worker_port in ["auto", None] else f"--port {self.config.worker_port}"
            
            # nohup (no hang up) to run in background
            # Redirect stdout/stderr to /dev/null since worker has its own logging
            worker_cmd = (
                f"cd {deployment_dir} && "
                f"nohup {self.config.python_command} -m mapreduce.worker "
                f"{port_arg} "
                f"--log-dir {logs_dir} "
                f"> /dev/null 2>&1 &"
            )
            
            # Launch worker
            returncode, stdout, stderr = self._ssh_command(host, worker_cmd)
            
            if returncode != 0:
                if verbose:
                    print(f"  ❌ Failed to launch: {stderr}")
                results[host] = {
                    'status': 'failed',
                    'error': stderr
                }
                continue
            
            # Wait a moment for worker to start
            time.sleep(self.config.startup_delay)
            
            # Health check
            pid = self._get_worker_pid(host)
            
            # Skip port check if using auto-port (port number unknown at this point)
            if self.config.worker_port in ["auto", None]:
                port_open = True  # Assume port is OK if process is running with auto-port
            else:
                port_open = self._check_port(
                    host,
                    self.config.worker_port,
                    self.config.health_check_timeout
                )
            
            if pid and port_open:
                if verbose:
                    port_info = "auto-port" if self.config.worker_port in ["auto", None] else f"Port: {self.config.worker_port}"
                    print(f"  ✓ Worker running (PID: {pid}, {port_info})")
                results[host] = {
                    'status': 'running',
                    'pid': pid,
                    'port': self.config.worker_port,
                    'log_dir': str(logs_dir)
                }
            else:
                status_msg = []
                if not pid:
                    status_msg.append("process not found")
                if not port_open:
                    status_msg.append(f"port {self.config.worker_port} not responding")
                
                if verbose:
                    print(f"  ⚠️  Worker launched but health check failed: {', '.join(status_msg)}")
                
                results[host] = {
                    'status': 'unhealthy',
                    'pid': pid,
                    'port_open': port_open
                }
        
        # Save worker info
        self.worker_info = results
        self._save_worker_config(pool_name)
        
        # Give workers time to register ports, then update with actual ports
        healthy_count = sum(1 for info in results.values() if info['status'] == 'running')
        if healthy_count > 0:
            if verbose:
                print(f"\n⏳ Waiting for workers to register ports...")
            time.sleep(2)  # Wait for workers to register in port registry
            
            self._update_actual_ports_from_registry()
            self._save_worker_config(pool_name)  # Save again with actual ports
        
        if verbose:
            healthy = sum(1 for info in results.values() if info['status'] == 'running')
            print(f"\n✓ Workers launched: {healthy}/{len(workers)} healthy")
        
        return results
    
    def launch_monitoring_worker(
        self,
        hostname: str,
        port = "auto",
        kill_existing: bool = False,
        verbose: bool = True
    ) -> Dict:
        """
        Launch monitoring worker on specified hostname.
        
        Monitoring worker provides centralized metadata services:
        - Path resolution (glob pattern expansion on NFS)
        - Worker registry access
        - File existence validation
        
        Args:
            hostname: Hostname to launch monitoring worker on
            port: Port for monitoring worker ("auto" for auto-selection, or specific port number)
            kill_existing: Kill existing monitoring worker before launching
            verbose: Print progress messages
            
        Returns:
            Dictionary with monitoring worker info
        """
        if kill_existing:
            if verbose:
                print(f"  🔄 Killing existing monitoring worker on {hostname}...")
            # Kill by process name using SIGTERM for graceful shutdown
            kill_cmd = "pkill -TERM -f 'monitoring_worker'"
            self._ssh_command(hostname, kill_cmd)
            
            # Wait for process to cleanup (unregister from port registry)
            time.sleep(2)  # Increased from 1s to allow cleanup handlers to complete
            
            # Verify process is actually gone
            check_cmd = "pgrep -f 'mapreduce.monitoring_worker'"
            returncode, _, _ = self._ssh_command(hostname, check_cmd)
            if returncode == 0:
                # Process still running, force kill
                if verbose:
                    print(f"  ⚠️  Process didn't stop, force killing...")
                force_kill_cmd = "pkill -9 -f 'monitoring_worker'"
                self._ssh_command(hostname, force_kill_cmd)
                time.sleep(0.5)
        
        deployment_dir = Path(self.config.deployment_dir)
        logs_dir = Path(self.config.logs_dir)
        registry_path = logs_dir / "port_registry"
        
        # Ensure logs directory exists on remote NFS
        self._ensure_remote_directory(hostname, logs_dir, verbose=False)
        
        # Build monitoring worker launch command with auto-port
        if port == "auto" or port is None:
            port_arg = "--auto-port"
        else:
            port_arg = f"--port {port}"
        
        worker_cmd = (
            f"cd {deployment_dir} && "
            f"nohup {self.config.python_command} -m mapreduce.monitoring_worker "
            f"{port_arg} "
            f"--registry-path {registry_path} "
            f"--log-dir {logs_dir} "
            f"> /dev/null 2>&1 &"
        )
        
        # Launch monitoring worker
        if verbose:
            print(f"  🚀 Launching...")
        
        returncode, stdout, stderr = self._ssh_command(hostname, worker_cmd)
        
        if returncode != 0:
            if verbose:
                print(f"  ✗ Launch command failed: {stderr[:100]}")
            return {
                'hostname': hostname,
                'port': port,
                'status': 'failed',
                'error': 'SSH command failed',
                'details': stderr
            }
        
        # Wait for monitoring worker to start and register
        time.sleep(self.config.startup_delay + 1)  # Extra time for socket server and registration
        
        # Health check - verify process is running
        pid_cmd = "pgrep -f 'mapreduce.monitoring_worker'"
        returncode, stdout, stderr = self._ssh_command(hostname, pid_cmd)
        
        
        if returncode != 0 or not stdout.strip():
            if verbose:
                print(f"  ✗ Monitoring worker process not found")
            return {
                'hostname': hostname,
                'port': port,
                'status': 'failed',
                'error': 'Process not running'
            }
        
        
        pid = stdout.strip().split()[0]
        
        # If auto-port, get actual port from registry
        actual_port = port
        if port == "auto" or port is None:
            # Read port from registry
            try:
                time.sleep(0.5)  # Extra time for registration
                registry_file = registry_path
                read_cmd = f"cat {registry_file}"
                returncode, stdout, stderr = self._ssh_command(hostname, read_cmd)
                
                if returncode == 0 and stdout.strip():
                    import json
                    registry_data = json.loads(stdout)
                    # Find monitoring worker entry
                    for worker_id, info in registry_data.items():
                        if info.get('worker_type') == 'monitoring' and info.get('hostname') == hostname:
                            actual_port = info.get('port')
                            break
                    
                    if actual_port == "auto":
                        if verbose:
                            print(f"  ✗ Could not find monitoring worker port in registry")
                        return {
                            'hostname': hostname,
                            'port': None,
                            'status': 'failed',
                            'error': 'Port not found in registry',
                            'pid': pid
                        }
            except Exception as e:
                if verbose:
                    print(f"  ✗ Error reading port from registry: {e}")
                return {
                    'hostname': hostname,
                    'port': None,
                    'status': 'failed',
                    'error': f'Failed to read port: {e}',
                    'pid': pid
                }
        
        # Verify port is listening (skip if we couldn't get actual port)
        if actual_port and actual_port != "auto":
            port_open = self._check_port(hostname, actual_port, self.config.health_check_timeout)
            
            if not port_open:
                if verbose:
                    print(f"  ✗ Port {actual_port} not responding")
                return {
                    'hostname': hostname,
                    'port': actual_port,
                    'status': 'failed',
                    'error': 'Port not accessible',
                    'pid': pid
                }
        
        return {
            'hostname': hostname,
            'port': actual_port,
            'status': 'running',
            'pid': pid
        }
    
    def launch_workers_by_hostnames(
        self,
        hostnames: List[str],
        num_workers: int,
        kill_existing: bool = False,
        verbose: bool = True
    ) -> Dict[str, Dict]:
        """
        Launch workers on specified hostnames with fault tolerance.
        
        Strategy:
        1. Try launching on primary hostnames
        2. If any fail, automatically try backup hostnames
        3. Continue until num_workers are successfully launched or hostnames exhausted
        
        Args:
            hostnames: List of worker hostnames (primary + backups)
            num_workers: Desired number of workers to launch
            kill_existing: Kill existing workers before launching
            verbose: Print progress messages
            
        Returns:
            Dictionary mapping hostname to worker info
        """
        if verbose:
            print(f"\n{'='*60}")
            print(f"Launching Workers with Fault Tolerance")
            print(f"{'='*60}")
            print(f"Target: {num_workers} workers")
            print(f"Candidates: {len(hostnames)} machines (including backups)")
        
        if kill_existing:
            if verbose:
                print(f"\n🔄 Killing existing workers on all candidates...")
            self.stop_workers(hostnames, verbose=False)
            time.sleep(2)
        
        deployment_dir = Path(self.config.deployment_dir)
        logs_dir = Path(self.config.logs_dir)
        
        # Ensure logs directory exists on remote NFS
        if hostnames:
            self._ensure_remote_directory(hostnames[0], logs_dir, verbose)
        
        # Launch workers with fault tolerance
        results = self._launch_with_fault_tolerance(
            hostnames=hostnames,
            num_workers=num_workers,
            deployment_dir=deployment_dir,
            logs_dir=logs_dir,
            verbose=verbose
        )
        
        # Save worker info
        self.worker_info = results
        self._save_worker_config("dynamic")
        
        # Give workers time to register ports, then update with actual ports
        healthy_count = sum(1 for info in results.values() if info['status'] == 'running')
        if healthy_count > 0:
            if verbose:
                print(f"\n⏳ Waiting for workers to register ports...")
            time.sleep(2)  # Wait for workers to register in port registry
            
            self._update_actual_ports_from_registry()
            self._save_worker_config("dynamic")  # Save again with actual ports
        
        if verbose:
            healthy = sum(1 for info in results.values() if info['status'] == 'running')
            print(f"\n✓ Workers launched: {healthy}/{len(hostnames)} healthy")
        
        return results
    
    def stop_workers(
        self,
        workers: Optional[List[str]] = None,
        pids: Optional[Dict[str, List[int]]] = None,
        verbose: bool = True
    ) -> int:
        """
        Stop workers on remote hosts.
        
        Args:
            workers: List of worker hostnames. If None, uses last launched pool.
            pids: Optional dict mapping hostname to list of specific PIDs to stop.
                  If None, stops ALL workers on each host.
            verbose: Print progress messages
            
        Returns:
            Number of workers stopped
        """
        if workers is None:
            workers = list(self.worker_info.keys())
        
        if not workers:
            if verbose:
                print("No workers to stop")
            return 0
        
        # Normalize hostnames for SSH connectivity
        workers = [self.normalize_hostname(host) for host in workers]
        
        # Normalize hostnames in pids dict if provided
        if pids:
            normalized_pids = {}
            for host, pid_list in pids.items():
                normalized_host = self.normalize_hostname(host)
                normalized_pids[normalized_host] = pid_list
            pids = normalized_pids
        
        if verbose:
            print(f"\n{'='*60}")
            print(f"Stopping Workers")
            print(f"{'='*60}")
        
        stopped = 0
        stopped_hosts = []
        stopped_details = []  # Track details of stopped workers
        
        for host in workers:
            # Get PIDs to stop on this host
            target_pids = pids.get(host) if pids else None
            
            if target_pids:
                # Stop specific PIDs
                if verbose:
                    print(f"  Stopping {len(target_pids)} worker(s) on {host}...")
                
                for pid in target_pids:
                    # Use SIGTERM (default) to allow graceful shutdown
                    cmd = f"kill -TERM {pid}"
                    returncode, _, _ = self._ssh_command(host, cmd)
                    
                    if returncode == 0:
                        stopped += 1
                        stopped_details.append(f"{host} (PID {pid})")
                        if verbose:
                            print(f"    ✓ Stopped PID {pid}")
                    else:
                        if verbose:
                            print(f"    ✗ Failed to stop PID {pid}")
                
                # Give processes time to cleanup
                if target_pids:
                    import time
                    time.sleep(0.5)
                
                stopped_hosts.append(host)
            else:
                # Stop ALL workers on this host (both job workers and monitoring workers)
                # First get existing worker info from port registry
                try:
                    from ..port_registry import PortRegistry
                    ssh_config = {
                        'user': self.config.ssh_user,
                        'opts': self.config.ssh_opts
                    }
                    registry = PortRegistry(
                        self.config.registry_dir, 
                        is_remote=True,
                        from_scheduler=True,
                        ssh_config=ssh_config
                    )
                    registry_workers = registry.get_all_workers()
                    host_workers = [w for w in registry_workers.values() if w.get('hostname') == host]
                except Exception as e:
                    host_workers = []
                
                # Also count PIDs
                num_job_workers_before = len(self._get_worker_pids(host))
                
                if verbose:
                    print(f"  Stopping all workers on {host}...", end='')
                
                # Kill all job worker processes - match specifically 'mapreduce.worker' module
                # Use SIGTERM (default) to allow graceful shutdown and cleanup
                cmd_job = "pkill -TERM -f 'python.*mapreduce\\.worker'"
                returncode_job, _, _ = self._ssh_command(host, cmd_job)
                
                # Kill monitoring worker processes - match 'monitoring_worker'
                cmd_monitoring = "pkill -TERM -f 'monitoring_worker'"
                returncode_monitoring, _, _ = self._ssh_command(host, cmd_monitoring)
                
                # Give processes time to cleanup (unregister from port registry)
                # Sleep briefly to allow signal handlers to complete
                if returncode_job == 0 or returncode_monitoring == 0:
                    import time
                    time.sleep(0.5)  # 500ms should be enough for registry cleanup
                
                num_stopped = 0
                worker_details = []
                
                if returncode_job == 0:
                    num_stopped += num_job_workers_before if num_job_workers_before > 0 else 1
                    # Add details for job workers
                    job_workers = [w for w in host_workers if w.get('worker_type') == 'job']
                    for w in job_workers:
                        worker_details.append(f"{host}:{w.get('port')} (job)")
                    # If no registry info, use generic
                    if not job_workers and num_job_workers_before > 0:
                        for i in range(num_job_workers_before):
                            worker_details.append(f"{host} (job)")
                
                if returncode_monitoring == 0:
                    num_stopped += 1  # One monitoring worker per host
                    # Add details for monitoring workers
                    monitoring_workers = [w for w in host_workers if w.get('worker_type') == 'monitoring']
                    for w in monitoring_workers:
                        worker_details.append(f"{host}:{w.get('port')} (monitoring)")
                    # If no registry info, use generic
                    if not monitoring_workers:
                        worker_details.append(f"{host} (monitoring)")
                
                if num_stopped > 0:
                    stopped += num_stopped
                    stopped_hosts.append(host)
                    stopped_details.extend(worker_details)
                    if verbose:
                        worker_types = []
                        if returncode_job == 0:
                            worker_types.append(f"{num_job_workers_before if num_job_workers_before > 0 else 1} job")
                        if returncode_monitoring == 0:
                            worker_types.append("1 monitoring")
                        print(f" ✓ (stopped {' + '.join(worker_types)})")
                else:
                    if verbose:
                        print(" (no process found)")
        
        # Update worker config file to reflect stopped status
        if stopped > 0:
            self._update_worker_config_status(stopped_hosts, "stopped")
        
        if verbose:
            print(f"\n✓ Stopped {stopped} worker(s)")
            if stopped_details:
                print("\nStopped workers:")
                for detail in stopped_details:
                    print(f"  • {detail}")
        
        return stopped
    
    def get_worker_status(
        self,
        pool_name: Optional[str] = None
    ) -> Dict[str, Dict]:
        """
        Get status of all workers in a pool (supports multiple workers per host).
        
        Args:
            pool_name: Name of worker pool. If None, checks last launched pool.
            
        Returns:
            Dictionary mapping hostname to status info with list of workers
        """
        if pool_name:
            workers = self.config.get_worker_pool(pool_name)
        else:
            # Use in-memory worker_info if available, otherwise load from disk
            if self.worker_info:
                workers = list(self.worker_info.keys())
            else:
                workers = self.get_last_launched_workers()
                if not workers:
                    return {}
        
        if not workers:
            return {}
        
        # Load worker info from local config file (has port_actual from registry)
        local_worker_info = self._load_last_worker_config()
        
        status = {}
        for host in workers:
            pids = self._get_worker_pids(host)
            
            # Get port info from saved worker config first, then try NFS registry
            workers_on_host = []
            if pids:
                # Try to get port from saved local config (works from Mac without NFS access)
                saved_port = None
                if local_worker_info and 'info' in local_worker_info:
                    host_info = local_worker_info['info'].get(host)
                    if host_info:
                        saved_port = host_info.get('port_actual')
                        saved_pid = host_info.get('pid')
                        # Verify PID matches
                        if saved_pid in pids:
                            workers_on_host.append({
                                'pid': saved_pid,
                                'port': saved_port,
                                'status': 'running'
                            })
                            pids = [p for p in pids if p != saved_pid]  # Remove matched PID
                
                # For remaining PIDs without port info from local config, just show PIDs
                # Skip NFS registry access when running from Mac (it's slow and usually inaccessible)
                # The scheduler running on remote machines will use the NFS registry directly
                for pid in pids:
                    workers_on_host.append({'pid': pid, 'status': 'running'})
            
            if workers_on_host:
                status[host] = {
                    'workers': workers_on_host,
                    'count': len([w for w in workers_on_host if w['status'] == 'running']),
                    'status': 'running'
                }
            else:
                status[host] = {
                    'workers': [],
                    'count': 0,
                    'status': 'stopped'
                }
        
        return status
    
    def _ensure_remote_directory(self, host: str, directory: Path, verbose: bool = False):
        """Ensure directory exists on remote host via SSH."""
        mkdir_cmd = f'mkdir -p {directory}'
        returncode, _, stderr = self._ssh_command(host, mkdir_cmd)
        if returncode != 0 and verbose:
            print(f"  ⚠️  Could not create directory {directory}: {stderr}")
    
    def _launch_with_fault_tolerance(
        self,
        hostnames: List[str],
        num_workers: int,
        deployment_dir: Path,
        logs_dir: Path,
        verbose: bool
    ) -> Dict[str, Dict]:
        """
        Launch workers with automatic fallback to backup machines.
        
        Args:
            hostnames: List of candidate hostnames (primary + backups)
            num_workers: Target number of workers
            deployment_dir: Remote deployment directory
            logs_dir: Remote logs directory
            verbose: Print progress
            
        Returns:
            Dictionary of successfully launched workers
        """
        results = {}
        successful_launches = 0
        
        for idx, host in enumerate(hostnames, 1):
            # Stop once we have enough workers
            if successful_launches >= num_workers:
                if verbose:
                    remaining = len(hostnames) - idx + 1
                    print(f"\n✓ Target reached ({num_workers} workers). Skipping {remaining} backup machines.")
                break
            
            status = "PRIMARY" if idx <= num_workers else "BACKUP"
            if verbose:
                print(f"\n[{idx}/{len(hostnames)}] [{status}] Attempting {host}...")
            
            # Try to launch worker on this host
            result = self._launch_single_worker(host, deployment_dir, logs_dir, verbose)
            
            results[host] = result
            
            if result['status'] == 'running':
                successful_launches += 1
                if verbose:
                    print(f"  ✓ Success ({successful_launches}/{num_workers} workers ready)")
                
                # Stagger launches to reduce NFS registry race conditions
                # Give each worker time to register before launching next
                if successful_launches < num_workers:
                    time.sleep(0.3)
            else:
                if verbose and idx <= num_workers:
                    print(f"  ⚠️  Failed, will try next backup...")
        
        # Final summary
        if verbose:
            print(f"\n{'='*60}")
            print(f"Launch Summary")
            print(f"{'='*60}")
            print(f"Target:      {num_workers} workers")
            print(f"Successful:  {successful_launches} workers")
            print(f"Failed:      {len(results) - successful_launches} attempts")
            
            if successful_launches < num_workers:
                print(f"\n⚠️  WARNING: Only {successful_launches}/{num_workers} workers launched successfully")
            else:
                print(f"\n✓ All {num_workers} workers launched successfully")
            print(f"{'='*60}")
        
        return results
    
    def _launch_single_worker(
        self,
        host: str,
        deployment_dir: Path,
        logs_dir: Path,
        verbose: bool
    ) -> Dict:
        """
        Attempt to launch a single worker on specified host.
        
        Args:
            host: Hostname to launch worker on
            deployment_dir: Remote deployment directory
            logs_dir: Remote logs directory
            verbose: Print progress
            
        Returns:
            Dictionary with worker status and info
        """
        # Build worker launch command
        port_arg = "--auto-port" if self.config.worker_port in ["auto", None] else f"--port {self.config.worker_port}"
        
        # Redirect stdout/stderr to /dev/null since worker has its own logging
        worker_cmd = (
            f"cd {deployment_dir} && "
            f"nohup {self.config.python_command} -m mapreduce.worker "
            f"{port_arg} "
            f"--log-dir {logs_dir} "
            f"> /dev/null 2>&1 &"
        )
        
        # Try to launch
        returncode, stdout, stderr = self._ssh_command(host, worker_cmd)
        
        if returncode != 0:
            if verbose:
                print(f"  ✗ Launch command failed: {stderr[:100]}")
            return {
                'status': 'failed',
                'error': 'SSH command failed',
                'details': stderr
            }
        
        # Wait for worker to start
        time.sleep(self.config.startup_delay)
        
        # Health check
        pid = self._get_worker_pid(host)
        
        if not pid:
            if verbose:
                print(f"  ✗ Worker process not found")
            return {
                'status': 'failed',
                'error': 'Process not running'
            }
        
        # Port check (skip if auto-port)
        if self.config.worker_port in ["auto", None]:
            port_open = True
        else:
            port_open = self._check_port(
                host,
                self.config.worker_port,
                self.config.health_check_timeout
            )
            
            if not port_open:
                if verbose:
                    print(f"  ✗ Port {self.config.worker_port} not responding")
                return {
                    'status': 'failed',
                    'error': 'Port not accessible',
                    'pid': pid
                }
        
        # Success!
        # Store the port configuration (what was requested at launch)
        port_config = self.config.worker_port if self.config.worker_port not in ["auto", None] else "auto"
        
        return {
            'status': 'running',
            'pid': pid,
            'port_config': port_config,  # What was configured (e.g., "auto", 5000)
            'port_actual': None,  # Will be updated from port registry
            'log_dir': str(logs_dir)
        }
    
    def _load_last_worker_config(self) -> Optional[Dict]:
        """Load the most recent worker configuration from local file."""
        local_logs_dir = Path(self.config.local_workspace) / "logs" / "worker_configs"
        
        if not local_logs_dir.exists():
            return None
        
        # Find most recent worker config file
        worker_configs = list(local_logs_dir.glob('workers_*.json'))
        if not worker_configs:
            return None
        
        # Get most recently modified config
        latest_config = max(worker_configs, key=lambda p: p.stat().st_mtime)
        
        try:
            with open(latest_config, 'r') as f:
                return json.load(f)
        except (json.JSONDecodeError, IOError):
            return None
    
    def _save_worker_config(self, pool_name: str):
        """Save worker configuration to local file (not remote NFS)."""
        # Save to local logs directory, not remote NFS
        local_logs_dir = Path(self.config.local_workspace) / "logs" / "worker_configs"
        local_logs_dir.mkdir(parents=True, exist_ok=True)
        
        config_file = local_logs_dir / f"workers_{pool_name}.json"
        
        worker_config = {
            'pool': pool_name,
            'port_config': self.config.worker_port,  # Deployment configuration
            'workers': list(self.worker_info.keys()),
            'info': self.worker_info,
            'note': 'port_actual is updated from NFS port_registry after worker startup'
        }
        
        with open(config_file, 'w') as f:
            json.dump(worker_config, f, indent=2)
    
    def _update_actual_ports_from_registry(self):
        """
        Query the NFS port registry and update worker_configs with actual ports.
        
        This should be called after workers have had time to register their ports.
        The port registry is on NFS and is the source of truth for runtime ports.
        
        Since we're running locally, we fetch the registry via SSH from a worker host.
        """
        try:
            # Find a running worker host to query the registry from
            running_hosts = [h for h, info in self.worker_info.items() 
                           if info.get('status') == 'running']
            
            if not running_hosts:
                return
            
            # Use first running host to read the NFS registry
            query_host = running_hosts[0]
            registry_file = Path(self.config.logs_dir) / "port_registry" / "worker_ports.json"
            
            # Read registry file via SSH
            cmd = f"cat {registry_file}"
            returncode, stdout, _ = self._ssh_command(query_host, cmd)
            
            if returncode == 0 and stdout.strip():
                import json
                registry_data = json.loads(stdout)
                
                # Normalize hostnames for matching
                def normalize_hostname(hostname):
                    """Extract short hostname (tp-1a201-22.enst.fr → tp-1a201-22)"""
                    return hostname.split('.')[0] if '.' in hostname else hostname
                
                # Update worker_info with actual ports
                for host in self.worker_info.keys():
                    if self.worker_info[host].get('status') == 'running':
                        short_host = normalize_hostname(host)
                        
                        # Find matching workers in registry
                        matching_workers = []
                        for worker_id, info in registry_data.items():
                            if normalize_hostname(info.get('hostname', '')) == short_host:
                                matching_workers.append(info)
                        
                        if matching_workers:
                            # Use the most recently registered worker
                            latest_worker = max(matching_workers, 
                                              key=lambda w: w.get('registered_at', 0))
                            actual_port = latest_worker.get('port')
                            
                            if actual_port:
                                self.worker_info[host]['port_actual'] = actual_port
            
        except Exception as e:
            # Non-critical - port registry might not be accessible yet
            # Could be: registry not accessible, NFS mount issue, worker not registered yet
            pass
    
    def _update_worker_config_status(self, hosts: List[str], new_status: str):
        """
        Update worker status in the saved config file.
        
        Args:
            hosts: List of hostnames to update
            new_status: New status (e.g., "stopped")
        """
        local_logs_dir = Path(self.config.local_workspace) / "logs" / "worker_configs"
        
        if not local_logs_dir.exists():
            return
        
        # Find most recent worker config file
        worker_configs = list(local_logs_dir.glob('workers_*.json'))
        if not worker_configs:
            return
        
        # Get most recently modified config
        latest_config = max(worker_configs, key=lambda p: p.stat().st_mtime)
        
        try:
            # Read current config
            with open(latest_config, 'r') as f:
                config = json.load(f)
            
            # Update status for stopped hosts
            if 'info' in config:
                for host in hosts:
                    # Try exact match first, then try with/without FQDN
                    host_variants = [host]
                    if '.' in host:
                        host_variants.append(host.split('.')[0])  # Add short name
                    else:
                        # Add FQDN variant if it exists in config
                        for config_host in config['info'].keys():
                            if config_host.startswith(host + '.'):
                                host_variants.append(config_host)
                    
                    for host_variant in host_variants:
                        if host_variant in config['info']:
                            config['info'][host_variant]['status'] = new_status
                            if new_status == 'stopped':
                                # Remove PID for stopped workers
                                config['info'][host_variant].pop('pid', None)
                                # Remove port since it's no longer valid
                                config['info'][host_variant].pop('port_actual', None)
                                # Add stopped timestamp
                                import datetime
                                config['info'][host_variant]['stopped_at'] = datetime.datetime.now().isoformat()
            
            # Check if all workers are stopped
            all_stopped = all(
                info.get('status') == 'stopped' 
                for info in config.get('info', {}).values()
            )
            
            if all_stopped:
                # Add metadata about when all workers were stopped
                import datetime
                config['all_stopped_at'] = datetime.datetime.now().isoformat()
            
            # Write updated config
            with open(latest_config, 'w') as f:
                json.dump(config, f, indent=2)
        except Exception as e:
            # Silently ignore errors (don't break stop command)
            pass
                
        except (json.JSONDecodeError, IOError):
            # Silently ignore errors - config update is non-critical
            pass
    
    def launch_workers_with_retry(
        self,
        pool_name: str,
        expected_count: int,
        max_retries: int = 2,
        kill_existing: bool = False,
        verbose: bool = True
    ) -> Dict[str, Dict]:
        """
        Launch workers with retry logic to ensure expected count is reached.
        
        Args:
            pool_name: Name of worker pool to launch
            expected_count: Expected number of workers
            max_retries: Maximum retry attempts
            kill_existing: Kill existing workers before launching
            verbose: Print progress messages
            
        Returns:
            Dictionary mapping hostname to worker info
        """
        for attempt in range(max_retries + 1):
            if attempt > 0 and verbose:
                print(f"\\n🔄 Retry {attempt}/{max_retries}: Attempting to launch remaining workers...")
            
            # Launch workers
            results = self.launch_workers(
                pool_name=pool_name,
                kill_existing=(kill_existing and attempt == 0),  # Only kill on first attempt
                verbose=verbose
            )
            
            # Count successful launches
            healthy_count = sum(1 for info in results.values() if info['status'] == 'running')
            
            if healthy_count >= expected_count:
                if verbose and attempt > 0:
                    print(f"\\n✓ Successfully launched {healthy_count}/{expected_count} workers after {attempt} retries")
                return results
            
            # If not enough workers and we have retries left, classify errors and retry appropriately
            if attempt < max_retries:
                failed_hosts = []
                code_error_hosts = []
                
                for host, info in results.items():
                    if info['status'] != 'running':
                        error_type = self._classify_error(
                            info.get('error', ''),
                            info.get('details', '')
                        )
                        
                        if error_type == 'code':
                            code_error_hosts.append(host)
                            # Cleanup failed worker on code error
                            if verbose:
                                print(f"   🧹 Code error on {host}, cleaning up...")
                            self.stop_workers([host], verbose=False)
                        else:
                            # Connection or unknown error - can retry
                            failed_hosts.append(host)
                
                if verbose:
                    print(f"\\n⚠️  Only {healthy_count}/{expected_count} workers running")
                    if failed_hosts:
                        print(f"   Retryable (connection issues): {', '.join(failed_hosts)}")
                    if code_error_hosts:
                        print(f"   ✗ Non-retryable (code errors): {', '.join(code_error_hosts)}")
                
                if not failed_hosts:
                    # No hosts to retry
                    if verbose:
                        print(f"   No retryable hosts remaining")
                    break
                
                time.sleep(2)  # Brief pause before retry
        
        if verbose:
            print(f"\\n⚠️  Could not launch all requested workers after {max_retries} retries")
            print(f"   Healthy: {healthy_count}/{expected_count}")
        
        return results
    
    def launch_workers_by_hostnames_with_retry(
        self,
        hostnames: List[str],
        num_workers: int,
        max_retries: int = 2,
        kill_existing: bool = False,
        verbose: bool = True,
        discovery = None
    ) -> Dict[str, Dict]:
        """
        Launch workers by hostnames with retry logic to ensure expected count is reached.
        
        If discovery object is provided, fetches fresh candidates on retry instead of
        retrying the same failed machines.
        
        Args:
            hostnames: List of worker hostnames to use (initial candidates)
            num_workers: Number of workers to launch
            max_retries: Maximum retry attempts
            kill_existing: Kill existing workers before launching
            verbose: Print progress messages
            discovery: Optional WorkerDiscovery object for fetching fresh candidates on retry
            
        Returns:
            Dictionary mapping hostname to worker info
        """
        current_hostnames = hostnames
        all_results = {}  # Track all attempts across retries
        
        for attempt in range(max_retries + 1):
            if attempt > 0 and verbose:
                print(f"\\n🔄 Retry {attempt}/{max_retries}: Attempting to launch remaining workers...")
            
            # Launch workers
            results = self.launch_workers_by_hostnames(
                hostnames=current_hostnames,
                num_workers=num_workers,
                kill_existing=(kill_existing and attempt == 0),  # Only kill on first attempt
                verbose=verbose
            )
            
            # Merge results with previous attempts
            all_results.update(results)
            
            # Count successful launches across all attempts
            healthy_count = sum(1 for info in all_results.values() if info['status'] == 'running')
            
            if healthy_count >= num_workers:
                if verbose and attempt > 0:
                    print(f"\\n✓ Successfully launched {healthy_count}/{num_workers} workers after {attempt} retries")
                return all_results
            
            # If not enough workers and we have retries left, classify errors and get fresh candidates
            if attempt < max_retries:
                failed_hosts = []
                code_error_hosts = []
                
                for host, info in results.items():
                    if info['status'] != 'running':
                        error_type = self._classify_error(
                            info.get('error', ''),
                            info.get('details', '')
                        )
                        
                        if error_type == 'code':
                            code_error_hosts.append(host)
                            # Cleanup failed worker on code error
                            if verbose:
                                print(f"   🧹 Code error on {host}, cleaning up...")
                            self.stop_workers([host], verbose=False)
                        else:
                            # Connection or unknown error - can retry
                            failed_hosts.append(host)
                
                if verbose:
                    print(f"\\n⚠️  Only {healthy_count}/{num_workers} workers running after attempt {attempt + 1}")
                    if failed_hosts:
                        print(f"   Retryable (connection issues): {', '.join(failed_hosts)}")
                    if code_error_hosts:
                        print(f"   ✗ Non-retryable (code errors): {', '.join(code_error_hosts)}")
                
                if not failed_hosts and not discovery:
                    # No hosts to retry and no discovery for fresh candidates
                    if verbose:
                        print(f"   No retryable hosts remaining")
                    break
                
                # Try to get fresh candidates if discovery is available
                if discovery is not None:
                    try:
                        # Calculate how many more workers we need
                        workers_needed = num_workers - healthy_count
                        
                        if verbose:
                            print(f"\\n🔍 Fetching {workers_needed} fresh candidate(s) from available machines...")
                        
                        # Fetch fresh candidates, excluding already tried hosts
                        tried_hosts = set(all_results.keys())
                        fresh_candidates, _ = discovery.get_workers(
                            num_workers=workers_needed,
                            prefer_no_sessions=True,
                            verbose=verbose
                        )
                        
                        # Filter out already tried hosts
                        new_hostnames = [h for h in fresh_candidates if h not in tried_hosts]
                        
                        if new_hostnames:
                            current_hostnames = new_hostnames
                            if verbose:
                                print(f"   ✓ Found {len(new_hostnames)} new candidate(s)")
                        else:
                            if verbose:
                                print(f"   ⚠️  No new candidates available, retrying failed hosts")
                            current_hostnames = failed_hosts
                    except Exception as e:
                        if verbose:
                            print(f"   ⚠️  Could not fetch fresh candidates: {e}")
                            print(f"   Retrying failed hosts instead")
                        current_hostnames = failed_hosts
                else:
                    # No discovery available, retry same hosts
                    current_hostnames = failed_hosts
                
                time.sleep(2)  # Brief pause before retry
        
        if verbose:
            print(f"\\n⚠️  Could not launch all requested workers after {max_retries} retries")
            print(f"   Healthy: {healthy_count}/{num_workers}")
        
        return all_results
    
    def get_last_launched_workers(self) -> Optional[List[str]]:
        """Get list of workers from last launch (pool or dynamic)."""
        # Read from local logs directory, not remote NFS
        local_logs_dir = Path(self.config.local_workspace) / "logs" / "worker_configs"
        
        if not local_logs_dir.exists():
            return None
        
        # Find most recent worker config file
        worker_configs = list(local_logs_dir.glob('workers_*.json'))
        if not worker_configs:
            return None
        
        # Get most recently modified config
        latest_config = max(worker_configs, key=lambda p: p.stat().st_mtime)
        
        try:
            with open(latest_config, 'r') as f:
                config = json.load(f)
                return config.get('workers', [])
        except (json.JSONDecodeError, IOError):
            return None
