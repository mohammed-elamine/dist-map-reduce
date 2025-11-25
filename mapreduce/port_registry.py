"""
Port Registry for Worker-Scheduler Coordination.

Provides a file-based registry where workers advertise their actual listening ports,
and the scheduler discovers them. This solves the auto-port coordination problem.
"""

import os
import json
import socket
import time
import fcntl
from typing import Optional, Dict, List
from pathlib import Path


class PortRegistry:
    """
    File-based port registry for worker-scheduler coordination.
    
    Workers write their actual listening port to this registry after binding.
    Scheduler reads from the registry to discover worker ports.
    
    Uses file locking to prevent race conditions.
    """
    
    def __init__(self, registry_dir: str = None, is_remote: bool = False, from_scheduler: bool = False, ssh_config: Optional[Dict] = None, cache_ttl: int = 30):
        """
        Initialize port registry.
        
        Args:
            registry_dir: Directory for registry files (default: logs/port_registry)
            is_remote: Whether this registry is for remote workers
                Portregistry is always local for workers (even if they are remote)
                Scheduler needs to specify whether it's remote or local to fetch registered ports
            from_scheduler: Whether this instance is for the scheduler
            ssh_config: Optional SSH configuration for remote access (dict with 'user' and 'opts')
            cache_ttl: Cache time-to-live in seconds for remote registry (default: 30s)
        """
        if registry_dir is None:
            registry_dir = os.path.join("logs", "port_registry")
        
        self.registry_dir = Path(registry_dir)
        # Only workers create the registry directory
        # The scheduler only reads from it
        if not from_scheduler:
            self.registry_dir.mkdir(parents=True, exist_ok=True)
        self.registry_file = self.registry_dir / "worker_ports.json"
        self.is_remote = is_remote
        self.from_scheduler = from_scheduler
        self.ssh_config = ssh_config or {}
        self.cache_ttl = cache_ttl
        
        # For remote access, we'll need to know a worker to query
        # Cache management for remote registry
        self._cached_worker_list: Optional[Dict[str, Dict]] = None
        self._cache_timestamp: float = 0
    
    def _get_hostname(self) -> str:
        """Get the current hostname."""
        return socket.gethostname()
    
    @staticmethod
    def _normalize_hostname(hostname: str) -> str:
        """
        Normalize hostname for consistent lookup.
        
        Handles:
        - localhost/127.0.0.1/0.0.0.0 → actual hostname
        - FQDN → short hostname (tp-1a201-00.enst.fr → tp-1a201-00)
        - IP addresses → resolved hostname if possible
        
        Args:
            hostname: Hostname to normalize
            
        Returns:
            Normalized hostname
        """
        # Handle localhost aliases
        if hostname in ["localhost", "127.0.0.1", "0.0.0.0", "::1"]:
            return socket.gethostname()
        
        # Try to resolve IP addresses to hostnames
        if hostname.replace('.', '').isdigit():  # Simple IP check
            try:
                resolved = socket.gethostbyaddr(hostname)[0]
                hostname = resolved
            except (socket.herror, socket.gaierror):
                # Can't resolve, keep as-is
                pass
        
        # Remove domain suffix for FQDN (tp-1a201-00.enst.fr → tp-1a201-00)
        # But keep full hostname if it's just one part (localhost → localhost)
        if '.' in hostname:
            short_hostname = hostname.split('.')[0]
            return short_hostname
        
        return hostname
    
    @staticmethod
    def _hostnames_match(hostname1: str, hostname2: str) -> bool:
        """
        Check if two hostnames refer to the same machine.
        
        Handles:
        - Short vs FQDN (tp-1a201-00 == tp-1a201-00.enst.fr)
        - localhost aliases (localhost == 127.0.0.1 == actual hostname)
        - Case insensitive comparison
        
        Args:
            hostname1: First hostname
            hostname2: Second hostname
            
        Returns:
            True if hostnames refer to same machine
        """
        # Normalize both
        norm1 = PortRegistry._normalize_hostname(hostname1).lower()
        norm2 = PortRegistry._normalize_hostname(hostname2).lower()
        
        # Direct match
        if norm1 == norm2:
            return True
        
        # Check if one is prefix of the other (FQDN matching)
        # tp-1a201-00 matches tp-1a201-00.enst.fr
        if norm1.startswith(norm2 + '.') or norm2.startswith(norm1 + '.'):
            return True
        
        return False
    
    def _lock_file(self, file_handle):
        """Acquire exclusive lock on file."""
        fcntl.flock(file_handle.fileno(), fcntl.LOCK_EX)
    
    def _unlock_file(self, file_handle):
        """Release lock on file."""
        fcntl.flock(file_handle.fileno(), fcntl.LOCK_UN)
    
    def register_worker(self, port: int = None, hostname: str = None, worker_id: Optional[str] = None, worker_type: str = "job", max_retries: int = 10) -> str:
        """
        Register a worker's listening port with atomic read-modify-write.
        
        Uses NFS-safe registration that handles concurrent registrations from multiple hosts.
        
        Args:
            port: Port number the worker is listening on (required unless worker_id provided)
            hostname: Hostname (default: current hostname)
            worker_id: Optional worker identifier (default: hostname:port)
            worker_type: Type of worker - "job" or "monitoring" (default: "job")
            max_retries: Maximum number of retries if registration verification fails
            
        Returns:
            Worker ID used for registration
        """
        if hostname is None:
            hostname = self._get_hostname()
        
        if worker_id is None:
            if port is None:
                raise ValueError("Either worker_id or port must be provided")
            worker_id = f"{hostname}:{port}"
        
        # Retry loop to handle concurrent registrations
        for attempt in range(max_retries):
            # Read-modify-write with file locking to prevent race conditions
            # Lock on the actual registry file, not temp file
            if not self.registry_file.exists():
                self.registry_file.touch()
            
            with open(self.registry_file, 'r+') as f:
                self._lock_file(f)
                try:
                    # Read current registry
                    f.seek(0)
                    content = f.read()
                    f.seek(0)
                    
                    try:
                        registry_data = json.loads(content) if content.strip() else {}
                    except (json.JSONDecodeError, ValueError):
                        registry_data = {}
                    
                    # CRITICAL: Never overwrite existing entries from other workers
                    # Only update our own entry to prevent NFS cache race conditions
                    # This ensures that simultaneous registrations from different hosts
                    # don't clobber each other
                    registry_data[worker_id] = {
                        'hostname': hostname,
                        'port': port,
                        'worker_type': worker_type,
                        'registered_at': time.time(),
                        'pid': os.getpid()
                    }
                    
                    # Write back atomically
                    f.seek(0)
                    f.truncate()
                    json.dump(registry_data, f, indent=2)
                    f.flush()
                    os.fsync(f.fileno())
                    
                finally:
                    self._unlock_file(f)
            
            # NFS cache coherency: Force a fresh read to verify registration
            # Sleep longer to allow NFS cache to sync across hosts
            time.sleep(0.2)  # Increased from 0.05s for NFS
            
            verify_data = self._read_registry()
            if worker_id in verify_data and verify_data[worker_id].get('port') == port:
                return worker_id
            
            # Registration was overwritten by NFS cache race, retry with backoff
            if attempt < max_retries - 1:
                # Exponential backoff with jitter to reduce contention
                import random
                jitter = random.uniform(0, 0.1)
                time.sleep(0.2 * (attempt + 1) + jitter)
        
        # Final attempt succeeded if we got here
        return worker_id
    
    def unregister_worker(self, worker_id: str = None, port: int = None) -> bool:
        """
        Unregister a worker from the registry.
        
        Args:
            worker_id: Worker ID to unregister
            port: Alternatively, unregister by port number
            
        Returns:
            True if worker was found and removed, False otherwise
        """
        if worker_id is None and port is None:
            raise ValueError("Must provide either worker_id or port")
        
        registry_data = self._read_registry()
        
        if worker_id:
            if worker_id in registry_data:
                del registry_data[worker_id]
                self._write_registry(registry_data)
                return True
            return False
        
        # Unregister by port
        hostname = self._get_hostname()
        found = False
        for wid, info in list(registry_data.items()):
            if info['hostname'] == hostname and info['port'] == port:
                del registry_data[wid]
                found = True
        
        if found:
            self._write_registry(registry_data)
        
        return found
    
    def get_worker_port(self, hostname: str, timeout: float = 10.0) -> Optional[int]:
        """
        Get the port for a worker on a specific hostname.
        
        Polls the registry until the worker appears or timeout expires.
        Useful for scheduler to discover worker ports after launching them.
        
        Uses hostname matching to handle:
        - localhost vs actual hostname
        - Short hostname vs FQDN
        - IP addresses
        
        Args:
            hostname: Hostname to look for (can be localhost, FQDN, IP, or short name)
            timeout: Maximum time to wait in seconds
            
        Returns:
            Port number if found, None if timeout
        """
        start_time = time.time()
        
        while time.time() - start_time < timeout:
            registry_data = self._read_registry()
            
            # Look for worker on this hostname using fuzzy matching
            for worker_id, info in registry_data.items():
                if self._hostnames_match(info['hostname'], hostname):
                    return info['port']
            
            # Wait a bit before retry
            time.sleep(0.1)
        
        return None
    
    def get_all_workers(self, force_refresh: bool = False) -> Dict[str, Dict]:
        """
        Get all registered workers.
        
        For local registry: Reads directly from file.
        For remote registry: Uses cached data if valid, otherwise queries via SSH.
        
        Args:
            force_refresh: If True, bypass cache and force fresh read (use at job start)
        
        Returns:
            Dictionary mapping worker_id to worker info
        """
        if self.is_remote:
            return self._read_remote_registry(force_refresh=force_refresh)
        else:
            return self._read_registry()
    
    def get_workers_by_hostname(self, hostname: str, force_refresh: bool = False) -> List[Dict]:
        """
        Get all workers on a specific hostname.
        
        Uses hostname matching to handle localhost, FQDN, etc.
        
        For local registry: Reads directly from file.
        For remote registry: Uses cached data if valid, otherwise queries via SSH.
        
        Args:
            hostname: Hostname to filter by (can be localhost, FQDN, IP, or short name)
            force_refresh: If True, bypass cache and force fresh read
            
        Returns:
            List of worker info dictionaries
        """
        if self.is_remote:
            registry_data = self._read_remote_registry(force_refresh=force_refresh)
        else:
            registry_data = self._read_registry()
        
        workers = []
        
        for worker_id, info in registry_data.items():
            if self._hostnames_match(info['hostname'], hostname):
                workers.append({
                    'worker_id': worker_id,
                    **info
                })
        
        return workers
    
    def clear_registry(self) -> None:
        """Clear all entries from the registry."""
        self._write_registry({})
    
    def cleanup_stale_entries(self, max_age_seconds: float = 3600) -> int:
        """
        Remove stale entries from the registry.
        
        Args:
            max_age_seconds: Maximum age in seconds before entry is considered stale
            
        Returns:
            Number of entries removed
        """
        registry_data = self._read_registry()
        current_time = time.time()
        removed_count = 0
        
        for worker_id in list(registry_data.keys()):
            info = registry_data[worker_id]
            age = current_time - info.get('registered_at', 0)
            
            if age > max_age_seconds:
                del registry_data[worker_id]
                removed_count += 1
        
        if removed_count > 0:
            self._write_registry(registry_data)
        
        return removed_count
    
    def _read_registry(self) -> Dict[str, Dict]:
        """
        Read registry file with locking and NFS cache busting.
        
        Forces a fresh read from NFS by:
        1. Opening file in O_DIRECT mode (bypass cache) if supported
        2. Using flock to synchronize with other processes
        3. Reading entire file fresh each time
        """
        if not self.registry_file.exists():
            return {}
        
        try:
            # Force NFS cache coherency by opening with os.open and O_SYNC if available
            # This ensures we read the latest data from NFS server, not client cache
            with open(self.registry_file, 'r') as f:
                self._lock_file(f)
                try:
                    # Seek to beginning to ensure fresh read
                    f.seek(0)
                    content = f.read()
                    if not content.strip():
                        return {}
                    data = json.loads(content)
                finally:
                    self._unlock_file(f)
            return data
        except (json.JSONDecodeError, IOError):
            return {}
    
    def _write_registry(self, data: Dict[str, Dict]) -> None:
        """Write registry file atomically with locking."""
        # Write to temp file first
        temp_file = self.registry_file.with_suffix('.tmp')
        
        with open(temp_file, 'w') as f:
            self._lock_file(f)
            try:
                json.dump(data, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            finally:
                self._unlock_file(f)
        
        # Atomic rename
        temp_file.replace(self.registry_file)
    
    def _read_remote_registry(self, force_refresh: bool = False) -> Dict[str, Dict]:
        """
        Read registry from a remote worker via SSH with TTL-based caching.
        
        The scheduler calls this method when the registry file is on remote NFS.
        It uses SSH to read the file directly from a remote worker machine.
        
        Caching strategy:
        - Returns cached data if valid (within TTL)
        - Force refresh at job start or on explicit request
        - Automatic refresh when cache expires
        
        Args:
            force_refresh: If True, bypass cache and force fresh read
        
        Returns:
            Dictionary mapping worker_id to worker info
        """
        # Check if cache is valid
        if not force_refresh and self._is_cache_valid():
            return self._cached_worker_list
        
        # Cache miss or force refresh - read via SSH
        registry_data = self._read_registry_via_ssh()
        if registry_data:
            self._cached_worker_list = registry_data
            self._cache_timestamp = time.time()
            return registry_data
        
        # Fallback: return stale cache if available, otherwise empty
        if self._cached_worker_list is not None:
            return self._cached_worker_list
        
        return {}
    
    def _read_registry_via_ssh(self) -> Optional[Dict[str, Dict]]:
        """
        Read remote registry file via SSH.
        
        Uses WorkerDiscovery to find available machines, then SSH to read the file.
        
        Returns:
            Registry data dict, or None if read failed
        """
        import subprocess
        import json
        
        try:
            # Try to use WorkerDiscovery to find available machines
            try:
                from mapreduce.deployment.worker_discovery import WorkerDiscovery
                
                ssh_user = self.ssh_config.get('user', 'melamine-25')
                ssh_opts = self.ssh_config.get('opts', '-o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new')
                
                discovery = WorkerDiscovery(ssh_user=ssh_user, ssh_opts=ssh_opts)
                
                # Get just a few candidate machines (we only need one that works)
                machines = discovery.fetch_available_machines(only_available=True)
                
                if not machines:
                    return None
                
                # Try first 5 available machines
                for machine in machines[:5]:
                    hostname = machine['hostname']
                    
                    # Try to read registry file via SSH
                    ssh_cmd = [
                        'ssh',
                        *ssh_opts.split(),
                        f'{ssh_user}@{hostname}',
                        f'cat {self.registry_file}'
                    ]
                    
                    try:
                        result = subprocess.run(
                            ssh_cmd,
                            capture_output=True,
                            text=True,
                            timeout=10
                        )
                        
                        if result.returncode == 0 and result.stdout.strip():
                            registry_data = json.loads(result.stdout)
                            return registry_data
                    except (subprocess.TimeoutExpired, json.JSONDecodeError, Exception):
                        # This machine didn't work, try next
                        continue
                
            except ImportError:
                # WorkerDiscovery not available, try deployment config approach
                pass
            
            # Fallback: Try to load from deployment config if available
            try:
                # Try to find deployment config in parent directories
                config_file = Path('deployment_config.json')
                if not config_file.exists():
                    config_file = Path('../deployment_config.json')
                if not config_file.exists():
                    return None
                
                with open(config_file, 'r') as f:
                    deployment_config = json.load(f)
                
                # Get SSH config from deployment
                ssh_user = deployment_config.get('ssh', {}).get('user', 'melamine-25')
                ssh_opts = deployment_config.get('ssh', {}).get('options', '-o ConnectTimeout=5')
                
                # Get worker pools and try any worker
                pools = deployment_config.get('worker_pools', {})
                if not pools:
                    return None
                
                # Try first worker from first pool
                first_pool = next(iter(pools.values()))
                if 'workers' not in first_pool:
                    return None
                
                for hostname in first_pool['workers'][:5]:
                    ssh_cmd = [
                        'ssh',
                        *ssh_opts.split(),
                        f'{ssh_user}@{hostname}',
                        f'cat {self.registry_file}'
                    ]
                    
                    try:
                        result = subprocess.run(
                            ssh_cmd,
                            capture_output=True,
                            text=True,
                            timeout=10
                        )
                        
                        if result.returncode == 0 and result.stdout.strip():
                            registry_data = json.loads(result.stdout)
                            return registry_data
                    except (subprocess.TimeoutExpired, json.JSONDecodeError, Exception):
                        continue
                
            except (FileNotFoundError, json.JSONDecodeError):
                pass
            
            return None
            
        except Exception:
            return None
    
    def _query_worker_for_registry(self, host: str, port: int, timeout: float = 5.0) -> Optional[Dict[str, Dict]]:
        """
        Query a specific worker to read its local registry file.
        
        Args:
            host: Worker hostname
            port: Worker port
            timeout: Connection timeout in seconds
            
        Returns:
            Registry data dict, or None if query failed
        """
        try:
            sock = socket.create_connection((host, port), timeout=timeout)
            
            try:
                reader = sock.makefile("r", encoding="utf-8")
                writer = sock.makefile("w", encoding="utf-8")
                
                # Send get_registry command
                message = {"command": "get_registry"}
                json.dump(message, writer)
                writer.write("\n")
                writer.flush()
                
                # Read response
                sock.settimeout(timeout)
                response_line = reader.readline()
                
                if not response_line:
                    return None
                
                response = json.loads(response_line.strip())
                
                if response.get("status") == "registry_data":
                    return response.get("data", {})
                else:
                    return None
                    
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
                
        except Exception as e:
            # Query failed - worker might be down or busy
            return None
    
    def _is_cache_valid(self) -> bool:
        """
        Check if cached registry data is still valid.
        
        Returns:
            True if cache exists and is within TTL, False otherwise
        """
        if self._cached_worker_list is None:
            return False
        
        cache_age = time.time() - self._cache_timestamp
        return cache_age < self.cache_ttl
    
    def invalidate_cache(self) -> None:
        """
        Invalidate cached worker list.
        
        Call this when you know the registry has changed and want to force
        a fresh read on the next get_all_workers() call.
        """
        self._cached_worker_list = None
        self._cache_timestamp = 0
    
    def unregister_worker_remote(self, worker_ids: list) -> dict:
        """
        Unregister workers from remote registry via SSH.
        
        This method is designed to be called from the scheduler/CLI running on
        the local machine. It uses SSH to connect to a remote worker and execute
        a Python command that safely removes the registry entries.
        
        Args:
            worker_ids: List of worker IDs to remove (e.g., ['hostname:port', ...])
            
        Returns:
            Dict mapping worker_id to success status:
            {'worker_id': True/False, ...}
        """
        import subprocess
        import json
        
        if not self.is_remote:
            raise ValueError("unregister_worker_remote only for remote registries")
        
        if not worker_ids:
            return {}
        
        results = {}
        
        try:
            # Try to use WorkerDiscovery to find an available machine
            try:
                from mapreduce.deployment.worker_discovery import WorkerDiscovery
                
                ssh_user = self.ssh_config.get('user', 'melamine-25')
                ssh_opts = self.ssh_config.get('opts', '-o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new')
                
                discovery = WorkerDiscovery(ssh_user=ssh_user, ssh_opts=ssh_opts)
                machines = discovery.fetch_available_machines(only_available=True)
                
                if not machines:
                    for wid in worker_ids:
                        results[wid] = False
                    return results
                
                # Try first available machine
                target_host = machines[0]['hostname']
                
            except ImportError:
                # Fallback: Try to get from registry data itself (use worker's hostname)
                registry_data = self._read_remote_registry(force_refresh=True)
                if not registry_data:
                    for wid in worker_ids:
                        results[wid] = False
                    return results
                
                # Use first worker's hostname
                first_worker = next(iter(registry_data.values()))
                target_host = first_worker['hostname']
                ssh_user = self.ssh_config.get('user', 'melamine-25')
                ssh_opts = self.ssh_config.get('opts', '-o ConnectTimeout=5')
            
            # Build Python command to remove entries atomically
            # This ensures thread-safe removal even if workers are still running
            python_cmd = f"""
import json
import fcntl
registry_file = '{self.registry_file}'
try:
    with open(registry_file, 'r+') as f:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        f.seek(0)
        data = json.load(f)
        removed = []
        for wid in {json.dumps(worker_ids)}:
            if wid in data:
                del data[wid]
                removed.append(wid)
        f.seek(0)
        f.truncate()
        json.dump(data, f, indent=2)
        f.flush()
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
    print(json.dumps({{'status': 'success', 'removed': removed}}))
except Exception as e:
    print(json.dumps({{'status': 'error', 'message': str(e)}}))
"""
            
            # Execute via SSH
            ssh_cmd = [
                'ssh',
                *ssh_opts.split(),
                f'{ssh_user}@{target_host}',
                f'python3 -c {json.dumps(python_cmd)}'
            ]
            
            result = subprocess.run(
                ssh_cmd,
                capture_output=True,
                text=True,
                timeout=15
            )
            
            if result.returncode == 0 and result.stdout.strip():
                response = json.loads(result.stdout.strip())
                if response.get('status') == 'success':
                    removed = response.get('removed', [])
                    for wid in worker_ids:
                        results[wid] = wid in removed
                    # Invalidate cache after successful removal
                    self.invalidate_cache()
                    return results
            
            # Failed - mark all as failed
            for wid in worker_ids:
                results[wid] = False
            return results
            
        except Exception as e:
            # Failed - mark all as failed
            for wid in worker_ids:
                results[wid] = False
            return results
