"""
Log Manager - Unified interface for local and remote log operations.

Provides a consistent API for:
- Listing experiments
- Viewing experiment status and logs
- Cleaning logs (local or remote via SSH)
"""

import os
import json
import shutil
import subprocess
from typing import List, Dict, Optional, Tuple
from datetime import datetime, timedelta
from pathlib import Path


class LogLocation:
    """Base class for log location handlers."""
    
    def exists(self, path: str) -> bool:
        raise NotImplementedError
    
    def listdir(self, path: str) -> List[str]:
        raise NotImplementedError
    
    def read_file(self, path: str) -> str:
        raise NotImplementedError
    
    def remove_directory(self, path: str):
        raise NotImplementedError
    
    def remove_file(self, path: str):
        raise NotImplementedError


class LocalLogLocation(LogLocation):
    """Handler for local filesystem operations."""
    
    def exists(self, path: str) -> bool:
        return os.path.exists(path)
    
    def listdir(self, path: str) -> List[str]:
        if not os.path.exists(path):
            return []
        return os.listdir(path)
    
    def read_file(self, path: str) -> str:
        with open(path, 'r') as f:
            return f.read()
    
    def remove_directory(self, path: str):
        if os.path.exists(path):
            shutil.rmtree(path)
    
    def remove_file(self, path: str):
        if os.path.exists(path):
            os.remove(path)


class RemoteLogLocation(LogLocation):
    """Handler for remote filesystem operations via SSH."""
    
    def __init__(self, ssh_host: str, ssh_user: Optional[str] = None):
        self.ssh_host = ssh_host
        self.ssh_user = ssh_user
        self.ssh_target = f"{ssh_user}@{ssh_host}" if ssh_user else ssh_host
    
    def _run_ssh_command(self, command: str) -> Tuple[int, str, str]:
        """Run SSH command and return (returncode, stdout, stderr)."""
        ssh_cmd = ["ssh", self.ssh_target, command]
        result = subprocess.run(ssh_cmd, capture_output=True, text=True)
        return result.returncode, result.stdout, result.stderr
    
    def exists(self, path: str) -> bool:
        returncode, _, _ = self._run_ssh_command(f"test -e '{path}' && echo 'exists' || echo 'not_exists'")
        return returncode == 0
    
    def listdir(self, path: str) -> List[str]:
        returncode, stdout, _ = self._run_ssh_command(f"ls -1 '{path}' 2>/dev/null || true")
        if returncode != 0 or not stdout.strip():
            return []
        return [line.strip() for line in stdout.strip().split('\n') if line.strip()]
    
    def read_file(self, path: str) -> str:
        returncode, stdout, stderr = self._run_ssh_command(f"cat '{path}'")
        if returncode != 0:
            raise FileNotFoundError(f"Remote file not found: {path}\n{stderr}")
        return stdout
    
    def remove_directory(self, path: str):
        returncode, _, stderr = self._run_ssh_command(f"rm -rf '{path}'")
        if returncode != 0:
            raise Exception(f"Failed to remove remote directory: {stderr}")
    
    def remove_file(self, path: str):
        returncode, _, stderr = self._run_ssh_command(f"rm -f '{path}'")
        if returncode != 0:
            raise Exception(f"Failed to remove remote file: {stderr}")


class LogManager:
    """Unified log management for local and remote experiments."""
    
    def __init__(self, base_log_dir: str, location: LogLocation):
        """
        Initialize log manager.
        
        Args:
            base_log_dir: Base directory for logs (e.g., "logs" or "/nfs/shared/logs")
            location: LogLocation handler (Local or Remote)
        """
        self.base_log_dir = base_log_dir
        self.location = location
        self.experiments_dir = os.path.join(base_log_dir, "experiments")
        self.worker_logs_dir = os.path.join(base_log_dir, "worker_logs")
        self.port_registry_file = os.path.join(base_log_dir, "port_registry", "worker_ports.json")
    
    def list_experiments(self) -> List[Dict]:
        """List all experiments with metadata."""
        experiments = []
        
        if not self.location.exists(self.experiments_dir):
            return experiments
        
        exp_dirs = self.location.listdir(self.experiments_dir)
        
        for exp_id in exp_dirs:
            metadata_file = os.path.join(self.experiments_dir, exp_id, "experiment_metadata.json")
            
            try:
                if self.location.exists(metadata_file):
                    content = self.location.read_file(metadata_file)
                    metadata = json.loads(content)
                    experiments.append(metadata)
            except Exception as e:
                # Skip malformed experiments
                continue
        
        # Sort by start time (newest first)
        experiments.sort(key=lambda x: x.get('start_time', ''), reverse=True)
        return experiments
    
    def get_experiment_metadata(self, experiment_id: str) -> Optional[Dict]:
        """Get metadata for a specific experiment."""
        metadata_file = os.path.join(self.experiments_dir, experiment_id, "experiment_metadata.json")
        
        try:
            if self.location.exists(metadata_file):
                content = self.location.read_file(metadata_file)
                return json.loads(content)
        except Exception:
            pass
        
        return None
    
    def get_experiment_log(self, experiment_id: str, log_type: str = "summary") -> Optional[str]:
        """Get log content for an experiment."""
        if log_type == "summary":
            log_file = os.path.join(self.experiments_dir, experiment_id, "experiment_summary.log")
        elif log_type == "scheduler":
            log_file = os.path.join(self.experiments_dir, experiment_id, "scheduler.log")
        else:
            return None
        
        try:
            if self.location.exists(log_file):
                return self.location.read_file(log_file)
        except Exception:
            pass
        
        return None
    
    def list_worker_logs(self, experiment_id: str) -> List[Tuple[str, int]]:
        """List worker log files for an experiment. Returns [(filename, size), ...]."""
        worker_log_dir = os.path.join(self.experiments_dir, experiment_id, "worker_logs")
        
        if not self.location.exists(worker_log_dir):
            return []
        
        log_files = self.location.listdir(worker_log_dir)
        
        # For remote, we can't easily get file sizes without additional SSH calls
        # Return size as 0 for now (can be enhanced if needed)
        return [(f, 0) for f in log_files if f.endswith('.log')]
    
    def is_experiment_running(self, experiment_id: str) -> bool:
        """Check if experiment is currently running."""
        metadata = self.get_experiment_metadata(experiment_id)
        
        if not metadata:
            return False
        
        status = metadata.get('status')
        end_time = metadata.get('end_time')
        
        return status == 'running' or (not end_time and status not in ['completed', 'failed'])
    
    def count_active_workers(self) -> int:
        """Count active workers from port registry."""
        try:
            if self.location.exists(self.port_registry_file):
                content = self.location.read_file(self.port_registry_file)
                registry = json.loads(content)
                return len(registry.get('workers', {}))
        except Exception:
            pass
        
        return 0
    
    def delete_experiment(self, experiment_id: str):
        """Delete a single experiment."""
        exp_dir = os.path.join(self.experiments_dir, experiment_id)
        self.location.remove_directory(exp_dir)
    
    def delete_all_experiments(self):
        """Delete all experiments."""
        if self.location.exists(self.experiments_dir):
            self.location.remove_directory(self.experiments_dir)
            # Recreate empty directory
            if isinstance(self.location, LocalLogLocation):
                os.makedirs(self.experiments_dir, exist_ok=True)
            else:
                self.location._run_ssh_command(f"mkdir -p '{self.experiments_dir}'")
    
    def delete_old_experiments(self, days: int) -> List[str]:
        """Delete experiments older than N days. Returns list of deleted IDs."""
        experiments = self.list_experiments()
        cutoff = datetime.now() - timedelta(days=days)
        deleted = []
        
        for exp in experiments:
            start_time = exp.get('start_time')
            if start_time:
                try:
                    dt = datetime.fromisoformat(start_time)
                    if dt < cutoff:
                        self.delete_experiment(exp['experiment_id'])
                        deleted.append(exp['experiment_id'])
                except Exception:
                    pass
        
        return deleted
    
    def delete_failed_experiments(self) -> List[str]:
        """Delete failed experiments. Returns list of deleted IDs."""
        experiments = self.list_experiments()
        deleted = []
        
        for exp in experiments:
            if exp.get('status') == 'failed':
                self.delete_experiment(exp['experiment_id'])
                deleted.append(exp['experiment_id'])
        
        return deleted
    
    def delete_worker_startup_logs(self) -> int:
        """Delete worker startup logs. Returns count of deleted files."""
        if not self.location.exists(self.worker_logs_dir):
            return 0
        
        log_files = self.location.listdir(self.worker_logs_dir)
        count = len([f for f in log_files if f.endswith('.log')])
        
        if count > 0:
            self.location.remove_directory(self.worker_logs_dir)
            # Recreate empty directory
            if isinstance(self.location, LocalLogLocation):
                os.makedirs(self.worker_logs_dir, exist_ok=True)
            else:
                self.location._run_ssh_command(f"mkdir -p '{self.worker_logs_dir}'")
        
        return count


def create_log_manager(base_log_dir: str, remote_host: Optional[str] = None, 
                       ssh_user: Optional[str] = None) -> LogManager:
    """
    Factory function to create appropriate LogManager.
    
    Args:
        base_log_dir: Base directory for logs
        remote_host: SSH host for remote logs (None for local)
        ssh_user: SSH username (optional)
    
    Returns:
        LogManager instance with appropriate location handler
    """
    if remote_host:
        location = RemoteLogLocation(remote_host, ssh_user)
    else:
        location = LocalLogLocation()
    
    return LogManager(base_log_dir, location)
