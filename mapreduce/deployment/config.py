"""
Configuration management for MapReduce deployment.
"""

import json
import os
from typing import Dict, List, Optional
from pathlib import Path


class DeploymentConfig:
    """Manages deployment configuration from JSON file."""
    
    def __init__(self, config_path: Optional[str] = None):
        """
        Initialize deployment configuration.
        
        Args:
            config_path: Path to deployment_config.json. If None, searches
                        in current directory and parent directories.
        """
        if config_path is None:
            config_path = self._find_config_file()
        
        self.config_path = Path(config_path)
        if not self.config_path.exists():
            raise FileNotFoundError(f"Config file not found: {config_path}")
        
        with open(self.config_path, 'r') as f:
            self._config = json.load(f)
        
        self._validate_config()
    
    def _find_config_file(self) -> Path:
        """Find deployment_config.json in current or parent directories."""
        current = Path.cwd()
        for _ in range(5):  # Search up to 5 levels
            config_path = current / "deployment_config.json"
            if config_path.exists():
                return config_path
            current = current.parent
        
        raise FileNotFoundError(
            "deployment_config.json not found. "
            "Please create it or specify path with --config"
        )
    
    def _validate_config(self):
        """Validate required configuration keys."""
        required_keys = ['paths', 'ssh_settings', 'worker_settings']
        missing = [key for key in required_keys if key not in self._config]
        if missing:
            raise ValueError(f"Missing required config keys: {missing}")
    
    @property
    def nfs_root(self) -> str:
        """Get NFS root directory."""
        return self._config.get('nfs_root', '/cal/exterieurs/melamine-25/map-reduce')
    
    @property
    def deployment_dir(self) -> str:
        """Get deployment directory path."""
        return self._config['paths']['deployment_dir']
    
    @property
    def logs_dir(self) -> str:
        """Get logs directory path."""
        return self._config['paths']['logs_dir']
    
    @property
    def experiments_dir(self) -> str:
        """Get experiments directory path."""
        return self._config['paths']['experiments_dir']
    
    @property
    def ssh_user(self) -> str:
        """Get SSH username."""
        return self._config['ssh_settings']['user']
    
    @property
    def ssh_opts(self) -> str:
        """Get SSH options."""
        return self._config['ssh_settings']['ssh_opts']
    
    @property
    def worker_port(self) -> int:
        """Get worker port number."""
        return self._config['worker_settings']['port']
    
    @property
    def python_command(self) -> str:
        """Get Python command for workers."""
        return self._config['worker_settings']['python_command']
    
    @property
    def startup_delay(self) -> float:
        """Get delay between worker startups."""
        return self._config['worker_settings']['startup_delay']
    
    @property
    def health_check_timeout(self) -> int:
        """Get health check timeout in seconds."""
        return self._config['worker_settings']['health_check_timeout']
    
    def get_worker_pools(self) -> Dict[str, Dict]:
        """Get all worker pools."""
        return self._config['worker_pools']
    
    def get_worker_pool(self, pool_name: str) -> List[str]:
        """
        Get workers for a specific pool.
        
        Args:
            pool_name: Name of the worker pool
            
        Returns:
            List of worker hostnames
            
        Raises:
            KeyError: If pool doesn't exist or is invalid
        """
        pools = self._config['worker_pools']
        
        # Check if pool exists
        if pool_name not in pools:
            # Get valid pool names (exclude entries like "_comment")
            valid_pools = [name for name, data in pools.items() 
                          if isinstance(data, dict) and 'workers' in data]
            available = ', '.join(valid_pools) if valid_pools else 'none'
            raise KeyError(
                f"Pool '{pool_name}' not found. "
                f"Available pools: {available}"
            )
        
        # Validate pool structure
        pool_data = pools[pool_name]
        if not isinstance(pool_data, dict) or 'workers' not in pool_data:
            raise KeyError(
                f"Pool '{pool_name}' is invalid. "
                f"Expected a dictionary with 'workers' key."
            )
        
        return pool_data['workers']
    
    def get_pool_description(self, pool_name: str) -> str:
        """Get description for a worker pool."""
        pool_data = self._config['worker_pools'].get(pool_name, {})
        if isinstance(pool_data, dict):
            return pool_data.get('description', '')
        return ''
    
    def list_pools(self) -> Dict[str, str]:
        """List all pools with their descriptions (excludes non-pool entries)."""
        return {
            name: data.get('description', '')
            for name, data in self._config['worker_pools'].items()
            if isinstance(data, dict) and 'workers' in data
        }
    
    @property
    def files_to_deploy(self) -> List[str]:
        """Get list of file patterns to deploy."""
        return self._config.get('files_to_deploy', [
            'scheduler_many.py',
            'worker_many.py',
            'experiment_checkpoint.py',
            'jobs/*.py'
        ])
    
    @property
    def local_workspace(self) -> Path:
        """Get local workspace directory."""
        workspace = self._config.get('local_workspace', '.')
        return Path(workspace).resolve()
    
    @property
    def registry_dir(self) -> str:
        """Get port registry directory path."""
        from pathlib import Path
        return str(Path(self.logs_dir) / "port_registry")
