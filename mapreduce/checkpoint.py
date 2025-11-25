"""
Experiment Checkpointing Module

This module provides functionality to save complete experiment configurations
and job code, enabling full reproducibility of MapReduce experiments.
"""

import os
import json
import shutil
from datetime import datetime
from typing import Dict, List, Optional
import hashlib
import glob
import socket


class ExperimentCheckpoint:
    """
    Manages experiment checkpoints for MapReduce jobs.
    
    A checkpoint includes:
    - Configuration file (JSON)
    - Job module source code (Python)
    - Timestamp and metadata
    - Input file list
    - Environment information
    """
    
    def __init__(self, checkpoint_dir: str = "experiments"):
        """
        Initialize checkpoint manager.
        
        Args:
            checkpoint_dir: Base directory for storing checkpoints
        """
        self.checkpoint_dir = checkpoint_dir
        os.makedirs(checkpoint_dir, exist_ok=True)
    
    def create_checkpoint(self, config_path: str, job_module_path: str, 
                         input_files: list, notes: str = "") -> str:
        """
        Create a complete experiment checkpoint.
        
        Args:
            config_path: Path to job configuration JSON
            job_module_path: Path to job module Python file
            input_files: List of input file paths
            notes: Optional notes about this experiment
            
        Returns:
            Path to checkpoint directory
        """
        # Generate checkpoint ID with timestamp
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        
        # Load config to get job name
        with open(config_path, 'r') as f:
            config = json.load(f)
        job_name = config.get('job_name', 'unknown')
        
        # Create checkpoint directory
        checkpoint_id = f"{job_name}_{timestamp}"
        checkpoint_path = os.path.join(self.checkpoint_dir, checkpoint_id)
        os.makedirs(checkpoint_path, exist_ok=True)
        
        # 1. Copy configuration file
        config_dest = os.path.join(checkpoint_path, "config.json")
        shutil.copy2(config_path, config_dest)
        
        # 2. Copy job module source code
        job_code_dest = os.path.join(checkpoint_path, "job_module.py")
        shutil.copy2(job_module_path, job_code_dest)
        
        # 3. Calculate checksums for verification
        config_checksum = self._calculate_checksum(config_path)
        job_checksum = self._calculate_checksum(job_module_path)
        
        # 4. Create input file manifest
        input_manifest = []
        for fpath in input_files:
            if os.path.exists(fpath):
                input_manifest.append({
                    'path': fpath,
                    'size': os.path.getsize(fpath),
                    'checksum': self._calculate_checksum(fpath)
                })
        
        # 5. Gather environment information
        env_info = {
            'python_version': self._get_python_version(),
            'hostname': self._get_hostname(),
            'working_directory': os.getcwd(),
            'user': os.environ.get('USER', 'unknown')
        }
        
        # 6. Create comprehensive metadata
        metadata = {
            'checkpoint_id': checkpoint_id,
            'created_at': timestamp,
            'job_name': job_name,
            'config_file': os.path.basename(config_path),
            'config_checksum': config_checksum,
            'job_module_file': os.path.basename(job_module_path),
            'job_module_checksum': job_checksum,
            'mapper_function': config.get('mapper_function', 'mapper'),
            'reducer_function': config.get('reducer_function', 'reducer'),
            'combiner_function': config.get('combiner_function'),
            'input_dir': config.get('input_dir'),
            'output_dir': config.get('output_dir'),
            'num_threads': config.get('num_threads'),
            # num_workers: -1 means auto-discovery (will be updated after workers are discovered)
            'num_workers': len(config.get('workers', [])) if config.get('workers') else -1,
            'num_input_files': len(input_files),
            'total_input_size': sum(f['size'] for f in input_manifest),
            'input_manifest': input_manifest,
            'environment': env_info,
            'notes': notes
        }
        
        # 7. Save metadata
        metadata_path = os.path.join(checkpoint_path, "metadata.json")
        with open(metadata_path, 'w') as f:
            json.dump(metadata, f, indent=2)
        
        # 8. Create README for human readability
        readme_content = self._generate_readme(metadata, checkpoint_path)
        readme_path = os.path.join(checkpoint_path, "README.md")
        with open(readme_path, 'w') as f:
            f.write(readme_content)
        
        return checkpoint_path
    
    def load_checkpoint(self, checkpoint_id: str) -> Dict:
        """
        Load checkpoint metadata.
        
        Args:
            checkpoint_id: ID of checkpoint to load
            
        Returns:
            Dictionary containing checkpoint metadata
        """
        checkpoint_path = os.path.join(self.checkpoint_dir, checkpoint_id)
        if not os.path.exists(checkpoint_path):
            raise FileNotFoundError(f"Checkpoint not found: {checkpoint_id}")
        
        metadata_path = os.path.join(checkpoint_path, "metadata.json")
        with open(metadata_path, 'r') as f:
            return json.load(f)
    
    def list_checkpoints(self) -> list:
        """
        List all available checkpoints.
        
        Returns:
            List of checkpoint IDs sorted by creation time (newest first)
        """
        if not os.path.exists(self.checkpoint_dir):
            return []
        
        checkpoints = []
        for entry in os.listdir(self.checkpoint_dir):
            checkpoint_path = os.path.join(self.checkpoint_dir, entry)
            if os.path.isdir(checkpoint_path):
                metadata_path = os.path.join(checkpoint_path, "metadata.json")
                if os.path.exists(metadata_path):
                    with open(metadata_path, 'r') as f:
                        metadata = json.load(f)
                    checkpoints.append({
                        'checkpoint_id': entry,
                        'created_at': metadata.get('created_at'),
                        'job_name': metadata.get('job_name'),
                        'notes': metadata.get('notes', '')
                    })
        
        # Sort by creation time (newest first)
        checkpoints.sort(key=lambda x: x['created_at'], reverse=True)
        return checkpoints
    
    def verify_checkpoint(self, checkpoint_id: str) -> bool:
        """
        Verify checkpoint integrity by checking file checksums.
        
        Args:
            checkpoint_id: ID of checkpoint to verify
            
        Returns:
            True if checkpoint is valid, False otherwise
        """
        try:
            checkpoint_path = os.path.join(self.checkpoint_dir, checkpoint_id)
            metadata = self.load_checkpoint(checkpoint_id)
            
            # Verify config file
            config_path = os.path.join(checkpoint_path, "config.json")
            if self._calculate_checksum(config_path) != metadata['config_checksum']:
                return False
            
            # Verify job module
            job_path = os.path.join(checkpoint_path, "job_module.py")
            if self._calculate_checksum(job_path) != metadata['job_module_checksum']:
                return False
            
            return True
        except Exception:
            return False
    
    def restore_checkpoint(self, checkpoint_id: str, target_dir: str = ".") -> Dict[str, str]:
        """
        Restore checkpoint files to a target directory for rerunning.
        
        Args:
            checkpoint_id: ID of checkpoint to restore
            target_dir: Directory to restore files to
            
        Returns:
            Dictionary with paths to restored config and job module
        """
        checkpoint_path = os.path.join(self.checkpoint_dir, checkpoint_id)
        metadata = self.load_checkpoint(checkpoint_id)
        
        # Verify checkpoint first
        if not self.verify_checkpoint(checkpoint_id):
            raise ValueError(f"Checkpoint verification failed: {checkpoint_id}")
        
        # Copy config
        config_src = os.path.join(checkpoint_path, "config.json")
        config_dest = os.path.join(target_dir, f"restored_config_{checkpoint_id}.json")
        shutil.copy2(config_src, config_dest)
        
        # Copy job module
        job_src = os.path.join(checkpoint_path, "job_module.py")
        job_dest = os.path.join(target_dir, f"restored_job_{checkpoint_id}.py")
        shutil.copy2(job_src, job_dest)
        
        return {
            'config': config_dest,
            'job_module': job_dest,
            'metadata': metadata
        }
    
    def _calculate_checksum(self, filepath: str) -> str:
        """Calculate SHA-256 checksum of a file."""
        sha256 = hashlib.sha256()
        with open(filepath, 'rb') as f:
            for chunk in iter(lambda: f.read(4096), b''):
                sha256.update(chunk)
        return sha256.hexdigest()
    
    def _get_python_version(self) -> str:
        """Get Python version string."""
        import sys
        return f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    
    def _get_hostname(self) -> str:
        """Get system hostname."""
        return socket.gethostname()
    
    def _generate_readme(self, metadata: Dict, checkpoint_path: str) -> str:
        """Generate human-readable README for checkpoint."""
        readme = f"""# MapReduce Experiment Checkpoint

## Overview
- **Checkpoint ID**: {metadata['checkpoint_id']}
- **Created**: {metadata['created_at']}
- **Job Name**: {metadata['job_name']}

## Job Configuration
- **Mapper Function**: {metadata['mapper_function']}
- **Reducer Function**: {metadata['reducer_function']}
- **Combiner Function**: {metadata.get('combiner_function', 'None')}

## Execution Details
- **Number of Workers**: {metadata['num_workers']}
- **Threads per Worker**: {metadata['num_threads']}
- **Input Directory**: {metadata['input_dir']}
- **Output Directory**: {metadata['output_dir']}

## Input Data
- **Number of Files**: {metadata['num_input_files']}
- **Total Size**: {self._format_bytes(metadata['total_input_size'])}

## Environment
- **Python Version**: {metadata['environment']['python_version']}
- **Hostname**: {metadata['environment']['hostname']}
- **User**: {metadata['environment']['user']}
- **Working Directory**: {metadata['environment']['working_directory']}

## Files in This Checkpoint
- `config.json` - Job configuration (checksum: {metadata['config_checksum'][:16]}...)
- `job_module.py` - Job source code (checksum: {metadata['job_module_checksum'][:16]}...)
- `metadata.json` - Complete metadata including input file manifest
- `README.md` - This file

## Notes
{metadata.get('notes', 'No notes provided.')}

## How to Reproduce This Experiment

### Method 1: Direct Restoration
```bash
# Restore checkpoint files
python -c "
from experiment_checkpoint import ExperimentCheckpoint
cp = ExperimentCheckpoint()
restored = cp.restore_checkpoint('{metadata['checkpoint_id']}')
print(f'Config: {{restored[\"config\"]}}')
print(f'Job Module: {{restored[\"job_module\"]}}')
"

# Run with restored files
python scheduler_many.py restored_config_{metadata['checkpoint_id']}.json
```

### Method 2: Manual Copy
```bash
# Copy files from checkpoint
cp {checkpoint_path}/config.json ./my_config.json
cp {checkpoint_path}/job_module.py ./my_job.py

# Update paths in config.json to point to my_job.py
# Then run
python scheduler_many.py my_config.json
```

## Verification
To verify checkpoint integrity:
```bash
python -c "
from experiment_checkpoint import ExperimentCheckpoint
cp = ExperimentCheckpoint()
valid = cp.verify_checkpoint('{metadata['checkpoint_id']}')
print(f'Checkpoint valid: {{valid}}')
"
```
"""
        return readme
    
    def _format_bytes(self, bytes_size: int) -> str:
        """Format bytes into human-readable string."""
        for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
            if bytes_size < 1024.0:
                return f"{bytes_size:.2f} {unit}"
            bytes_size /= 1024.0
        return f"{bytes_size:.2f} PB"


def create_checkpoint_for_run(
        checkpoint_dir: str, config_path: str, input_files: List[str], 
        job_module_path: str, notes: str = "") -> str:
    """
    Convenience function to create checkpoint before running experiment.
    
    Args:
        config_path: Path to job configuration file
        input_files: List of input file paths
        job_module_path: Path to job module
        notes: Optional experiment notes
        
    Returns:
        Path to created checkpoint
    """
    # Resolve job module path
    if not os.path.isabs(job_module_path):
        job_module_path = os.path.abspath(job_module_path)
    
    # Get input files
    input_files_checked = []
    if input_files:
        if isinstance(input_files, list):
            input_files_checked = sorted(input_files)
            # Filter to only files (not directories)
            input_files_checked = [f for f in input_files_checked if os.path.isfile(f)]
        elif os.path.isfile(input_files):
            input_files_checked = [input_files]
    
    # Create checkpoint
    checkpoint = ExperimentCheckpoint(checkpoint_dir=checkpoint_dir)
    checkpoint_path = checkpoint.create_checkpoint(
        config_path, job_module_path, input_files_checked, notes
    )
    
    return checkpoint_path


if __name__ == "__main__":
    """CLI interface for checkpoint management."""
    import argparse
    
    parser = argparse.ArgumentParser(description="Manage MapReduce experiment checkpoints")
    subparsers = parser.add_subparsers(dest='command', help='Command to execute')
    
    # Create checkpoint
    create_parser = subparsers.add_parser('create', help='Create a new checkpoint')
    create_parser.add_argument('config', help='Path to job configuration')
    create_parser.add_argument('--notes', default='', help='Experiment notes')
    
    # List checkpoints
    list_parser = subparsers.add_parser('list', help='List all checkpoints')
    
    # Verify checkpoint
    verify_parser = subparsers.add_parser('verify', help='Verify checkpoint integrity')
    verify_parser.add_argument('checkpoint_id', help='Checkpoint ID to verify')
    
    # Restore checkpoint
    restore_parser = subparsers.add_parser('restore', help='Restore a checkpoint')
    restore_parser.add_argument('checkpoint_id', help='Checkpoint ID to restore')
    restore_parser.add_argument('--target', default='.', help='Target directory')
    
    # Show checkpoint details
    show_parser = subparsers.add_parser('show', help='Show checkpoint details')
    show_parser.add_argument('checkpoint_id', help='Checkpoint ID to show')
    
    args = parser.parse_args()
    
    checkpoint_mgr = ExperimentCheckpoint()
    
    if args.command == 'create':
        checkpoint_path = create_checkpoint_for_run(args.config, args.notes)
        print(f"✓ Checkpoint created: {checkpoint_path}")
        
    elif args.command == 'list':
        checkpoints = checkpoint_mgr.list_checkpoints()
        if not checkpoints:
            print("No checkpoints found.")
        else:
            print(f"\nFound {len(checkpoints)} checkpoint(s):\n")
            for cp in checkpoints:
                print(f"  • {cp['checkpoint_id']}")
                print(f"    Job: {cp['job_name']}")
                print(f"    Created: {cp['created_at']}")
                if cp['notes']:
                    print(f"    Notes: {cp['notes']}")
                print()
    
    elif args.command == 'verify':
        valid = checkpoint_mgr.verify_checkpoint(args.checkpoint_id)
        if valid:
            print(f"✓ Checkpoint '{args.checkpoint_id}' is valid")
        else:
            print(f"✗ Checkpoint '{args.checkpoint_id}' verification failed")
    
    elif args.command == 'restore':
        try:
            restored = checkpoint_mgr.restore_checkpoint(args.checkpoint_id, args.target)
            print(f"✓ Checkpoint restored:")
            print(f"  Config: {restored['config']}")
            print(f"  Job Module: {restored['job_module']}")
        except Exception as e:
            print(f"✗ Restore failed: {e}")
    
    elif args.command == 'show':
        try:
            metadata = checkpoint_mgr.load_checkpoint(args.checkpoint_id)
            print(f"\nCheckpoint: {args.checkpoint_id}\n")
            print(f"Job Name: {metadata['job_name']}")
            print(f"Created: {metadata['created_at']}")
            print(f"Workers: {metadata['num_workers']}")
            print(f"Input Files: {metadata['num_input_files']}")
            print(f"Input Size: {checkpoint_mgr._format_bytes(metadata['total_input_size'])}")
            print(f"\nMapper: {metadata['mapper_function']}")
            print(f"Reducer: {metadata['reducer_function']}")
            print(f"Combiner: {metadata.get('combiner_function', 'None')}")
            if metadata.get('notes'):
                print(f"\nNotes: {metadata['notes']}")
        except Exception as e:
            print(f"✗ Failed to load checkpoint: {e}")
    
    else:
        parser.print_help()
