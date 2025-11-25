"""
Deployment manager for copying code to remote NFS via SSH.
"""

import hashlib
import json
import shutil
import subprocess
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import glob
import tempfile

from .config import DeploymentConfig


class Deployer:
    """Handles deployment of workspace files to remote NFS via SSH/rsync."""
    
    def __init__(self, config: DeploymentConfig, target_host: Optional[str] = None):
        """
        Initialize deployer.
        
        Args:
            config: Deployment configuration
            target_host: Target SSH host for deployment (any machine with NFS access).
                        If None, will use first available worker from config.
        """
        self.config = config
        self.target_host = target_host or self._get_default_target_host()
        self.deployment_id = self._generate_deployment_id()
        self.manifest: Dict = {}
    
    def _get_default_target_host(self) -> Optional[str]:
        """Get default target host from first available worker pool."""
        pools = self.config.get_worker_pools()
        if not pools:
            return None
        
        # Get first pool's first worker (skip non-pool entries like "_comment")
        for pool_data in pools.values():
            if isinstance(pool_data, dict) and 'workers' in pool_data:
                workers = pool_data.get('workers', [])
                if workers:
                    return workers[0]
        
        return None
    
    def _generate_deployment_id(self) -> str:
        """Generate unique deployment ID."""
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        return f"deploy_{timestamp}_{int(time.time() * 1000) % 10000}"
    
    def _compute_md5(self, filepath: Path) -> str:
        """Compute MD5 checksum of a file."""
        md5 = hashlib.md5()
        with open(filepath, 'rb') as f:
            for chunk in iter(lambda: f.read(4096), b''):
                md5.update(chunk)
        return md5.hexdigest()
    
    def _get_files_to_deploy(self) -> List[Path]:
        """Get list of files to deploy based on patterns."""
        workspace = self.config.local_workspace
        files = []
        
        for pattern in self.config.files_to_deploy:
            # Handle glob patterns
            matches = glob.glob(str(workspace / pattern), recursive=True)
            for match in matches:
                path = Path(match)
                if path.is_file():
                    files.append(path.relative_to(workspace))
        
        return files
    
    def _run_ssh_command(self, command: str) -> Tuple[int, str, str]:
        """
        Run a command on remote host via SSH.
        
        Args:
            command: Command to execute
            
        Returns:
            Tuple of (return_code, stdout, stderr)
        """
        # Build SSH command - split ssh_opts if it's a string with multiple options
        ssh_cmd = ['ssh']
        
        # Add SSH options (split if string, extend if list)
        if isinstance(self.config.ssh_opts, str):
            ssh_cmd.extend(self.config.ssh_opts.split())
        else:
            ssh_cmd.extend(self.config.ssh_opts)
        
        # Add target and command
        ssh_cmd.append(f"{self.config.ssh_user}@{self.target_host}")
        ssh_cmd.append(command)
        
        result = subprocess.run(
            ssh_cmd,
            capture_output=True,
            text=True
        )
        
        return result.returncode, result.stdout, result.stderr
    
    def validate_nfs_access(self) -> bool:
        """
        Validate that NFS directory is accessible via SSH.
        
        Returns:
            True if accessible, False otherwise
        """
        deployment_dir = self.config.deployment_dir
        
        # Check if we can SSH to target host
        returncode, stdout, stderr = self._run_ssh_command('echo "SSH OK"')
        if returncode != 0:
            print(f"❌ Cannot SSH to {self.target_host}: {stderr}")
            return False
        
        # Try to create deployment directory on remote NFS
        mkdir_cmd = f'mkdir -p {deployment_dir}'
        returncode, stdout, stderr = self._run_ssh_command(mkdir_cmd)
        
        if returncode != 0:
            print(f"❌ Cannot create deployment directory on NFS: {stderr}")
            return False
        
        print(f"✓ Remote NFS accessible via {self.target_host}: {deployment_dir}")
        return True
    
    def deploy(self, verbose: bool = True) -> Dict:
        """
        Deploy workspace files to remote NFS via rsync over SSH.
        
        Since NFS is shared storage on remote machines (not locally mounted),
        we use rsync to copy files ONCE to the NFS path through any machine
        with NFS access. All workers with the same NFS mounted will see the files.
        
        Args:
            verbose: Print progress messages
            
        Returns:
            Deployment manifest dictionary
        """
        if verbose:
            print(f"\n{'='*60}")
            print(f"Deploying to Remote NFS via SSH")
            print(f"{'='*60}")
            print(f"Deployment ID: {self.deployment_id}")
            print(f"Target Host: {self.target_host}")
            print(f"Note: Files copied ONCE to NFS are available to ALL workers")
        
        # Validate NFS access
        if not self.validate_nfs_access():
            raise RuntimeError("Remote NFS deployment directory not accessible")
        
        workspace = self.config.local_workspace
        deployment_dir = self.config.deployment_dir
        
        # Get files to deploy
        files_to_deploy = self._get_files_to_deploy()
        
        if verbose:
            print(f"\nPreparing {len(files_to_deploy)} files for deployment...")
        
        # Compute checksums before deployment
        deployed_files = {}
        for rel_path in files_to_deploy:
            src = workspace / rel_path
            checksum = self._compute_md5(src)
            deployed_files[str(rel_path)] = {
                'checksum': checksum,
                'size': src.stat().st_size,
                'modified': src.stat().st_mtime
            }
        
        if verbose:
            print(f"\nDeploying to {self.config.ssh_user}@{self.target_host}:{deployment_dir}")
        
        # Use rsync to copy workspace directory to remote NFS
        # rsync is more efficient than scp for multiple files and preserves directory structure
        
        # Build SSH command for rsync -e option
        ssh_opts_str = self.config.ssh_opts if isinstance(self.config.ssh_opts, str) else ' '.join(self.config.ssh_opts)
        
        rsync_cmd = [
            'rsync',
            '-avz',  # archive mode, verbose, compress
            '--delete',  # delete files in dest that don't exist in source
            '-e', f'ssh {ssh_opts_str}',  # use SSH with options
        ]
        
        # Add include/exclude patterns based on files_to_deploy
        # CRITICAL: rsync processes rules in order. Must include before excluding.
        # Strategy: include specific patterns and parent dirs, then exclude everything else
        
        # Track directories we've already included to avoid duplicates
        included_dirs = set()
        
        for pattern in self.config.files_to_deploy:
            # Include parent directories first (required for nested patterns to work)
            parts = Path(pattern).parts
            for i in range(len(parts)):
                parent = '/'.join(parts[:i+1])
                # Include directory if it doesn't contain wildcards and hasn't been included yet
                if parent and '*' not in parent and parent not in included_dirs:
                    rsync_cmd.extend(['--include', f"{parent}/"])
                    included_dirs.add(parent)
            
            # Special handling for patterns with '**' (recursive wildcards)
            # We need to explicitly include subdirectories for rsync to recurse
            if '**' in pattern:
                # Extract the base path before '**'
                pattern_str = str(pattern)
                if '/**/' in pattern_str:
                    base = pattern_str.split('/**/')[0]
                    rsync_cmd.extend(['--include', f"{base}/**/"])
            
            # Now include the pattern itself
            rsync_cmd.extend(['--include', pattern])
        
        # Finally, exclude everything else (must come AFTER all includes)
        rsync_cmd.extend(['--exclude', '*'])
        
        # Source: workspace directory
        rsync_cmd.append(f"{workspace}/")
        
        # Target: user@host:deployment_dir
        rsync_target = f"{self.config.ssh_user}@{self.target_host}:{deployment_dir}/"
        rsync_cmd.append(rsync_target)
        
        # Execute rsync
        if verbose:
            print(f"Running rsync...")
        
        result = subprocess.run(
            rsync_cmd,
            capture_output=True,
            text=True
        )
        
        if result.returncode != 0:
            print(f"❌ Rsync failed:")
            print(result.stderr)
            raise RuntimeError(f"Deployment failed: {result.stderr}")
        
        if verbose:
            for rel_path in files_to_deploy:
                print(f"  ✓ {rel_path}")
        
        # Create manifest
        self.manifest = {
            'deployment_id': self.deployment_id,
            'timestamp': datetime.now().isoformat(),
            'workspace': str(workspace),
            'deployment_dir': deployment_dir,
            'target_host': self.target_host,
            'files': deployed_files,
            'file_count': len(deployed_files)
        }
        
        # Write manifest locally first
        local_manifest_path = workspace / f".deployment_manifest_{self.deployment_id}.json"
        with open(local_manifest_path, 'w') as f:
            json.dump(self.manifest, f, indent=2)
        
        # Copy manifest to remote NFS
        remote_manifest_path = f"{deployment_dir}/.deployment_manifest_{self.deployment_id}.json"
        
        # Build scp command with properly split SSH options
        scp_cmd = ['scp']
        if isinstance(self.config.ssh_opts, str):
            scp_cmd.extend(self.config.ssh_opts.split())
        else:
            scp_cmd.extend(self.config.ssh_opts)
        scp_cmd.extend([
            str(local_manifest_path),
            f"{self.config.ssh_user}@{self.target_host}:{remote_manifest_path}"
        ])
        
        subprocess.run(scp_cmd, capture_output=True, check=False)
        
        # Remove local manifest
        local_manifest_path.unlink()
        
        if verbose:
            print(f"\n✓ Deployment complete!")
            print(f"  Files deployed: {len(deployed_files)}")
            print(f"  Target: {self.target_host}:{deployment_dir}")
            print(f"  Manifest: .deployment_manifest_{self.deployment_id}.json")
        
        return self.manifest
    
    def verify_deployment(self, verbose: bool = True) -> bool:
        """
        Verify deployed files match checksums on remote NFS.
        
        Args:
            verbose: Print verification messages
            
        Returns:
            True if all files match, False otherwise
        """
        if not self.manifest:
            raise RuntimeError("No deployment manifest. Deploy first.")
        
        if verbose:
            print(f"\n{'='*60}")
            print(f"Verifying Deployment on Remote NFS")
            print(f"{'='*60}")
        
        deployment_dir = self.config.deployment_dir
        all_match = True
        
        for rel_path, info in self.manifest['files'].items():
            remote_file = f"{deployment_dir}/{rel_path}"
            
            # Check if file exists on remote
            check_cmd = f'test -f {remote_file} && echo "EXISTS" || echo "MISSING"'
            returncode, stdout, stderr = self._run_ssh_command(check_cmd)
            
            if stdout.strip() != "EXISTS":
                if verbose:
                    print(f"  ❌ Missing: {rel_path}")
                all_match = False
                continue
            
            # Get MD5 checksum from remote file
            md5_cmd = f'md5sum {remote_file} | cut -d" " -f1'
            returncode, stdout, stderr = self._run_ssh_command(md5_cmd)
            
            if returncode != 0:
                if verbose:
                    print(f"  ❌ Cannot compute checksum: {rel_path}")
                all_match = False
                continue
            
            remote_checksum = stdout.strip()
            if remote_checksum != info['checksum']:
                if verbose:
                    print(f"  ❌ Checksum mismatch: {rel_path}")
                    print(f"     Expected: {info['checksum']}")
                    print(f"     Got: {remote_checksum}")
                all_match = False
            elif verbose:
                print(f"  ✓ {rel_path}")
        
        if verbose:
            if all_match:
                print(f"\n✓ All files verified successfully on remote NFS")
            else:
                print(f"\n❌ Some files failed verification")
        
        return all_match
    
    def get_latest_manifest(self) -> Optional[Dict]:
        """
        Get the most recent deployment manifest from remote NFS.
        
        Returns:
            Manifest dictionary or None if no manifests found
        """
        deployment_dir = self.config.deployment_dir
        
        # List manifest files on remote
        ls_cmd = f'ls -t {deployment_dir}/.deployment_manifest_*.json 2>/dev/null | head -1'
        returncode, stdout, stderr = self._run_ssh_command(ls_cmd)
        
        if returncode != 0 or not stdout.strip():
            return None
        
        latest_manifest = stdout.strip()
        
        # Read manifest content
        cat_cmd = f'cat {latest_manifest}'
        returncode, stdout, stderr = self._run_ssh_command(cat_cmd)
        
        if returncode != 0:
            return None
        
        try:
            return json.loads(stdout)
        except json.JSONDecodeError:
            return None
