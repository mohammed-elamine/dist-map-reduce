"""
Orchestrator for complete MapReduce deployment workflow.
"""

import subprocess
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional

from .config import DeploymentConfig
from .deployer import Deployer
from .worker_manager import WorkerManager


class Orchestrator:
    """Orchestrates complete MapReduce deployment and execution workflow."""
    
    def __init__(self, config: DeploymentConfig, target_host: Optional[str] = None):
        """
        Initialize orchestrator.
        
        Args:
            config: Deployment configuration
            target_host: Target SSH host for NFS deployment (any machine with NFS access).
                        If None, will use first available worker from config.
        """
        self.config = config
        self.deployer = Deployer(config, target_host=target_host)
        self.worker_manager = WorkerManager(config)
        
        self.deployment_manifest: Optional[Dict] = None
        self.worker_info: Dict[str, Dict] = {}
        self.job_result: Optional[Dict] = None
    
    def run(
        self,
        job_config: str,
        pool_name: str,
        skip_deploy: bool = False,
        skip_launch: bool = False,
        keep_workers: bool = False,
        notes: str = "",
        verbose: bool = True
    ) -> Dict:
        """
        Run complete MapReduce workflow.
        
        Args:
            job_config: Path to job configuration JSON
            pool_name: Name of worker pool to use
            skip_deploy: Skip deployment step
            skip_launch: Skip worker launch step
            keep_workers: Keep workers running after job
            notes: Optional notes about this run
            verbose: Print progress messages
            
        Returns:
            Dictionary with workflow results
        """
        start_time = time.time()
        
        if verbose:
            self._print_header(pool_name, job_config, notes)
        
        workflow_result = {
            'start_time': datetime.now().isoformat(),
            'pool': pool_name,
            'job_config': job_config,
            'notes': notes,
            'steps': {}
        }
        
        try:
            # Step 1: Deploy
            if not skip_deploy:
                if verbose:
                    print(f"\n{'─'*60}")
                    print("STEP 1/4: Deploy Code to NFS")
                    print(f"{'─'*60}")
                
                step_start = time.time()
                self.deployment_manifest = self.deployer.deploy(verbose=verbose)
                workflow_result['steps']['deploy'] = {
                    'status': 'success',
                    'duration': time.time() - step_start,
                    'files_deployed': self.deployment_manifest['file_count']
                }
            else:
                if verbose:
                    print(f"\n⏭️  Skipping deployment (--skip-deploy)")
                workflow_result['steps']['deploy'] = {'status': 'skipped'}
            
            # Step 2: Launch Workers
            if not skip_launch:
                if verbose:
                    print(f"\n{'─'*60}")
                    print("STEP 2/4: Launch Workers")
                    print(f"{'─'*60}")
                
                step_start = time.time()
                
                # Get expected worker count from pool
                expected_workers = len(self.config.get_worker_pool(pool_name))
                
                # Launch workers with retry logic
                self.worker_info = self.worker_manager.launch_workers_with_retry(
                    pool_name=pool_name,
                    expected_count=expected_workers,
                    max_retries=2,
                    kill_existing=True,
                    verbose=verbose
                )
                
                healthy_workers = sum(
                    1 for info in self.worker_info.values()
                    if info['status'] == 'running'
                )
                
                workflow_result['steps']['launch'] = {
                    'status': 'success',
                    'duration': time.time() - step_start,
                    'workers_total': len(self.worker_info),
                    'workers_healthy': healthy_workers,
                    'expected': expected_workers
                }
                
                if healthy_workers == 0:
                    raise RuntimeError("No healthy workers available")
                
                if healthy_workers < expected_workers:
                    if verbose:
                        print(f"\n⚠️  WARNING: Only {healthy_workers}/{expected_workers} workers launched successfully")
                    
            else:
                if verbose:
                    print(f"\n⏭️  Skipping worker launch (--skip-launch)")
                workflow_result['steps']['launch'] = {'status': 'skipped'}
            
            # Step 3: Run Job
            if verbose:
                print(f"\n{'─'*60}")
                print("STEP 3/4: Run MapReduce Job")
                print(f"{'─'*60}")
            
            step_start = time.time()
            self.job_result = self._run_mapreduce_job(
                job_config,
                verbose=verbose
            )
            
            workflow_result['steps']['job'] = {
                'status': 'success',
                'duration': time.time() - step_start,
                'output': self.job_result.get('output_dir')
            }
            
            # Step 4: Cleanup Workers
            if not keep_workers:
                if verbose:
                    print(f"\n{'─'*60}")
                    print("STEP 4/4: Stop Workers")
                    print(f"{'─'*60}")
                
                step_start = time.time()
                workers_stopped = self.worker_manager.stop_workers(
                    verbose=verbose
                )
                
                workflow_result['steps']['cleanup'] = {
                    'status': 'success',
                    'duration': time.time() - step_start,
                    'workers_stopped': workers_stopped
                }
            else:
                if verbose:
                    print(f"\n🔄 Keeping workers running (--keep-workers)")
                workflow_result['steps']['cleanup'] = {'status': 'skipped'}
            
            # Success summary
            total_duration = time.time() - start_time
            workflow_result['status'] = 'success'
            workflow_result['total_duration'] = total_duration
            
            if verbose:
                self._print_success_summary(workflow_result)
            
            return workflow_result
            
        except Exception as e:
            # Error handling
            workflow_result['status'] = 'failed'
            workflow_result['error'] = str(e)
            workflow_result['total_duration'] = time.time() - start_time
            
            if verbose:
                print(f"\n{'='*60}")
                print(f"❌ WORKFLOW FAILED")
                print(f"{'='*60}")
                print(f"Error: {e}")
            
            # Cleanup workers on error
            if not keep_workers and self.worker_info:
                if verbose:
                    print(f"\n🔄 Cleaning up workers...")
                self.worker_manager.stop_workers(verbose=False)
            
            raise
    
    def run_with_dynamic_workers(
        self,
        job_config: str,
        worker_hostnames: list,
        num_workers: int = 0,
        skip_deploy: bool = False,
        skip_launch: bool = False,
        keep_workers: bool = False,
        notes: str = "",
        verbose: bool = True,
        discovery = None
    ) -> Dict:
        """
        Run complete MapReduce workflow with dynamically discovered workers.
        
        Args:
            job_config: Path to job configuration JSON
            worker_hostnames: List of worker hostnames to use
            num_workers: Number of workers to launch (0 = all available)
            skip_deploy: Skip deployment step
            skip_launch: Skip worker launch step
            keep_workers: Keep workers running after job
            notes: Optional notes about this run
            verbose: Print progress messages
            
        Returns:
            Dictionary with workflow results
        """
        start_time = time.time()

        num_workers = num_workers if num_workers > 0 else len(worker_hostnames)
        
        if verbose:
            self._print_header(f"dynamic ({num_workers} workers)", job_config, notes)
        
        workflow_result = {
            'start_time': datetime.now().isoformat(),
            'pool': 'dynamic',
            'worker_count': num_workers,
            'job_config': job_config,
            'notes': notes,
            'steps': {}
        }
        
        try:
            # Step 1: Deploy
            if not skip_deploy:
                if verbose:
                    print(f"\n{'─'*60}")
                    print("STEP 1/4: Deploy Code to NFS")
                    print(f"{'─'*60}")
                
                step_start = time.time()
                self.deployment_manifest = self.deployer.deploy(verbose=verbose)
                workflow_result['steps']['deploy'] = {
                    'status': 'success',
                    'duration': time.time() - step_start,
                    'files_deployed': self.deployment_manifest['file_count']
                }
            else:
                if verbose:
                    print(f"\n⏭️  Skipping deployment (--skip-deploy)")
                workflow_result['steps']['deploy'] = {'status': 'skipped'}
            
            # Step 2: Launch Workers
            if not skip_launch:
                if verbose:
                    print(f"\n{'─'*60}")
                    print("STEP 2/4: Launch Workers")
                    print(f"{'─'*60}")
                
                step_start = time.time()
                
                # Launch monitoring worker first with fault tolerance
                monitoring_launched = False
                monitoring_host = None
                
                if worker_hostnames:
                    if verbose:
                        print(f"\n{'='*60}")
                        print(f"Launching Monitoring Worker with Fault Tolerance")
                        print(f"{'='*60}")
                        print(f"Will try up to {min(3, len(worker_hostnames))} machines")
                    
                    # Try first 3 available machines for monitoring worker
                    for idx, hostname in enumerate(worker_hostnames[:3], 1):
                        if verbose:
                            print(f"\n[{idx}] Attempting {hostname}...")
                        
                        monitoring_result = self.worker_manager.launch_monitoring_worker(
                            hostname=hostname,
                            port="auto",  # Use auto-port like job workers
                            kill_existing=True,
                            verbose=verbose
                        )
                        
                        if monitoring_result['status'] == 'running':
                            monitoring_launched = True
                            monitoring_host = hostname
                            if verbose:
                                print(f"  ✓ Monitoring worker ready on {hostname}:{monitoring_result['port']}")
                            break
                        else:
                            # Classify error to decide if we should continue trying
                            error_type = self.worker_manager._classify_error(
                                monitoring_result.get('error', ''),
                                monitoring_result.get('details', '')
                            )
                            
                            if error_type == 'code':
                                if verbose:
                                    print(f"  ✗ Code execution error - stopping attempts")
                                    print(f"     Error: {monitoring_result.get('error')}")
                                # Cleanup and don't try more machines
                                self.worker_manager.stop_workers([hostname], verbose=False)
                                break
                            else:
                                if verbose:
                                    print(f"  ✗ Connection issue, trying next machine...")
                    
                    if not monitoring_launched:
                        if verbose:
                            print(f"\n⚠️  All monitoring worker attempts failed (scheduler will use SSH fallback)")
                    
                    # Small delay to ensure monitoring worker registers
                    if monitoring_launched:
                        time.sleep(1)
                
                # Prepare hostnames for job workers (exclude monitoring worker host)
                job_worker_hostnames = worker_hostnames
                if monitoring_launched and monitoring_host:
                    # Remove monitoring host from job worker candidates
                    job_worker_hostnames = [h for h in worker_hostnames if h != monitoring_host]
                    if verbose:
                        print(f"\n{'='*60}")
                        print(f"Launching Job Workers (excluding monitoring host)")
                        print(f"{'='*60}")
                        print(f"Available machines for job workers: {len(job_worker_hostnames)}")
                
                # Launch job workers with retry logic and fresh candidate fetching
                self.worker_info = self.worker_manager.launch_workers_by_hostnames_with_retry(
                    hostnames=job_worker_hostnames,
                    num_workers=num_workers,
                    max_retries=2,
                    kill_existing=True,
                    verbose=verbose,
                    discovery=discovery  # Pass discovery for fetching fresh candidates on retry
                )
                
                healthy_workers = sum(
                    1 for info in self.worker_info.values()
                    if info['status'] == 'running'
                )
                
                workflow_result['steps']['launch'] = {
                    'status': 'success',
                    'duration': time.time() - step_start,
                    'workers_total': len(self.worker_info),
                    'workers_healthy': healthy_workers,
                    'expected': num_workers
                }
                
                if healthy_workers == 0:
                    raise RuntimeError("No healthy workers available")
                
                if healthy_workers < num_workers:
                    if verbose:
                        print(f"\n⚠️  WARNING: Only {healthy_workers}/{num_workers} workers launched successfully")
                    
            else:
                if verbose:
                    print(f"\n⏭️  Skipping worker launch (--skip-launch)")
                workflow_result['steps']['launch'] = {'status': 'skipped'}
            
            # Step 3: Run Job
            if verbose:
                print(f"\n{'─'*60}")
                print("STEP 3/4: Run MapReduce Job")
                print(f"{'─'*60}")
            
            step_start = time.time()
            self.job_result = self._run_mapreduce_job(
                job_config,
                verbose=verbose
            )
            workflow_result['steps']['job'] = {
                'status': self.job_result['status'],
                'duration': time.time() - step_start
            }
            
            # Step 4: Cleanup
            if not keep_workers:
                if verbose:
                    print(f"\n{'─'*60}")
                    print("STEP 4/4: Cleanup Workers")
                    print(f"{'─'*60}")
                
                step_start = time.time()
                workers_stopped = self.worker_manager.stop_workers(
                    workers=worker_hostnames,
                    verbose=verbose
                )
                
                workflow_result['steps']['cleanup'] = {
                    'status': 'success',
                    'duration': time.time() - step_start,
                    'workers_stopped': workers_stopped
                }
            else:
                if verbose:
                    print(f"\n🔄 Keeping workers running (--keep-workers)")
                workflow_result['steps']['cleanup'] = {'status': 'skipped'}
            
            # Success summary
            total_duration = time.time() - start_time
            workflow_result['status'] = 'success'
            workflow_result['total_duration'] = total_duration
            
            if verbose:
                self._print_success_summary(workflow_result)
            
            return workflow_result
            
        except Exception as e:
            # Error handling
            workflow_result['status'] = 'failed'
            workflow_result['error'] = str(e)
            workflow_result['total_duration'] = time.time() - start_time
            
            if verbose:
                print(f"\n{'='*60}")
                print(f"❌ WORKFLOW FAILED")
                print(f"{'='*60}")
                print(f"Error: {e}")
            
            # Cleanup workers on error
            if not keep_workers and self.worker_info:
                if verbose:
                    print(f"\n🔄 Cleaning up workers...")
                self.worker_manager.stop_workers(workers=worker_hostnames, verbose=False)
            
            raise
    
    def _run_mapreduce_job(
        self,
        job_config: str,
        verbose: bool = True
    ) -> Dict:
        """
        Run MapReduce job using scheduler.
        
        Args:
            job_config: Path to job configuration JSON
            verbose: Print job output
            
        Returns:
            Dictionary with job results
        """
        # Build scheduler command - run as module for better import handling
        workspace = self.config.local_workspace
        
        # Verify mapreduce package exists
        mapreduce_package = workspace / "mapreduce"
        if not mapreduce_package.exists() or not mapreduce_package.is_dir():
            raise FileNotFoundError(f"MapReduce package not found: {mapreduce_package}")
        
        cmd = [
            self.config.python_command,
            "-m",
            "mapreduce.scheduler",
            job_config
        ]
        
        if verbose:
            print(f"\nRunning: {' '.join(cmd)}\n")
        
        # Run scheduler
        try:
            result = subprocess.run(
                cmd,
                cwd=str(workspace),
                capture_output=not verbose,
                text=True,
                check=True
            )
            
            return {
                'status': 'success',
                'returncode': result.returncode,
                'output_dir': 'Check scheduler output for details'
            }
            
        except subprocess.CalledProcessError as e:
            if verbose:
                print(f"\n❌ Job failed with exit code {e.returncode}")
                if e.stdout:
                    print(f"\nStdout:\n{e.stdout}")
                if e.stderr:
                    print(f"\nStderr:\n{e.stderr}")
            
            return {
                'status': 'failed',
                'returncode': e.returncode,
                'error': str(e)
            }
    
    def _print_header(self, pool_name: str, job_config: str, notes: str):
        """Print workflow header."""
        print(f"\n{'='*60}")
        print(f"  MapReduce Deployment & Execution")
        print(f"{'='*60}")
        print(f"Pool:       {pool_name}")
        print(f"Job Config: {job_config}")
        if notes:
            print(f"Notes:      {notes}")
        print(f"Time:       {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"{'='*60}")
    
    def _print_success_summary(self, result: Dict):
        """Print workflow success summary."""
        print(f"\n{'='*60}")
        print(f"✓ WORKFLOW COMPLETE")
        print(f"{'='*60}")
        
        for step_name, step_info in result['steps'].items():
            status = step_info['status']
            if status == 'success':
                duration = step_info.get('duration', 0)
                print(f"  {step_name.upper():12} ✓ ({duration:.1f}s)")
            elif status == 'skipped':
                print(f"  {step_name.upper():12} ⏭️  (skipped)")
        
        total = result.get('total_duration', 0)
        print(f"\n  Total Duration: {total:.1f}s")
        print(f"{'='*60}")
    
    def status(self, pool_name: Optional[str] = None, verbose: bool = True) -> Dict:
        """
        Get status of workers and deployment.
        
        Args:
            pool_name: Name of worker pool to check
            verbose: Print status messages
            
        Returns:
            Status dictionary
        """
        if verbose:
            print(f"\n{'='*60}")
            print(f"MapReduce Cluster Status")
            print(f"{'='*60}")
        
        # Check deployment
        manifest = self.deployer.get_latest_manifest()
        if manifest and verbose:
            print(f"\nLatest Deployment:")
            print(f"  ID:        {manifest['deployment_id']}")
            print(f"  Timestamp: {manifest['timestamp']}")
            print(f"  Files:     {manifest['file_count']}")
        
        # Check workers
        if pool_name:
            worker_status = self.worker_manager.get_worker_status(pool_name)
            
            if verbose:
                print(f"\nWorker Pool: {pool_name}")
                for host, info in worker_status.items():
                    status_icon = "✓" if info['status'] == 'running' else "✗"
                    pid_str = f"PID: {info['pid']}" if info['pid'] else "no process"
                    print(f"  {status_icon} {host:30} {pid_str}")
                
                running = sum(1 for info in worker_status.values() if info['status'] == 'running')
                print(f"\n  Running: {running}/{len(worker_status)}")
        
        return {
            'deployment': manifest,
            'workers': worker_status if pool_name else {}
        }
