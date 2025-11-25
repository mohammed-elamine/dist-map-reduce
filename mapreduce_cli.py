#!/usr/bin/env python3
"""
MapReduce CLI - Single entry point for deployment and execution.

This CLI provides commands for:
- Deploying code to NFS
- Managing remote workers
- Running MapReduce jobs
- Checking cluster status
- Cleaning remote directories

Usage:
    python mapreduce_cli.py run -p medium configs/job.json
    python mapreduce_cli.py deploy
    python mapreduce_cli.py launch -p test
    python mapreduce_cli.py stop -p all
    python mapreduce_cli.py status -p medium
    python mapreduce_cli.py clean -p test
"""

import argparse
import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent))

from mapreduce.deployment.config import DeploymentConfig
from mapreduce.deployment.deployer import Deployer
from mapreduce.deployment.worker_manager import WorkerManager
from mapreduce.deployment.orchestrator import Orchestrator
from mapreduce.port_registry import PortRegistry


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

# Optional: Worker discovery requires additional dependencies
try:
    from mapreduce.deployment.worker_discovery import WorkerDiscovery, prompt_user_for_workers
    WORKER_DISCOVERY_AVAILABLE = True
except ImportError:
    WORKER_DISCOVERY_AVAILABLE = False
    WorkerDiscovery = None
    prompt_user_for_workers = None


def cmd_deploy(args):
    """Deploy code to NFS."""
    config = DeploymentConfig(args.config)
    
    # If target host specified, use it; otherwise Deployer will use default from config
    target_host = args.target_host if hasattr(args, 'target_host') else None
    deployer = Deployer(config, target_host=target_host)
    
    manifest = deployer.deploy(verbose=True)
    
    if args.verify:
        print()
        deployer.verify_deployment(verbose=True)
    
    return 0


def cmd_clean(args):
    """Clean remote NFS directories to free space."""
    config = DeploymentConfig(args.config)
    
    print(f"\n{'='*60}")
    print(f"Cleaning Remote NFS Directories")
    print(f"{'='*60}")
    
    # Get any available worker host to execute cleanup
    workers = None
    if args.pool:
        workers = config.get_worker_pool(args.pool)
    else:
        # Try to find last launched workers
        worker_manager = WorkerManager(config)
        workers = worker_manager.get_last_launched_workers()
    
    if not workers:
        print("\n❌ No workers found. Specify a pool with -p or launch workers first.")
        print("\nTip: python mapreduce_cli.py clean -p test")
        return 1
    
    # Use first worker as target for SSH commands
    target_host = workers[0]
    
    # Directories to clean (depends on flags)
    directories_to_clean = {}
    
    if args.logs_only:
        # Only clean logs directory
        directories_to_clean['logs'] = config.logs_dir
    else:
        # Clean logs and deployment by default
        directories_to_clean['logs'] = config.logs_dir
        directories_to_clean['deployment'] = config.deployment_dir
        
        # Only include experiments if explicitly requested
        if args.include_experiments:
            directories_to_clean['experiments'] = config.experiments_dir if hasattr(config, 'experiments_dir') else None
    
    print(f"\nTarget Host: {target_host}")
    print(f"\nDirectories to clean:")
    
    items_to_clean = []
    for name, path in directories_to_clean.items():
        if path:
            print(f"  • {name:15} {path}")
            items_to_clean.append((name, path))
    
    # Show what's being preserved
    if args.logs_only:
        print(f"\n💾 Deployment and experiments directories will be preserved")
    elif not args.include_experiments:
        print(f"\n💾 Experiments directory will be preserved (use --include-experiments to clean it)")
    
    # Safety check: Warn if workers are running
    print(f"\n🔍 Checking for running workers...")
    worker_status = worker_manager.get_worker_status(pool_name=None)
    running_workers = []
    for host, info in worker_status.items():
        workers = info.get('workers', [])
        for worker in workers:
            if worker.get('status') == 'running':
                running_workers.append({
                    'host': host,
                    'pid': worker.get('pid'),
                    'port': worker.get('port')
                })
    
    if running_workers and 'logs' in directories_to_clean:
        print(f"\n⚠️  WARNING: {len(running_workers)} worker(s) are currently running!")
        print(f"   Cleaning logs while workers are running can cause:")
        print(f"   • Loss of active log data")
        print(f"   • Deletion of port_registry.json (workers won't be discoverable)")
        print(f"   • Potential worker confusion")
        print(f"\n💡 Recommendation: Stop workers first with:")
        print(f"   python mapreduce_cli.py stop --last")
        
        if not args.yes:
            print(f"\nRunning workers:")
            for w in running_workers[:5]:  # Show first 5
                print(f"  • {w['host']} - PID: {w['pid']}, Port: {w['port']}")
            if len(running_workers) > 5:
                print(f"  ... and {len(running_workers) - 5} more")
            
            response = input(f"\nContinue cleaning anyway? (yes/no): ")
            if response.lower() not in ['yes', 'y']:
                print("✗ Cleanup cancelled")
                return 0
        else:
            print(f"\n⚠️  Continuing with cleanup (--yes flag provided)")
    
    # Confirm with user unless --yes flag
    if not args.yes and not running_workers:
        print(f"\n⚠️  WARNING: This will delete all files in the above directories!")
        response = input("\nProceed with cleanup? (yes/no): ")
        if response.lower() not in ['yes', 'y']:
            print("✗ Cleanup cancelled")
            return 0
    
    # Execute cleanup via SSH
    from mapreduce.deployment.deployer import Deployer
    deployer = Deployer(config, target_host=target_host)
    
    print(f"\n{'─'*60}")
    print("Cleaning directories...")
    print(f"{'─'*60}")
    
    cleaned_count = 0
    failed_count = 0
    
    for name, path in items_to_clean:
        print(f"\n[{name}] {path}")
        
        # Check if directory exists
        check_cmd = f"[ -d {path} ] && echo EXISTS || echo NOTEXISTS"
        returncode, stdout, stderr = deployer._run_ssh_command(check_cmd)
        
        if "NOTEXISTS" in stdout:
            print(f"  ℹ️  Directory does not exist, skipping...")
            continue
        
        # Clean directory contents (but keep directory itself)
        if args.clean_all:
            # Remove entire directory
            clean_cmd = f"rm -rf {path}"
            success_msg = "Removed directory"
        else:
            # Remove contents but keep directory structure
            # Use find to avoid zsh glob issues with hidden files
            clean_cmd = f"find {path} -mindepth 1 -delete"
            success_msg = "Cleaned contents"
        
        returncode, stdout, stderr = deployer._run_ssh_command(clean_cmd)
        
        if returncode == 0:
            print(f"  ✓ {success_msg}")
            cleaned_count += 1
        else:
            print(f"  ✗ Failed: {stderr}")
            failed_count += 1
    
    # Summary
    print(f"\n{'='*60}")
    print(f"Cleanup Summary")
    print(f"{'='*60}")
    print(f"Cleaned:  {cleaned_count} directories")
    print(f"Failed:   {failed_count} directories")
    
    if cleaned_count > 0:
        print(f"\n✓ Remote directories cleaned successfully")
        print(f"  You can now run new tests from scratch on a clean setup")
    
    return 0 if failed_count == 0 else 1


def cmd_launch(args):
    """Launch workers on remote hosts."""
    config = DeploymentConfig(args.config)
    worker_manager = WorkerManager(config)
    
    # Check if dynamic worker selection is requested
    if args.num_workers:
        # Check if worker discovery is available
        if not WORKER_DISCOVERY_AVAILABLE:
            print("\n❌ Worker discovery requires additional dependencies")
            print("Install them with: pip install requests beautifulsoup4")
            return 1
        
        # Use dynamic worker discovery
        discovery = WorkerDiscovery(ssh_user=config.ssh_user, ssh_opts=config.ssh_opts)
        
        print(f"\n{'='*60}")
        print(f"Dynamic Worker Discovery")
        print(f"{'='*60}")
        
        try:
            # Request extra machines: N job workers + 1 monitoring + 2N backups
            # This ensures we have backups for both monitoring and job workers
            total_requested = args.num_workers * 3 + 1  # N*2 (job+backup) + N (extra backup) + 1 (monitoring)
            
            workers, available = discovery.get_workers(
                num_workers=total_requested,
                prefer_no_sessions=True,
                verbose=True
            )
            
            print(f"\nRequested: {args.num_workers} job workers + 1 monitoring worker")
            print(f"Total machines needed: {args.num_workers + 1} (primary) + {args.num_workers * 2} (backups) = {total_requested}")
            print(f"Available: {len(workers)} machines")
            
            if len(workers) < args.num_workers + 1:
                # Not even enough for primary workers
                print(f"\n⚠️  WARNING: Only {len(workers)} machines available, need at least {args.num_workers + 1}")
                if not args.yes:
                    proceed = prompt_user_for_workers(args.num_workers + 1, available)
                    if not proceed:
                        print("\n✗ Aborted")
                        return 1
            elif len(workers) < total_requested:
                # Have primaries but limited backups
                backup_count = len(workers) - (args.num_workers + 1)
                print(f"\n⚠️  Limited backup machines: {backup_count} (recommended: {args.num_workers * 2})")
                
            print(f"\n✓ Proceeding with {len(workers)} machines ({args.num_workers} job + 1 monitoring + {len(workers) - args.num_workers - 1} backup)")
            
            # Deploy code to first discovered worker (unless skipped)
            if not args.skip_deploy:
                print("\n📦 Deploying code to workers...")
                deployer = Deployer(config, target_host=workers[0])
                deployer.deploy(verbose=True)
                print("✅ Deployment complete\n")
            else:
                print("⚠️  Skipping deployment (using existing code on workers)\n")
            
            # Launch dynamically discovered workers
            print(f"\n{'─'*60}")
            print("Launching Workers")
            print(f"{'─'*60}")
            
            results = worker_manager.launch_workers_by_hostnames(
                hostnames=workers,
                num_workers=args.num_workers,
                kill_existing=args.kill_existing,
                verbose=True
            )
            
        except Exception as e:
            print(f"\n❌ Worker discovery failed: {e}")
            return 1
    else:
        # Deploy code first for predefined pool (unless skipped)
        if not args.skip_deploy:
            print("\n📦 Deploying code to workers...")
            deployer = Deployer(config)
            deployer.deploy(verbose=True)
            print("✅ Deployment complete\n")
        else:
            print("⚠️  Skipping deployment (using existing code on workers)\n")
        
        # Use predefined pool
        results = worker_manager.launch_workers(
            pool_name=args.pool,
            kill_existing=args.kill_existing,
            verbose=True
        )
    
    # Check if any workers are healthy
    healthy = sum(1 for info in results.values() if info['status'] == 'running')
    return 0 if healthy > 0 else 1


def cmd_stop(args):
    """Stop workers on remote hosts."""
    config = DeploymentConfig(args.config)
    worker_manager = WorkerManager(config)
    
    # Query remote port registry (on NFS) to see which workers are actually running
    print("\n📡 Querying remote port registry...")
    registry_data = _query_remote_registry(config, force_refresh=True)
    
    if not registry_data:
        print("⚠️  No workers found in remote registry")
        print("\n💡 Tip: Use 'status' to see what workers are running")
        return 0
    
    print(f"✓ Found {len(registry_data)} registered worker(s)")
    
    # Convert registry data to list of workers with detailed info
    workers_to_stop = []
    for worker_id, info in registry_data.items():
        workers_to_stop.append({
            'hostname': info['hostname'],
            'port': info['port'],
            'pid': info.get('pid'),
            'worker_type': info.get('worker_type', 'job'),
            'worker_id': worker_id
        })
    
    # Parse PID filter if provided
    pid_filter = None
    if hasattr(args, 'pid') and args.pid:
        try:
            # Format: hostname:pid1,pid2,pid3
            if ':' not in args.pid:
                print(f"\n❌ Invalid --pid format. Use: hostname:pid or hostname:pid1,pid2")
                return 1
            
            host, pids_str = args.pid.split(':', 1)
            pids = [int(p.strip()) for p in pids_str.split(',')]
            
            # Filter workers_to_stop by hostname and PIDs
            workers_to_stop = [
                w for w in workers_to_stop 
                if w['hostname'] == host and w['pid'] in pids
            ]
            
            print(f"\n⚠️  Selective stop: {host} PIDs {pids}")
            
            if not workers_to_stop:
                print(f"❌ No matching workers found")
                return 1
                
        except ValueError as e:
            print(f"\n❌ Invalid --pid format: {e}")
            print("Use: hostname:pid or hostname:pid1,pid2")
            return 1
    
    # Show what will be stopped
    print(f"\n🛑 Workers to stop:")
    monitoring_count = sum(1 for w in workers_to_stop if w['worker_type'] == 'monitoring')
    job_count = len(workers_to_stop) - monitoring_count
    
    if monitoring_count > 0:
        print(f"  🔍 Monitoring workers: {monitoring_count}")
        for w in [x for x in workers_to_stop if x['worker_type'] == 'monitoring']:
            print(f"      {w['hostname']}  PID: {w['pid']}  Port: {w['port']}")
    
    if job_count > 0:
        print(f"  ⚙️  Job workers: {job_count}")
        for w in [x for x in workers_to_stop if x['worker_type'] != 'monitoring']:
            print(f"      {w['hostname']}  PID: {w['pid']}  Port: {w['port']}")
    
    # Build hostname->PIDs mapping for worker_manager
    # Normalize hostnames to ensure SSH connectivity
    host_to_pids = {}
    for worker in workers_to_stop:
        host = normalize_hostname(worker['hostname'])
        pid = worker['pid']
        if host not in host_to_pids:
            host_to_pids[host] = []
        host_to_pids[host].append(pid)
    
    # Extract unique normalized hostnames for stop_workers call
    hostnames = list(host_to_pids.keys())
    
    # Stop the workers using their actual PIDs
    print(f"\n{'─'*60}")
    print("Stopping workers...")
    print(f"{'─'*60}")
    
    stopped = worker_manager.stop_workers(hostnames, pids=host_to_pids, verbose=True)
    
    # Explicit registry cleanup: verify workers are actually stopped
    # This ensures stale entries are removed even if signal handlers failed
    import time
    time.sleep(1)  # Give extra time for cleanup
    
    print(f"\n🧹 Verifying cleanup...")
    
    # Query remote registry again to see what's left
    registry_after = _query_remote_registry(config, force_refresh=True)
    
    if not registry_after:
        print(f"✓ Registry is empty - all workers stopped cleanly")
        return 0
    
    # Check for stale entries (workers that were supposed to stop but still in registry)
    stale_workers = []
    
    for worker in workers_to_stop:
        worker_id = f"{worker['hostname']}:{worker['port']}"
        # Check if worker still in registry
        still_exists = worker_id in registry_after
        
        if still_exists:
            # Worker is still registered - check if process actually stopped
            host = worker['hostname']
            port = worker['port']
            pid = worker['pid']
            
            # Check if process is still alive
            import subprocess
            check_cmd = f"kill -0 {pid} 2>/dev/null && echo ALIVE || echo DEAD"
            ssh_opts = config.ssh_opts.split() if config.ssh_opts else []
            ssh_cmd = ['ssh', *ssh_opts, f'{config.ssh_user}@{host}', check_cmd]
            
            try:
                result = subprocess.run(ssh_cmd, capture_output=True, text=True, timeout=5)
                if "DEAD" in result.stdout:
                    # Process is dead but registry entry remains
                    stale_workers.append(worker)
            except:
                # Assume stale if we can't verify
                stale_workers.append(worker)
    
    # Remove stale entries using remote SSH-based cleanup
    if stale_workers:
        print(f"\n🧹 Cleaning up {len(stale_workers)} stale registry entries...")
        # Use PortRegistry with remote SSH access
        ssh_config = {
            'user': config.ssh_user,
            'opts': config.ssh_opts
        }
        registry = PortRegistry(
            registry_dir=config.registry_dir, 
            is_remote=True,
            from_scheduler=True,
            ssh_config=ssh_config
        )
        
        # Batch remove all stale entries at once (more efficient)
        worker_ids_to_remove = [w['worker_id'] for w in stale_workers]
        removal_results = registry.unregister_worker_remote(worker_ids_to_remove)
        
        # Report results
        success_count = 0
        for worker in stale_workers:
            worker_id = worker['worker_id']
            if removal_results.get(worker_id, False):
                print(f"  ✓ Removed: {worker['hostname']} PID:{worker['pid']} Port:{worker['port']} ({worker['worker_type']})")
                success_count += 1
            else:
                print(f"  ✗ Failed to remove: {worker['hostname']} PID:{worker['pid']} Port:{worker['port']} ({worker['worker_type']})")
        
        print(f"\n✓ Stopped {stopped} workers and cleaned {success_count}/{len(stale_workers)} stale entries")
    else:
        remaining = len(registry_after)
        if remaining > 0:
            print(f"\n⚠️  {remaining} worker(s) still in registry - they may have failed to unregister")
            print(f"    Run 'status' to check, or manually clean with registry tools")
        else:
            print(f"\n✓ All workers stopped and unregistered cleanly")
    
    return 0


def cmd_run(args):
    """Run complete MapReduce workflow."""
    config = DeploymentConfig(args.config)
    
    try:
        # Handle dynamic worker discovery
        if args.num_workers:
            if not WORKER_DISCOVERY_AVAILABLE:
                print("\n❌ Worker discovery requires additional dependencies")
                print("Install them with: pip install requests beautifulsoup4")
                return 1
            
            # Discover workers dynamically
            discovery = WorkerDiscovery(ssh_user=config.ssh_user, ssh_opts=config.ssh_opts)
            
            print(f"\n{'='*60}")
            print(f"Dynamic Worker Discovery")
            print(f"{'='*60}")
            
            # Request extra machines: N job workers + 1 monitoring + 2N backups
            total_requested = args.num_workers * 3 + 1
            
            workers, available = discovery.get_workers(
                num_workers=total_requested,
                prefer_no_sessions=True,
                verbose=True
            )
            
            print(f"\nRequested: {args.num_workers} job workers + 1 monitoring worker")
            print(f"Total machines needed: {args.num_workers + 1} (primary) + {args.num_workers * 2} (backups) = {total_requested}")
            print(f"Available: {len(workers)} machines")
            
            if len(workers) < args.num_workers + 1:
                print(f"\n⚠️  WARNING: Only {len(workers)} machines available, need at least {args.num_workers + 1}")
                if not args.yes:
                    proceed = prompt_user_for_workers(args.num_workers + 1, available)
                    if not proceed:
                        print("\n✗ Aborted")
                        return 1
            elif len(workers) < total_requested:
                backup_count = len(workers) - (args.num_workers + 1)
                print(f"\n⚠️  Limited backup machines: {backup_count} (recommended: {args.num_workers * 2})")
                
            print(f"\n✓ Proceeding with {len(workers)} machines ({args.num_workers} job + 1 monitoring + {len(workers) - args.num_workers - 1} backup)")
            
            # Use first discovered worker as deployment target
            target_host = workers[0] if workers else None
            orchestrator = Orchestrator(config, target_host=target_host)
            
            # Run with dynamic workers - pass discovery object for retries
            result = orchestrator.run_with_dynamic_workers(
                job_config=args.job_config,
                worker_hostnames=workers,
                num_workers=args.num_workers,
                skip_deploy=args.skip_deploy,
                skip_launch=args.skip_launch,
                keep_workers=args.keep_workers,
                notes=args.notes or "",
                verbose=True,
                discovery=discovery  # Pass discovery for fresh candidate fetching on retry
            )
        else:
            # Run with predefined pool - let orchestrator use default from pool
            orchestrator = Orchestrator(config)
            
            # Run with predefined pool
            result = orchestrator.run(
                job_config=args.job_config,
                pool_name=args.pool,
                skip_deploy=args.skip_deploy,
                skip_launch=args.skip_launch,
                keep_workers=args.keep_workers,
                notes=args.notes or "",
                verbose=True
            )
        
        return 0 if result['status'] == 'success' else 1
        
    except Exception as e:
        print(f"\n❌ Error: {e}")
        return 1


def _query_remote_registry(config: DeploymentConfig, force_refresh: bool = False) -> dict:
    """
    Query remote port registry via SSH by reading the file directly.
    
    The registry file is on NFS shared storage, so all workers see the same file.
    We SSH to any worker and read the file directly (not via socket communication).
    
    Args:
        config: Deployment configuration
        force_refresh: Not used for SSH (always gets fresh data)
        
    Returns:
        Dictionary of registry data (worker_id -> info)
    """
    import json
    import subprocess
    from pathlib import Path
    
    # Get registry file path on remote NFS
    registry_file = Path(config.logs_dir) / "port_registry" / "worker_ports.json"
    
    # Get any worker hostname to SSH to
    # Try to get from last launched workers, or use any configured worker
    try:
        worker_manager = WorkerManager(config)
        workers = worker_manager.get_last_launched_workers()
        
        if not workers:
            # Try to get from worker pools
            pools = config.get_worker_pools()
            if pools:
                # Get first pool's first worker
                first_pool = next(iter(pools.values()))
                if isinstance(first_pool, dict) and 'workers' in first_pool:
                    workers = first_pool['workers']
        
        if not workers:
            return {}
        
        # Use first worker to read the registry
        target_host = workers[0]
        
        # SSH command to read the registry file
        ssh_cmd = [
            'ssh',
            f'{config.ssh_user}@{target_host}',
            f'cat {registry_file}'
        ]
        
        result = subprocess.run(
            ssh_cmd,
            capture_output=True,
            text=True,
            timeout=10
        )
        
        if result.returncode == 0 and result.stdout.strip():
            registry_data = json.loads(result.stdout)
            return registry_data
        else:
            return {}
            
    except Exception as e:
        # Failed to query registry
        return {}


def _update_local_metadata_with_registry(config: DeploymentConfig, registry_data: dict):
    """
    Update local workers_dynamic.json with actual ports from registry.
    
    Args:
        config: Deployment configuration
        registry_data: Registry data from remote port registry
    """
    import json
    import os
    from pathlib import Path
    
    # Find the local metadata file
    local_logs_dir = Path(config.local_workspace) / "logs" / "worker_configs"
    
    if not local_logs_dir.exists():
        return
    
    # Find most recent worker config file
    worker_configs = list(local_logs_dir.glob('workers_*.json'))
    if not worker_configs:
        return
    
    # Get most recently modified config
    latest_config = max(worker_configs, key=lambda p: p.stat().st_mtime)
    
    try:
        # Load existing config
        with open(latest_config, 'r') as f:
            worker_config = json.load(f)
        
        # Normalize hostname helper
        def normalize_hostname(hostname: str) -> str:
            """Extract short hostname (tp-1a201-22.enst.fr → tp-1a201-22)"""
            return hostname.split('.')[0] if '.' in hostname else hostname
        
        # Update port_actual for each worker
        if 'info' in worker_config:
            updated_count = 0
            for host, host_info in worker_config['info'].items():
                short_host = normalize_hostname(host)
                
                # Find matching workers in registry
                matching_workers = []
                for worker_id, reg_info in registry_data.items():
                    if normalize_hostname(reg_info.get('hostname', '')) == short_host:
                        matching_workers.append(reg_info)
                
                if matching_workers:
                    # Use the most recently registered worker
                    latest_worker = max(matching_workers, 
                                      key=lambda w: w.get('registered_at', 0))
                    actual_port = latest_worker.get('port')
                    actual_pid = latest_worker.get('pid')
                    
                    if actual_port:
                        host_info['port_actual'] = actual_port
                        updated_count += 1
                    if actual_pid:
                        host_info['pid'] = actual_pid
            
            # Save updated config
            with open(latest_config, 'w') as f:
                json.dump(worker_config, f, indent=2)
            
            if updated_count > 0:
                print(f"✓ Updated {updated_count} worker port(s) in {latest_config.name}")
        
    except (json.JSONDecodeError, IOError) as e:
        # Non-critical error
        pass


def cmd_status(args):
    """Check cluster status."""
    config = DeploymentConfig(args.config)
    worker_manager = WorkerManager(config)
    
    print(f"\n{'='*60}")
    print(f"MapReduce Cluster Status")
    print(f"{'='*60}")
    
    # Query remote port registry first to get actual ports
    refresh_msg = " (forcing refresh)" if args.refresh else ""
    print(f"\n📡 Querying remote port registry{refresh_msg}...")
    registry_data = _query_remote_registry(config, force_refresh=args.refresh)
    
    if registry_data:
        print(f"✓ Found {len(registry_data)} registered worker(s)")
        # Update local metadata with registry data
        _update_local_metadata_with_registry(config, registry_data)
    else:
        print("⚠️  Could not access remote registry (workers may not be running)")
    
    # Check for workers
    if args.pool:
        # Check specific pool
        try:
            worker_status = worker_manager.get_worker_status(args.pool)
            print(f"\nWorker Pool: {args.pool}")
        except KeyError as e:
            print(f"\n❌ {e}")
            return 1
    else:
        # Check last launched workers (from dynamic discovery or pool)
        workers = worker_manager.get_last_launched_workers()
        if not workers:
            print("\n❌ No active workers found")
            print("\nTip: Launch workers first using:")
            print("  python mapreduce_cli.py launch -n <num>  # Dynamic discovery")
            print("  python mapreduce_cli.py launch -p <pool> # Predefined pool")
            return 1
        
        # Get status for last launched workers
        worker_status = worker_manager.get_worker_status(pool_name=None)
        print(f"\nLast Launched Workers ({len(workers)} total):")
    
    if not worker_status:
        print("\n❌ No workers to check")
        return 1
    
    # Separate workers by type from registry data
    monitoring_workers = []
    job_workers = []
    
    if registry_data:
        for worker_id, worker_info in registry_data.items():
            worker_type = worker_info.get('worker_type', 'job')
            if worker_type == 'monitoring':
                monitoring_workers.append({
                    'hostname': worker_info['hostname'],
                    'port': worker_info['port'],
                    'pid': worker_info.get('pid', '?'),
                    'worker_id': worker_id
                })
            else:
                job_workers.append({
                    'hostname': worker_info['hostname'],
                    'port': worker_info['port'],
                    'pid': worker_info.get('pid', '?'),
                    'worker_id': worker_id
                })
    
    # Display monitoring workers
    if monitoring_workers:
        print(f"\n🔍 Monitoring Workers ({len(monitoring_workers)}):")
        for mw in monitoring_workers:
            print(f"  ✓ {mw['hostname']:30} PID: {mw['pid']:6}  Port: {mw['port']}")
    else:
        print(f"\n🔍 Monitoring Workers: None (scheduler will use SSH fallback)")
    
    # Display job workers
    print(f"\n⚙️  Job Workers:")
    
    # Group job workers by host
    workers_by_host = {}
    for jw in job_workers:
        host = jw['hostname']
        if host not in workers_by_host:
            workers_by_host[host] = []
        workers_by_host[host].append(jw)
    
    if workers_by_host:
        total_workers = len(job_workers)
        running_workers = len(job_workers)  # All in registry are assumed running
        
        for host, workers in sorted(workers_by_host.items()):
            count = len(workers)
            print(f"  ✓ {host:30} ({count} worker{'s' if count != 1 else ''})")
            
            # Show details for each worker
            for worker in workers:
                pid = worker.get('pid', '?')
                port = worker.get('port', '?')
                print(f"      → PID: {pid:6}  Port: {port}")
        
        print(f"\n  Running: {running_workers}/{total_workers}")
    else:
        print(f"  ✗ No job workers running")
        running_workers = 0
        total_workers = 0
    
    # Show helpful message if all workers are stopped
    if running_workers == 0:
        print(f"\n💡 Tip: All workers are stopped. Launch new workers with:")
        print(f"  python mapreduce_cli.py launch -n <num>  # Dynamic discovery")
        print(f"  python mapreduce_cli.py launch -p <pool> # Predefined pool")
    
    return 0


def cmd_pools(args):
    """List available worker pools."""
    config = DeploymentConfig(args.config)
    
    print(f"\n{'='*60}")
    print(f"Available Worker Pools")
    print(f"{'='*60}")
    
    pools = config.get_worker_pools()
    
    # Filter out non-pool entries (like "_comment")
    valid_pools = {name: data for name, data in pools.items() 
                   if isinstance(data, dict) and 'workers' in data}
    
    if not valid_pools:
        print("\n❌ No worker pools configured")
        print("\nTip: Worker pools are not required when using dynamic discovery (-n flag)")
        print("To use predefined pools, add them to your deployment_config.json")
        return 1
    
    for name, data in valid_pools.items():
        workers = data['workers']
        desc = data.get('description', '')
        print(f"\n{name}:")
        print(f"  Description: {desc}")
        print(f"  Workers:     {len(workers)}")
        if args.verbose:
            for worker in workers:
                print(f"    - {worker}")
    
    return 0


def cmd_discover(args):
    """Discover available machines from TP website."""
    if not WORKER_DISCOVERY_AVAILABLE:
        print("\n❌ Worker discovery requires additional dependencies")
        print("Install them with: pip install requests beautifulsoup4")
        return 1
    
    config = DeploymentConfig(args.config)
    discovery = WorkerDiscovery(ssh_user=config.ssh_user, ssh_opts=config.ssh_opts)
    
    try:
        if args.num:
            # Get specific number of workers (including backups)
            # Request extra: N job workers + 1 monitoring + 2N backups
            total_requested = args.num * 3 + 1
            
            workers, available = discovery.get_workers(
                num_workers=total_requested,
                prefer_no_sessions=not args.allow_sessions,
                verbose=True
            )
            
            print(f"\nRequested: {args.num} job workers + 1 monitoring worker + backups")
            print(f"Total: {total_requested} machines (including {args.num * 2} backups)")
            
            if len(workers) < args.num + 1:
                print(f"\n⚠️  Only {len(workers)} machines available, need at least {args.num + 1} (primary)")
            elif len(workers) < total_requested:
                backup_count = len(workers) - (args.num + 1)
                print(f"\n⚠️  Limited backups: {backup_count} available (recommended: {args.num * 2})")
            
            print(f"\nSelected workers:")
            for i, worker in enumerate(workers, 1):
                print(f"  {i}. {worker}")
        else:
            # List all machines
            discovery.list_all_machines(verbose=True)
        
        return 0
        
    except Exception as e:
        print(f"\n❌ Error: {e}")
        print("\nMake sure you have the required dependencies:")
        print("  pip install requests beautifulsoup4")
        return 1


def main():
    """Main CLI entry point."""
    parser = argparse.ArgumentParser(
        description='MapReduce deployment and execution CLI',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run complete workflow on medium pool
  %(prog)s run -p medium configs/job.json
  
  # Run complete workflow with 10 dynamically discovered workers
  %(prog)s run -n 10 configs/job.json
  
  # Deploy code only
  %(prog)s deploy
  
  # Launch 5 workers dynamically (discovers from TP website)
  %(prog)s launch -n 5
  
  # Launch workers on test pool
  %(prog)s launch -p test
  
  # Discover available machines
  %(prog)s discover
  
  # Find 10 specific workers
  %(prog)s discover -n 10
  
  # Stop last launched workers (pool or dynamic)
  %(prog)s stop --last
  
  # Stop specific pool
  %(prog)s stop -p medium
  
  # Stop all workers (pools + dynamic)
  %(prog)s stop --all
  
  # Check status of medium pool
  %(prog)s status -p medium
  
  # List available pools
  %(prog)s pools
        """
    )
    
    parser.add_argument(
        '--config',
        help='Path to deployment_config.json (default: auto-detect)',
        default=None
    )
    
    subparsers = parser.add_subparsers(dest='command', help='Command to execute')
    
    # Deploy command
    deploy_parser = subparsers.add_parser(
        'deploy',
        help='Deploy code to NFS'
    )
    deploy_parser.add_argument(
        '--verify',
        action='store_true',
        help='Verify deployment after copying'
    )
    deploy_parser.add_argument(
        '--target-host',
        help='Target SSH host for deployment (default: first worker from first pool)'
    )
    
    # Launch command
    launch_parser = subparsers.add_parser(
        'launch',
        help='Launch workers on remote hosts'
    )
    launch_group = launch_parser.add_mutually_exclusive_group(required=True)
    launch_group.add_argument(
        '-p', '--pool',
        help='Worker pool name (e.g., test, small, medium, large)'
    )
    launch_group.add_argument(
        '-n', '--num-workers',
        type=int,
        help='Number of workers to discover dynamically from TP website'
    )
    launch_parser.add_argument(
        '--kill-existing',
        action='store_true',
        help='Kill existing workers before launching'
    )
    launch_parser.add_argument(
        '-y', '--yes',
        action='store_true',
        help='Auto-accept if fewer workers available than requested'
    )
    launch_parser.add_argument(
        '--skip-deploy',
        action='store_true',
        help='Skip automatic code deployment before launching (use existing code on workers)'
    )
    
    # Stop command
    stop_parser = subparsers.add_parser(
        'stop',
        help='Stop workers on remote hosts'
    )
    stop_group = stop_parser.add_mutually_exclusive_group(required=True)
    stop_group.add_argument(
        '-p', '--pool',
        help='Worker pool name (e.g., test, small, medium, large)'
    )
    stop_group.add_argument(
        '--last',
        action='store_true',
        help='Stop last launched workers (pool or dynamic)'
    )
    stop_group.add_argument(
        '--all',
        action='store_true',
        help='Stop all workers (predefined pools + last launched dynamic workers)'
    )
    stop_parser.add_argument(
        '--pid',
        help='Stop specific worker by PID (format: hostname:pid or hostname:pid1,pid2)'
    )
    
    # Run command
    run_parser = subparsers.add_parser(
        'run',
        help='Run complete MapReduce workflow'
    )
    run_parser.add_argument(
        'job_config',
        help='Path to job configuration JSON'
    )
    run_group = run_parser.add_mutually_exclusive_group(required=True)
    run_group.add_argument(
        '-p', '--pool',
        help='Worker pool name'
    )
    run_group.add_argument(
        '-n', '--num-workers',
        type=int,
        help='Number of workers to discover dynamically from TP website'
    )
    run_parser.add_argument(
        '--skip-deploy',
        action='store_true',
        help='Skip deployment step'
    )
    run_parser.add_argument(
        '--skip-launch',
        action='store_true',
        help='Skip worker launch step'
    )
    run_parser.add_argument(
        '--keep-workers',
        action='store_true',
        help='Keep workers running after job'
    )
    run_parser.add_argument(
        '--notes',
        help='Optional notes about this run'
    )
    run_parser.add_argument(
        '-y', '--yes',
        action='store_true',
        help='Auto-accept if fewer workers available than requested (for -n mode)'
    )
    
    # Status command
    status_parser = subparsers.add_parser(
        'status',
        help='Check cluster status'
    )
    status_parser.add_argument(
        '-p', '--pool',
        help='Worker pool name to check (optional)'
    )
    status_parser.add_argument(
        '--refresh',
        action='store_true',
        help='Force refresh registry cache (query workers for latest data)'
    )
    
    # Pools command
    pools_parser = subparsers.add_parser(
        'pools',
        help='List available worker pools'
    )
    pools_parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help='Show detailed worker list'
    )
    
    # Discover command
    discover_parser = subparsers.add_parser(
        'discover',
        help='Discover available machines from TP website'
    )
    discover_parser.add_argument(
        '-n', '--num',
        type=int,
        help='Number of workers to find (if not specified, lists all)'
    )
    discover_parser.add_argument(
        '--allow-sessions',
        action='store_true',
        help='Allow machines with active sessions'
    )
    
    # Clean command
    clean_parser = subparsers.add_parser(
        'clean',
        help='Clean remote NFS directories to free space'
    )
    clean_parser.add_argument(
        '-p', '--pool',
        help='Worker pool to use for SSH access (optional, will use last launched if not specified)'
    )
    clean_parser.add_argument(
        '-y', '--yes',
        action='store_true',
        help='Auto-confirm cleanup without prompting'
    )
    clean_parser.add_argument(
        '--clean-all',
        action='store_true',
        help='Remove entire directories (default: only clean contents)'
    )
    clean_parser.add_argument(
        '--include-experiments',
        action='store_true',
        help='Also clean experiments directory (default: keep experiments for analysis)'
    )
    clean_parser.add_argument(
        '--logs-only',
        action='store_true',
        help='Only clean logs directory (skip deployment and experiments)'
    )
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return 1
    
    # Execute command
    commands = {
        'deploy': cmd_deploy,
        'launch': cmd_launch,
        'stop': cmd_stop,
        'run': cmd_run,
        'status': cmd_status,
        'pools': cmd_pools,
        'discover': cmd_discover,
        'clean': cmd_clean
    }
    
    try:
        return commands[args.command](args)
    except KeyError as e:
        print(f"❌ Error: {e}")
        return 1
    except FileNotFoundError as e:
        print(f"❌ File not found: {e}")
        return 1
    except Exception as e:
        print(f"❌ Unexpected error: {e}")
        import traceback
        traceback.print_exc()
        return 1


if __name__ == '__main__':
    sys.exit(main())
