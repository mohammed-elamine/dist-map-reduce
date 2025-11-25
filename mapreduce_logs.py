#!/usr/bin/env python3
"""
MapReduce Log Management CLI

Unified log management for local and remote MapReduce experiments.
Supports viewing, monitoring, and cleaning logs via local filesystem or SSH.

Usage:
    # Local logs
    python mapreduce_logs.py list
    python mapreduce_logs.py status WordCount_20251120_150703
    
    # Remote logs (SSH)
    python mapreduce_logs.py --remote tp-1a201-01 list
    python mapreduce_logs.py --remote tp-1a201-01 --remote-dir /nfs/shared/logs status exp_id
"""

import sys, os
import argparse
from pathlib import Path
import json
import shutil

sys.path.insert(0, str(Path(__file__).parent))

from mapreduce.log_manager import create_log_manager
from mapreduce.checkpoint import ExperimentCheckpoint


def cmd_list(args, log_manager):
    """List all experiments."""
    experiments = log_manager.list_experiments()
    
    if not experiments:
        print("No experiments found.")
        return
    
    print(f"{'ID':<30} | {'Status':<10} | {'Workers':<8} | {'Duration':<10} | {'Started':<20}")
    print("-" * 90)
    
    for exp in experiments:
        exp_id = exp.get("experiment_id", "unknown")
        status = exp.get("status", "unknown")
        workers = len(exp.get("workers", []))
        duration = exp.get("timing", {}).get("total_duration")
        duration_str = f"{duration:.2f}s" if duration else "running"
        start_time = exp.get("start_time", "")
        
        if start_time:
            try:
                from datetime import datetime
                dt = datetime.fromisoformat(start_time)
                start_str = dt.strftime("%Y-%m-%d %H:%M:%S")
            except:
                start_str = start_time[:19]
        else:
            start_str = "unknown"
        
        print(f"{exp_id:<30} | {status:<10} | {workers:<8} | {duration_str:<10} | {start_str:<20}")


def cmd_status(args, log_manager):
    """Show experiment status."""
    metadata = log_manager.get_experiment_metadata(args.experiment_id)
    
    if not metadata:
        print(f"ERROR: Experiment '{args.experiment_id}' not found.")
        return
    
    print("=" * 80)
    print(f"Experiment: {metadata.get('experiment_id')}")
    print("=" * 80)
    print(f"Job Name:     {metadata.get('job_name')}")
    print(f"Status:       {metadata.get('status')}")
    print(f"Start Time:   {metadata.get('start_time')}")
    print(f"End Time:     {metadata.get('end_time', 'N/A')}")
    print(f"Input Files:  {metadata.get('input_files', 'N/A')}")
    print(f"Output Files: {metadata.get('output_files', 'N/A')}")
    print()
    
    timing = metadata.get('timing', {})
    if timing:
        print("Timing:")
        for phase, duration in timing.items():
            print(f"  {phase:<20}: {duration:.2f}s")
        print()
    
    workers = metadata.get('workers', [])
    if workers:
        print(f"Workers ({len(workers)}):")
        print(f"  {'Idx':<5} | {'Host':<25} | {'Port':<6} | {'MAP':<10} | {'REDUCE':<10}")
        print("  " + "-" * 65)
        for w in workers:
            idx = w.get('idx', '?')
            host = w.get('host', 'unknown')
            port = w.get('port', '?')
            map_status = w.get('map_status', 'N/A') or 'N/A'
            reduce_status = w.get('reduce_status', 'N/A') or 'N/A'
            print(f"  {idx:<5} | {host:<25} | {port:<6} | {map_status:<10} | {reduce_status:<10}")
        print()
    
    errors = metadata.get('errors', [])
    if errors:
        print(f"Errors ({len(errors)}):")
        for err in errors:
            component = err.get('component', 'UNKNOWN')
            message = err.get('message', '')
            timestamp = err.get('timestamp', '')
            print(f"  [{timestamp}] {component}: {message}")
        print()


def cmd_errors(args, log_manager):
    """Show experiment errors."""
    metadata = log_manager.get_experiment_metadata(args.experiment_id)
    
    if not metadata:
        print(f"ERROR: Experiment '{args.experiment_id}' not found.")
        return
    
    errors = metadata.get('errors', [])
    
    if not errors:
        print(f"No errors found in experiment '{args.experiment_id}'.")
        return
    
    print(f"Errors in experiment '{args.experiment_id}':")
    print("=" * 80)
    for err in errors:
        component = err.get('component', 'UNKNOWN')
        message = err.get('message', '')
        timestamp = err.get('timestamp', '')
        print(f"[{timestamp}] {component}: {message}")


def cmd_show(args, log_manager):
    """Show experiment log content."""
    log_content = log_manager.get_experiment_log(args.experiment_id, args.type)
    
    if not log_content:
        print(f"ERROR: Log not found for experiment '{args.experiment_id}'.")
        return
    
    lines = log_content.strip().split('\n')
    
    if args.lines:
        lines = lines[-args.lines:]
    
    for line in lines:
        print(line)


def cmd_workers(args, log_manager):
    """List worker log files."""
    worker_logs = log_manager.list_worker_logs(args.experiment_id)
    
    if not worker_logs:
        print(f"No worker logs found for experiment '{args.experiment_id}'.")
        return
    
    print(f"Worker logs for experiment '{args.experiment_id}':")
    for filename, size in worker_logs:
        if size > 0:
            size_str = f"{size:>12} bytes"
        else:
            size_str = ""
        print(f"  {filename:<50} {size_str}")


def cmd_registry(args, log_manager):
    """Show port registry (active workers)."""
    registry_path = os.path.join(log_manager.base_log_dir, "port_registry", "worker_ports.json")
    
    try:
        content = log_manager.location.read_file(registry_path)
        registry_data = json.loads(content)
        
        if not registry_data:
            print("Port registry is empty (no workers registered)")
            return
        
        print("\n🔌 Port Registry (Active Workers)")
        print("=" * 70)
        
        for hostname, workers in sorted(registry_data.items()):
            print(f"\n📍 {hostname}:")
            for worker_id, port in sorted(workers.items()):
                print(f"   • {worker_id}: port {port}")
        
        # Count total workers
        total_workers = sum(len(workers) for workers in registry_data.values())
        print(f"\n{'─' * 70}")
        print(f"Total registered workers: {total_workers} across {len(registry_data)} host(s)")
        
    except FileNotFoundError:
        print("Port registry not found (no workers have registered yet)")
    except json.JSONDecodeError:
        print("Error: Port registry file is corrupted")
    except Exception as e:
        print(f"Error reading registry: {e}")


def cmd_clean_experiment(args, log_manager):
    """Clean specific experiments."""
    running = [eid for eid in args.experiment_ids if log_manager.is_experiment_running(eid)]
    
    if running and not args.force:
        print(f"WARNING: The following experiments appear to be running:")
        for eid in running:
            print(f"  - {eid}")
        response = input("Delete anyway? (yes/no): ")
        if response.lower() != 'yes':
            print("Cancelled.")
            return
    
    if not args.force:
        print(f"\nWill delete {len(args.experiment_ids)} experiment(s):")
        for eid in args.experiment_ids:
            print(f"  - {eid}")
        response = input("\nProceed? (yes/no): ")
        if response.lower() != 'yes':
            print("Cancelled.")
            return
    
    # Initialize checkpoint manager
    checkpoint_manager = ExperimentCheckpoint(checkpoint_dir="experiments")
    
    deleted_logs = 0
    deleted_checkpoints = 0
    
    for exp_id in args.experiment_ids:
        # Delete experiment logs
        try:
            log_manager.delete_experiment(exp_id)
            print(f"✓ Deleted logs: {exp_id}")
            deleted_logs += 1
        except Exception as e:
            print(f"✗ Failed to delete logs for {exp_id}: {e}")
        
        # Delete checkpoint if exists
        checkpoint_path = os.path.join(checkpoint_manager.checkpoint_dir, exp_id)
        if os.path.exists(checkpoint_path):
            try:
                shutil.rmtree(checkpoint_path)
                print(f"✓ Deleted checkpoint: {exp_id}")
                deleted_checkpoints += 1
            except Exception as e:
                print(f"✗ Failed to delete checkpoint for {exp_id}: {e}")
    
    print(f"\nDeleted {deleted_logs}/{len(args.experiment_ids)} experiment logs.")
    if deleted_checkpoints > 0:
        print(f"Deleted {deleted_checkpoints} checkpoint(s).")


def cmd_clean_all(args, log_manager):
    """Clean all experiments."""
    experiments = log_manager.list_experiments()
    
    if not experiments:
        print("No experiments to delete.")
        return
    
    running = [exp['experiment_id'] for exp in experiments if log_manager.is_experiment_running(exp['experiment_id'])]
    
    if running and not args.force:
        print(f"WARNING: {len(running)} experiment(s) appear to be running.")
        response = input("Delete anyway? (yes/no): ")
        if response.lower() != 'yes':
            print("Cancelled.")
            return
    
    # Initialize checkpoint manager
    checkpoint_manager = ExperimentCheckpoint(checkpoint_dir="experiments")
    checkpoints = checkpoint_manager.list_checkpoints()
    
    if not args.force:
        print(f"\nWill delete ALL {len(experiments)} experiment log(s).")
        if checkpoints:
            print(f"Will also delete {len(checkpoints)} checkpoint(s).")
        response = input("Are you sure? (yes/no): ")
        if response.lower() != 'yes':
            print("Cancelled.")
            return
    
    # Delete all experiment logs
    try:
        log_manager.delete_all_experiments()
        print(f"✓ Deleted all {len(experiments)} experiment log(s).")
    except Exception as e:
        print(f"✗ Failed to delete logs: {e}")
    
    # Delete all checkpoints
    deleted_checkpoints = 0
    for checkpoint in checkpoints:
        checkpoint_id = checkpoint['checkpoint_id']
        checkpoint_path = os.path.join(checkpoint_manager.checkpoint_dir, checkpoint_id)
        try:
            shutil.rmtree(checkpoint_path)
            deleted_checkpoints += 1
        except Exception as e:
            print(f"✗ Failed to delete checkpoint {checkpoint_id}: {e}")
    
    if deleted_checkpoints > 0:
        print(f"✓ Deleted {deleted_checkpoints} checkpoint(s).")


def cmd_clean_old(args, log_manager):
    """Clean old experiments."""
    deleted = log_manager.delete_old_experiments(args.days)
    
    if not deleted:
        print(f"No experiments older than {args.days} days.")
        return
    
    print(f"Deleted {len(deleted)} experiment log(s) older than {args.days} days:")
    for eid in deleted:
        print(f"  - {eid}")
    
    # Also delete matching checkpoints
    checkpoint_manager = ExperimentCheckpoint(checkpoint_dir="experiments")
    deleted_checkpoints = 0
    for eid in deleted:
        checkpoint_path = os.path.join(checkpoint_manager.checkpoint_dir, eid)
        if os.path.exists(checkpoint_path):
            try:
                shutil.rmtree(checkpoint_path)
                deleted_checkpoints += 1
            except Exception as e:
                print(f"✗ Failed to delete checkpoint for {eid}: {e}")
    
    if deleted_checkpoints > 0:
        print(f"\nAlso deleted {deleted_checkpoints} matching checkpoint(s).")


def cmd_clean_failed(args, log_manager):
    """Clean failed experiments."""
    deleted = log_manager.delete_failed_experiments()
    
    if not deleted:
        print("No failed experiments found.")
        return
    
    print(f"Deleted {len(deleted)} failed experiment log(s):")
    for eid in deleted:
        print(f"  - {eid}")
    
    # Also delete matching checkpoints
    checkpoint_manager = ExperimentCheckpoint(checkpoint_dir="experiments")
    deleted_checkpoints = 0
    for eid in deleted:
        checkpoint_path = os.path.join(checkpoint_manager.checkpoint_dir, eid)
        if os.path.exists(checkpoint_path):
            try:
                shutil.rmtree(checkpoint_path)
                deleted_checkpoints += 1
            except Exception as e:
                print(f"✗ Failed to delete checkpoint for {eid}: {e}")
    
    if deleted_checkpoints > 0:
        print(f"\nAlso deleted {deleted_checkpoints} matching checkpoint(s).")


def cmd_clean_worker_logs(args, log_manager):
    """Clean worker startup logs."""
    active_workers = log_manager.count_active_workers()
    
    if active_workers > 0 and not args.force:
        print(f"WARNING: Port registry shows {active_workers} registered worker(s).")
        response = input("Delete worker logs anyway? (yes/no): ")
        if response.lower() != 'yes':
            print("Cancelled.")
            return
    
    count = log_manager.delete_worker_startup_logs()
    
    if count > 0:
        print(f"✓ Deleted {count} worker log file(s).")
    else:
        print("No worker log files to delete.")


def main():
    parser = argparse.ArgumentParser(
        description="MapReduce Log Management - Local and Remote",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Local logs
  python mapreduce_logs.py list
  python mapreduce_logs.py status WordCount_20251120_150703
  python mapreduce_logs.py clean experiment WordCount_20251120_150703
  
  # Remote logs (via SSH with auto-config)
  python mapreduce_logs.py --remote tp-1a201-01 list
  python mapreduce_logs.py --remote tp-1a201-01 clean old 7
  
  # Remote logs (explicit config)
  python mapreduce_logs.py --remote tp-1a201-01 --remote-dir /nfs/shared/logs list
        """
    )
    
    # Global options
    parser.add_argument("--log-dir", default="logs", help="Local log directory (default: logs)")
    parser.add_argument("--remote", help="Remote SSH host for log access (e.g., tp-1a201-01)")
    parser.add_argument("--remote-dir", help="Remote log directory (auto-detected from deployment_config.json if omitted)")
    parser.add_argument("--ssh-user", help="SSH username (auto-detected from deployment_config.json if omitted)")
    parser.add_argument("--deployment-config", default="deployment_config.json", 
                       help="Deployment config file for remote settings (default: deployment_config.json)")
    
    subparsers = parser.add_subparsers(dest="command", help="Command to execute")
    
    # List
    subparsers.add_parser("list", help="List all experiments")
    
    # Status
    status_parser = subparsers.add_parser("status", help="Show experiment status")
    status_parser.add_argument("experiment_id")
    
    # Errors
    errors_parser = subparsers.add_parser("errors", help="Show experiment errors")
    errors_parser.add_argument("experiment_id")
    
    # Show
    show_parser = subparsers.add_parser("show", help="Show log content")
    show_parser.add_argument("experiment_id")
    show_parser.add_argument("--type", choices=["summary", "scheduler"], default="summary")
    show_parser.add_argument("--lines", type=int, help="Show last N lines")
    
    # Workers
    workers_parser = subparsers.add_parser("workers", help="List worker logs")
    workers_parser.add_argument("experiment_id")
    
    # Registry
    subparsers.add_parser("registry", help="Show port registry (active workers)")
    
    # Clean
    clean_parser = subparsers.add_parser("clean", help="Clean logs")
    clean_subparsers = clean_parser.add_subparsers(dest="clean_command")
    
    clean_exp = clean_subparsers.add_parser("experiment", help="Delete experiment(s)")
    clean_exp.add_argument("experiment_ids", nargs="+")
    clean_exp.add_argument("--force", "-f", action="store_true")
    
    clean_all = clean_subparsers.add_parser("all-experiments", help="Delete all experiments")
    clean_all.add_argument("--force", "-f", action="store_true")
    
    clean_old = clean_subparsers.add_parser("old", help="Delete old experiments")
    clean_old.add_argument("days", type=int)
    clean_old.add_argument("--force", "-f", action="store_true")
    
    clean_failed = clean_subparsers.add_parser("failed", help="Delete failed experiments")
    clean_failed.add_argument("--force", "-f", action="store_true")
    
    clean_workers = clean_subparsers.add_parser("worker-logs", help="Delete worker startup logs")
    clean_workers.add_argument("--force", "-f", action="store_true")
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return
    
    # Handle remote configuration
    remote_dir = args.remote_dir
    ssh_user = args.ssh_user
    
    if args.remote:
        # Try to load deployment config if remote-dir or ssh-user not provided
        if not remote_dir or not ssh_user:
            import os
            import json
            
            if os.path.exists(args.deployment_config):
                try:
                    with open(args.deployment_config, 'r') as f:
                        deployment_config = json.load(f)
                    
                    # Auto-detect remote directory
                    if not remote_dir:
                        remote_dir = deployment_config.get('paths', {}).get('logs_dir')
                        if remote_dir:
                            print(f"Auto-detected remote log directory: {remote_dir}")
                        else:
                            print(f"ERROR: Could not find logs_dir in {args.deployment_config}")
                            print("Please specify --remote-dir manually")
                            return
                    
                    # Auto-detect SSH user
                    if not ssh_user:
                        ssh_user = deployment_config.get('ssh_settings', {}).get('user')
                        if ssh_user:
                            print(f"Auto-detected SSH user: {ssh_user}")
                
                except Exception as e:
                    print(f"Warning: Could not load deployment config: {e}")
                    if not remote_dir:
                        print("ERROR: --remote-dir required when deployment config unavailable")
                        return
            else:
                if not remote_dir:
                    print(f"ERROR: Deployment config not found: {args.deployment_config}")
                    print("Please specify --remote-dir manually or provide deployment config")
                    return
    
    # Create log manager
    if args.remote:
        log_manager = create_log_manager(remote_dir, remote_host=args.remote, ssh_user=ssh_user)
    else:
        log_manager = create_log_manager(args.log_dir)
    
    # Route commands
    if args.command == "list":
        cmd_list(args, log_manager)
    elif args.command == "status":
        cmd_status(args, log_manager)
    elif args.command == "errors":
        cmd_errors(args, log_manager)
    elif args.command == "show":
        cmd_show(args, log_manager)
    elif args.command == "workers":
        cmd_workers(args, log_manager)
    elif args.command == "registry":
        cmd_registry(args, log_manager)
    elif args.command == "clean":
        if args.clean_command == "experiment":
            cmd_clean_experiment(args, log_manager)
        elif args.clean_command == "all-experiments":
            cmd_clean_all(args, log_manager)
        elif args.clean_command == "old":
            cmd_clean_old(args, log_manager)
        elif args.clean_command == "failed":
            cmd_clean_failed(args, log_manager)
        elif args.clean_command == "worker-logs":
            cmd_clean_worker_logs(args, log_manager)
        else:
            print("No clean subcommand specified. Use --help.")


if __name__ == "__main__":
    main()
