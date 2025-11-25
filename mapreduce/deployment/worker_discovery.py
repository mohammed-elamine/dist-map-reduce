"""
Dynamic worker discovery from TP Telecom Paris availability website.
"""

import requests
from typing import List, Optional, Tuple


class WorkerDiscovery:
    """Discover available worker machines from TP website."""
    
    BASE_URL = "https://tp.telecom-paris.fr/"
    AJAX_URL = "https://tp.telecom-paris.fr/ajax.php"
    DOMAIN_SUFFIX = ".enst.fr"
    
    def __init__(self, ssh_user: str = "melamine-25", ssh_opts: str = "-o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new"):
        """
        Initialize worker discovery.
        
        Args:
            ssh_user: SSH username for connecting to workers
            ssh_opts: SSH options for connection attempts
        """
        self.ssh_user = ssh_user
        self.ssh_opts = ssh_opts
        self._cached_machines = None
    
    def fetch_available_machines(
        self,
        only_available: bool = True,
        only_no_sessions: bool = False,
        use_cache: bool = False
    ) -> List[dict]:
        """
        Fetch list of available machines from TP website.
        
        Args:
            only_available: Filter to show only available hosts
            only_no_sessions: Filter to show only hosts with no active sessions
            use_cache: Use cached results if available
            
        Returns:
            List of machine dictionaries with keys: name, status, sessions, hostname
        """
        if use_cache and self._cached_machines is not None:
            return self._filter_machines(self._cached_machines, only_available, only_no_sessions)
        
        try:
            # Fetch data from AJAX endpoint (data is loaded dynamically)
            response = requests.get(self.AJAX_URL, timeout=10)
            response.raise_for_status()
            
            # Parse JSON response
            data = response.json()
            
            if 'data' not in data:
                raise ValueError("Unexpected JSON format from AJAX endpoint")
            
            machines = []
            
            # Parse machine data
            # Format: [name, available(bool), sessions(int), ...]
            for machine_data in data['data']:
                if not isinstance(machine_data, list) or len(machine_data) < 3:
                    continue
                
                name = machine_data[0]
                available = machine_data[1]
                sessions_raw = machine_data[2]
                
                # Parse sessions (might be empty string for unavailable machines)
                try:
                    sessions = int(sessions_raw) if sessions_raw != '' else 0
                except (ValueError, TypeError):
                    sessions = 0
                
                # Build full hostname
                hostname = f"{name}{self.DOMAIN_SUFFIX}"
                
                machines.append({
                    'name': name,
                    'status': 'disponible' if available else 'indisponible',
                    'sessions': sessions,
                    'hostname': hostname,
                    'available': available
                })
            
            self._cached_machines = machines
            return self._filter_machines(machines, only_available, only_no_sessions)
            
        except requests.RequestException as e:
            raise RuntimeError(f"Failed to fetch machines from {self.AJAX_URL}: {e}")
        except Exception as e:
            raise RuntimeError(f"Error parsing machine list: {e}")
    
    def _filter_machines(
        self,
        machines: List[dict],
        only_available: bool,
        only_no_sessions: bool
    ) -> List[dict]:
        """Filter machines based on criteria."""
        filtered = machines
        
        if only_available:
            filtered = [m for m in filtered if m['available']]
        
        if only_no_sessions:
            filtered = [m for m in filtered if m['sessions'] == 0]
        
        return filtered
    
    def _get_machine_performance(self, hostname: str) -> Optional[dict]:
        """
        Get machine performance metrics via SSH.
        
        Args:
            hostname: Hostname to check
            
        Returns:
            Dict with 'sessions', 'cpu_cores', 'ram_gb', or None if unable to check
        """
        import subprocess
        
        try:
            # Get sessions, CPU cores, and RAM in one SSH call
            cmd = [
                'ssh',
                *self.ssh_opts.split(),
                f"{self.ssh_user}@{hostname}",
                "echo $(who | wc -l);nproc;grep MemTotal /proc/meminfo | awk '{print int($2/1024/1024)}'"
            ]
            
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=5
            )
            
            if result.returncode == 0:
                lines = result.stdout.strip().split('\n')
                if len(lines) >= 3:
                    return {
                        'sessions': int(lines[0]),
                        'cpu_cores': int(lines[1]),
                        'ram_gb': int(lines[2])
                    }
            return None
                
        except (subprocess.TimeoutExpired, ValueError, Exception):
            return None
    
    def _calculate_machine_score(self, machine: dict) -> float:
        """
        Calculate priority score for a machine.
        
        Lower score = higher priority
        
        Scoring criteria:
        1. Availability (binary: 0 if available, 1000 if not)
        2. Performance (higher cores & RAM = lower score)
        3. Session count (fewer sessions = lower score)
        
        Args:
            machine: Machine dict with performance metrics
            
        Returns:
            Priority score (lower is better)
        """
        if not machine.get('available', False):
            return 10000  # Unavailable machines get worst score
        
        if not machine.get('ssh_accessible', False):
            return 9000  # SSH inaccessible machines
        
        # Base score components
        cpu_cores = machine.get('cpu_cores', 4)  # Default to 4 cores
        ram_gb = machine.get('ram_gb', 8)  # Default to 8GB RAM
        sessions = machine.get('sessions', 0)
        
        # Performance score (higher performance = lower score)
        # Normalize: typical range is 4-64 cores, 8-128 GB RAM
        cpu_score = 100 / max(cpu_cores, 1)  # 100 for 1 core, 1.56 for 64 cores
        ram_score = 100 / max(ram_gb, 1)     # 100 for 1 GB, 0.78 for 128 GB
        
        # Session penalty (exponential: 0 sessions=0, 1=10, 2=30, 3=60...)
        session_score = sessions * sessions * 10
        
        # Combined score (weighted)
        # Priority: Performance > Sessions
        score = (cpu_score * 0.4) + (ram_score * 0.4) + (session_score * 0.2)
        
        return score
    
    def get_workers(
        self,
        num_workers: int,
        prefer_no_sessions: bool = True,
        verbose: bool = True
    ) -> Tuple[List[str], int]:
        """
        Get specified number of worker hostnames with fault tolerance.
        
        Strategy:
        1. Prioritize machines with 0 sessions
        2. Then machines with low session counts
        3. Return more candidates than requested for fault tolerance
        
        Args:
            num_workers: Number of workers requested
            prefer_no_sessions: Prioritize machines with no active sessions
            verbose: Print information about worker selection
            
        Returns:
            Tuple of (list of hostnames with extras for fault tolerance, total available)
        """
        try:
            # Get all available machines
            machines = self.fetch_available_machines(only_available=True)
            available_count = len(machines)
            
            if available_count == 0:
                if verbose:
                    print("❌ No available machines found")
                return [], 0
            
            # Sort by session count (0 first, then ascending)
            machines.sort(key=lambda m: m['sessions'])
            
            # Calculate number of candidates to verify
            # Request 2x workers for fault tolerance, or all available machines
            num_candidates = min(num_workers * 2, available_count)
            candidates = machines[:num_candidates]
            
            if verbose:
                print(f"\n🔍 Verifying {len(candidates)} candidate machines via SSH...")
                print(f"   (requesting {num_workers} workers + {len(candidates) - num_workers} backups)")
            
            # Verify actual session counts and performance metrics via SSH
            verified_machines = self._verify_candidates(candidates, verbose)
            
            # Sort by priority score (lower score = better machine)
            # This automatically prioritizes: available > performance > fewer sessions
            verified_machines.sort(key=lambda m: m.get('priority_score', 9999))
            
            prioritized = verified_machines
            
            if verbose:
                self._print_worker_selection_summary(
                    num_workers,
                    prioritized,
                    available_count
                )
            
            # Return all verified candidates (for fault tolerance)
            hostnames = [m['hostname'] for m in prioritized]
            
            return hostnames, available_count
            
        except Exception as e:
            raise RuntimeError(f"Failed to discover workers: {e}")
    
    def _verify_candidates(
        self,
        candidates: List[dict],
        verbose: bool
    ) -> List[dict]:
        """
        Verify session counts and performance metrics for candidate machines via SSH.
        
        Args:
            candidates: List of candidate machines to verify
            verbose: Print progress
            
        Returns:
            List of machines with verified metrics and performance scores
        """
        verified = []
        
        for i, machine in enumerate(candidates, 1):
            if verbose:
                print(f"  [{i}/{len(candidates)}] Checking {machine['name']}...", end=' ', flush=True)
            
            perf_metrics = self._get_machine_performance(machine['hostname'])
            
            if perf_metrics is not None:
                # Update machine with verified metrics
                machine['sessions'] = perf_metrics['sessions']
                machine['cpu_cores'] = perf_metrics['cpu_cores']
                machine['ram_gb'] = perf_metrics['ram_gb']
                machine['sessions_verified'] = True
                machine['ssh_accessible'] = True
                
                # Calculate priority score
                machine['priority_score'] = self._calculate_machine_score(machine)
                
                verified.append(machine)
                if verbose:
                    print(f"✓ {perf_metrics['cpu_cores']}c/{perf_metrics['ram_gb']}GB, {perf_metrics['sessions']} session(s)")
            else:
                machine['sessions_verified'] = False
                machine['ssh_accessible'] = False
                machine['priority_score'] = 9999
                if verbose:
                    print(f"✗ SSH failed (skipping)")
        
        return verified
    
    def _print_worker_selection_summary(
        self,
        num_requested: int,
        prioritized: List[dict],
        total_available: int
    ):
        """Print summary of worker selection with performance metrics."""
        no_session_machines = [m for m in prioritized if m.get('sessions', 0) == 0]
        
        print(f"\n{'='*70}")
        print(f"Worker Selection Summary (Performance-Based)")
        print(f"{'='*70}")
        print(f"Requested:              {num_requested} workers")
        print(f"Total available:        {total_available} machines")
        print(f"SSH verified:           {len(prioritized)} machines")
        print(f"  - With 0 sessions:    {len(no_session_machines)}")
        print(f"  - With 1+ sessions:   {len(prioritized) - len(no_session_machines)}")
        
        if len(prioritized) < num_requested:
            print(f"\n⚠️  Only {len(prioritized)} verified machines (requested {num_requested})")
        else:
            print(f"\n✓ Sufficient workers found ({len(prioritized)} verified)")
        
        print(f"\nSelected workers (sorted by: performance + session count):")
        print(f"{'#':<4} {'Machine':<18} {'CPU':<8} {'RAM':<8} {'Sessions':<10} {'Score':<8}")
        print(f"{'-'*70}")
        
        for i, m in enumerate(prioritized[:num_requested], 1):
            badge = "🟢" if m.get('sessions', 0) == 0 else "🟡"
            cpu = f"{m.get('cpu_cores', '?')}c"
            ram = f"{m.get('ram_gb', '?')}GB"
            sessions = f"{m.get('sessions', 0)}"
            score = f"{m.get('priority_score', 9999):.1f}"
            print(f"{i:<4} {badge} {m['name']:<16} {cpu:<8} {ram:<8} {sessions:<10} {score:<8}")
        
        if len(prioritized) > num_requested:
            print(f"\nBackup workers (for fault tolerance):")
            for i, m in enumerate(prioritized[num_requested:], 1):
                badge = "🟢" if m.get('sessions', 0) == 0 else "🟡"
                cpu = f"{m.get('cpu_cores', '?')}c"
                ram = f"{m.get('ram_gb', '?')}GB"
                sessions = f"{m.get('sessions', 0)}"
                score = f"{m.get('priority_score', 9999):.1f}"
                print(f"{i:<4} {badge} {m['name']:<16} {cpu:<8} {ram:<8} {sessions:<10} {score:<8}")
        
        print(f"{'='*70}")
        print(f"💡 Lower score = higher priority (performance + availability)")
        print(f"{'='*70}")
    
    def get_ssh_command(self, hostname: str) -> str:
        """Get SSH command for connecting to a worker."""
        return f"{self.ssh_user}@{hostname}"
    
    def list_all_machines(self, verbose: bool = True) -> List[dict]:
        """
        List all machines with their status.
        
        Args:
            verbose: Print formatted output
            
        Returns:
            List of all machines
        """
        try:
            machines = self.fetch_available_machines(only_available=False)
            
            if verbose:
                print(f"\n{'='*70}")
                print(f"TP Telecom Paris Machines ({len(machines)} total)")
                print(f"{'='*70}")
                print(f"{'Name':<20} {'Status':<20} {'Sessions':<10}")
                print(f"{'-'*70}")
                
                for m in machines:
                    status_icon = "✓" if m['available'] else "✗"
                    print(f"{status_icon} {m['name']:<18} {m['status']:<20} {m['sessions']:<10}")
                
                available = sum(1 for m in machines if m['available'])
                no_sessions = sum(1 for m in machines if m['available'] and m['sessions'] == 0)
                
                print(f"{'-'*70}")
                print(f"Available: {available}/{len(machines)}")
                print(f"Available with no sessions: {no_sessions}/{len(machines)}")
                print(f"{'='*70}\n")
            
            return machines
            
        except Exception as e:
            if verbose:
                print(f"❌ Error fetching machines: {e}")
            return []


def prompt_user_for_workers(requested: int, available: int) -> bool:
    """
    Prompt user whether to proceed with fewer workers than requested.
    
    Args:
        requested: Number of workers requested
        available: Number of workers available
        
    Returns:
        True if user wants to proceed, False otherwise
    """
    print(f"\n{'='*60}")
    print(f"⚠️  Insufficient Workers Available")
    print(f"{'='*60}")
    print(f"Requested: {requested} workers")
    print(f"Available: {available} workers")
    print(f"\nWould you like to proceed with {available} workers instead?")
    
    while True:
        response = input("Continue? [y/N]: ").strip().lower()
        if response in ['y', 'yes']:
            return True
        elif response in ['n', 'no', '']:
            return False
        else:
            print("Please enter 'y' or 'n'")


if __name__ == "__main__":
    """Test worker discovery."""
    import sys
    
    discovery = WorkerDiscovery()
    
    if len(sys.argv) > 1:
        num_workers = int(sys.argv[1])
        print(f"\nFinding {num_workers} workers...\n")
        
        try:
            workers, available = discovery.get_workers(num_workers, verbose=True)
            
            if len(workers) < num_workers:
                proceed = prompt_user_for_workers(num_workers, available)
                if proceed:
                    print(f"\n✓ Proceeding with {len(workers)} workers")
                else:
                    print("\n✗ Aborted")
                    sys.exit(1)
            
            print(f"\nSelected workers:")
            for i, worker in enumerate(workers, 1):
                print(f"  {i}. {worker}")
                
        except Exception as e:
            print(f"\n❌ Error: {e}")
            sys.exit(1)
    else:
        # List all machines
        discovery.list_all_machines()
