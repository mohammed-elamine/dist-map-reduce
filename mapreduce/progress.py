"""
Progress Tracker for MapReduce Jobs

Provides real-time progress display in the terminal showing:
- Overall job progress
- MAP phase progress per worker
- SHUFFLE phase (data transfer)
- REDUCE phase progress per worker
- Phase transitions
"""

import sys
import threading
import time
from typing import Dict, Optional
from datetime import datetime
from tqdm import tqdm


class MapReduceProgressTracker:
    """
    Real-time progress tracker for MapReduce jobs.
    
    Displays progress bars for each phase and worker status.
    """
    
    def __init__(self, num_workers: int, total_files: int = 0, disable: bool = False):
        """
        Initialize progress tracker.
        
        Args:
            num_workers: Total number of workers
            total_files: Total number of input files (for MAP phase)
            disable: Disable progress bars (for non-interactive terminals)
        """
        self.num_workers = num_workers
        self.total_files = total_files
        self.disable = disable
        
        # Phase tracking
        self.current_phase = "INITIALIZING"
        self.phase_start_time = time.time()
        
        # Worker progress tracking
        self.map_workers_completed = 0
        self.reduce_workers_completed = 0
        self.map_progress: Dict[int, int] = {}  # worker_idx -> progress
        self.reduce_progress: Dict[int, int] = {}  # worker_idx -> progress
        
        # Progress bars
        self.overall_bar: Optional[tqdm] = None
        self.phase_bar: Optional[tqdm] = None
        self.worker_bars: Dict[int, tqdm] = {}
        
        # Lock for thread safety
        self.lock = threading.Lock()
        
        # Display state
        self.active = False
    
    def start(self):
        """Start the progress tracker."""
        if self.disable:
            return
        
        self.active = True
        self.current_phase = "INITIALIZING"
        
        # Create overall progress bar
        self.overall_bar = tqdm(
            total=100,
            desc="🔄 MapReduce Job",
            position=0,
            bar_format="{desc}: {percentage:3.0f}%|{bar}| {n:.0f}/{total} [{elapsed}<{remaining}]",
            leave=True,
            file=sys.stdout
        )
        
        self._update_display()
    
    def start_map_phase(self):
        """Start MAP phase."""
        with self.lock:
            self._transition_phase("MAP")
            
            if not self.disable:
                # Create phase progress bar
                if self.phase_bar:
                    self.phase_bar.close()
                
                self.phase_bar = tqdm(
                    total=self.num_workers,
                    desc="📍 MAP Phase",
                    position=1,
                    bar_format="{desc}: {n}/{total} workers [{elapsed}]",
                    leave=False,
                    file=sys.stdout
                )
            
            self.map_workers_completed = 0
            self._update_overall_progress(10)  # 10% for starting MAP
    
    def update_map_progress(self, worker_idx: int, completed: bool = False):
        """
        Update MAP phase progress for a worker.
        
        Args:
            worker_idx: Worker index
            completed: True if worker completed MAP phase
        """
        with self.lock:
            if completed:
                self.map_workers_completed += 1
                if self.phase_bar and not self.disable:
                    self.phase_bar.update(1)
                
                # Update overall progress (MAP is 10% to 40% of total)
                map_progress = 10 + (30 * self.map_workers_completed / self.num_workers)
                self._update_overall_progress(map_progress)
    
    def start_reduce_phase(self, num_reducers: int):
        """
        Start REDUCE phase.
        
        Args:
            num_reducers: Number of reducers
        """
        with self.lock:
            self._transition_phase("REDUCE")
            
            if not self.disable:
                # Close MAP phase bar
                if self.phase_bar:
                    self.phase_bar.close()
                
                # Create REDUCE phase bar
                self.phase_bar = tqdm(
                    total=num_reducers,
                    desc="🔍 REDUCE Phase",
                    position=1,
                    bar_format="{desc}: {n}/{total} workers [{elapsed}]",
                    leave=False,
                    file=sys.stdout
                )
            
            self.reduce_workers_completed = 0
            self._update_overall_progress(40)  # 40% for starting REDUCE
    
    def update_reduce_progress(self, worker_idx: int, progress_info: str = "", completed: bool = False):
        """
        Update REDUCE phase progress for a worker.
        
        Args:
            worker_idx: Worker index
            progress_info: Progress information (e.g., "50/100 keys")
            completed: True if worker completed REDUCE phase
        """
        with self.lock:
            if completed:
                self.reduce_workers_completed += 1
                if self.phase_bar and not self.disable:
                    self.phase_bar.update(1)
                
                # Update overall progress (REDUCE is 40% to 85% of total)
                reduce_progress = 40 + (45 * self.reduce_workers_completed / self.num_workers)
                self._update_overall_progress(reduce_progress)
    
    def start_cleanup_phase(self):
        """Start CLEANUP phase."""
        with self.lock:
            self._transition_phase("CLEANUP")
            
            if not self.disable:
                if self.phase_bar:
                    self.phase_bar.close()
                
                self.phase_bar = tqdm(
                    total=self.num_workers,
                    desc="🧹 CLEANUP Phase",
                    position=1,
                    bar_format="{desc}: {n}/{total} workers [{elapsed}]",
                    leave=False,
                    file=sys.stdout
                )
            
            self._update_overall_progress(85)  # 85% for starting CLEANUP
    
    def update_cleanup_progress(self, completed_count: int):
        """Update CLEANUP phase progress."""
        with self.lock:
            if self.phase_bar and not self.disable:
                self.phase_bar.n = completed_count
                self.phase_bar.refresh()
            
            # Update overall progress (CLEANUP is 85% to 95%)
            cleanup_progress = 85 + (10 * completed_count / self.num_workers)
            self._update_overall_progress(cleanup_progress)
    
    def complete(self, success: bool = True):
        """
        Complete the progress tracker.
        
        Args:
            success: Whether job completed successfully
        """
        with self.lock:
            if not self.active:
                return
            
            if success:
                self._update_overall_progress(100)
                if self.overall_bar and not self.disable:
                    self.overall_bar.desc = "✅ MapReduce Job"
                    self.overall_bar.close()
            else:
                if self.overall_bar and not self.disable:
                    self.overall_bar.desc = "❌ MapReduce Job"
                    self.overall_bar.close()
            
            # Close phase bar
            if self.phase_bar and not self.disable:
                self.phase_bar.close()
            
            self.active = False
    
    def log_info(self, message: str):
        """
        Log an info message without disrupting progress bars.
        
        Args:
            message: Message to log
        """
        if not self.disable:
            tqdm.write(f"ℹ️  {message}")
    
    def log_error(self, message: str):
        """
        Log an error message without disrupting progress bars.
        
        Args:
            message: Error message to log
        """
        if not self.disable:
            tqdm.write(f"❌ {message}")
    
    def log_warning(self, message: str):
        """
        Log a warning message without disrupting progress bars.
        
        Args:
            message: Warning message to log
        """
        if not self.disable:
            tqdm.write(f"⚠️  {message}")
    
    def _transition_phase(self, new_phase: str):
        """
        Transition to a new phase.
        
        Args:
            new_phase: Name of the new phase
        """
        old_phase = self.current_phase
        phase_duration = time.time() - self.phase_start_time
        
        self.current_phase = new_phase
        self.phase_start_time = time.time()
        
        if not self.disable:
            if old_phase != "INITIALIZING":
                tqdm.write(f"\n{'='*60}")
                tqdm.write(f"✓ {old_phase} phase completed in {phase_duration:.1f}s")
            tqdm.write(f"→ Starting {new_phase} phase...")
            tqdm.write(f"{'='*60}\n")
    
    def _update_overall_progress(self, progress: float):
        """
        Update overall progress bar.
        
        Args:
            progress: Progress percentage (0-100)
        """
        if self.overall_bar and not self.disable:
            progress = min(100, max(0, progress))
            self.overall_bar.n = progress
            self.overall_bar.refresh()
    
    def _update_display(self):
        """Update the display with current status."""
        if self.disable:
            return
        
        # Display is updated by individual progress bar updates
        pass
    
    def __enter__(self):
        """Context manager entry."""
        self.start()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        success = exc_type is None
        self.complete(success=success)
        return False  # Don't suppress exceptions


# Convenience functions for integration with scheduler

def create_progress_tracker(num_workers: int, total_files: int = 0, 
                           disable: bool = False) -> MapReduceProgressTracker:
    """
    Create a progress tracker instance.
    
    Args:
        num_workers: Total number of workers
        total_files: Total number of input files
        disable: Disable progress bars (for non-interactive terminals)
        
    Returns:
        MapReduceProgressTracker instance
    """
    return MapReduceProgressTracker(num_workers, total_files, disable)
