"""
Experiment-Level Logging Module

This module provides hierarchical logging organization for MapReduce experiments,
creating experiment-specific log directories with summary and detailed logs.
"""

import os
import json
import logging
from datetime import datetime
from typing import Dict, List, Optional
import threading


class ExperimentLogger:
    """
    Manages experiment-level logging with hierarchical organization.
    
    Structure:
        logs/experiments/{job_name}_{timestamp}/
            ├── experiment_summary.log       # High-level events from all components
            ├── experiment_metadata.json     # Worker list, config, timing, status
            ├── scheduler.log                # Detailed scheduler logs
            └── worker_logs/                 # Individual worker logs
                ├── worker_{host}_0.log
                ├── worker_{host}_1.log
                └── ...
    """
    
    def __init__(self, job_name: str, base_log_dir: str = "logs"):
        """
        Initialize experiment logger.
        
        Args:
            job_name: Name of the job/experiment
            base_log_dir: Base directory for all logs
        """
        self.job_name = job_name
        self.base_log_dir = base_log_dir
        self.timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        self.experiment_id = f"{job_name}_{self.timestamp}"
        
        # Create experiment-specific directory structure
        self.experiment_dir_name = os.path.join("experiments", self.experiment_id)
        self.experiment_dir = os.path.join(base_log_dir, self.experiment_dir_name )
        self.worker_log_dir = os.path.join(self.experiment_dir, "worker_logs")
        os.makedirs(self.worker_log_dir, exist_ok=True)
        
        # Summary logger for high-level events
        self.summary_logger = self._create_summary_logger()
        
        # Metadata tracking
        self.metadata = {
            "experiment_id": self.experiment_id,
            "job_name": job_name,
            "start_time": datetime.now().isoformat(),
            "end_time": None,
            "status": "running",
            "workers": [],
            "timing": {},
            "input_files": None,
            "output_files": None,
            "errors": []
        }
        self.metadata_lock = threading.Lock()

    def _create_summary_logger(self) -> logging.Logger:
        """Create experiment summary logger for high-level events."""
        logger = logging.getLogger(f"ExperimentSummary_{self.experiment_id}")
        logger.setLevel(logging.INFO)
        logger.handlers.clear()
        
        # Summary log file
        summary_file = os.path.join(self.experiment_dir, "experiment_summary.log")
        file_handler = logging.FileHandler(summary_file)
        file_handler.setLevel(logging.INFO)
        
        # Format: timestamp | component | level | message
        formatter = logging.Formatter(
            '%(asctime)s | %(name)-20s | %(levelname)-8s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
        
        return logger
    
    def get_scheduler_log_path(self) -> str:
        """Get path for scheduler detailed log."""
        return os.path.join(self.experiment_dir, "scheduler.log")
    
    def get_worker_log_dir(self) -> str:
        """Get directory for worker logs."""
        return self.worker_log_dir
    
    def get_experiment_dir_name(self) -> str:
        """Get experiment directory name relative to base log dir."""
        return self.experiment_dir_name
    
    def get_experiment_dir(self) -> str:
        """Get experiment directory path."""
        return self.experiment_dir
    
    def log_summary(self, component: str, level: str, message: str):
        """
        Log high-level event to experiment summary.
        
        Args:
            component: Component name (SCHEDULER, WORKER, SYSTEM)
            level: Log level (INFO, WARNING, ERROR)
            message: Log message
        """
        # logger = logging.getLogger(f"ExperimentSummary_{self.experiment_id}")
        self.summary_logger.name = component
        
        if level.upper() == "INFO":
            self.summary_logger.info(message)
        elif level.upper() == "WARNING":
            self.summary_logger.warning(message)
        elif level.upper() == "ERROR":
            self.summary_logger.error(message)
            with self.metadata_lock:
                self.metadata["errors"].append({
                    "component": component,
                    "message": message,
                    "timestamp": datetime.now().isoformat()
                })
        else:
            self.summary_logger.info(message)
    
    def add_worker(self, host: str, port: int, idx: int):
        """Register a worker in metadata."""
        with self.metadata_lock:
            self.metadata["workers"].append({
                "host": host,
                "port": port,
                "idx": idx,
                "status": "discovered",
                "map_status": None,
                "reduce_status": None
            })
    
    def update_worker_status(self, idx: int, phase: str, status: str):
        """
        Update worker status for a specific phase.
        
        Args:
            idx: Worker index
            phase: 'map' or 'reduce'
            status: 'running', 'completed', 'failed'
        """
        with self.metadata_lock:
            if idx < len(self.metadata["workers"]):
                if phase == "map":
                    self.metadata["workers"][idx]["map_status"] = status
                elif phase == "reduce":
                    self.metadata["workers"][idx]["reduce_status"] = status
                self.metadata["workers"][idx]["status"] = status
    
    def set_timing(self, phase: str, duration: float):
        """Record timing for a phase."""
        with self.metadata_lock:
            self.metadata["timing"][phase] = duration
    
    def set_input_files(self, count: int):
        """Record input file count."""
        with self.metadata_lock:
            self.metadata["input_files"] = count
    
    def set_output_files(self, count: int):
        """Record output file count."""
        with self.metadata_lock:
            self.metadata["output_files"] = count
    
    def set_status(self, status: str):
        """Set overall experiment status."""
        with self.metadata_lock:
            self.metadata["status"] = status
            if status in ["completed", "failed"]:
                self.metadata["end_time"] = datetime.now().isoformat()
    
    def save_metadata(self):
        """Save metadata to JSON file."""
        metadata_file = os.path.join(self.experiment_dir, "experiment_metadata.json")
        with self.metadata_lock:
            # Calculate total duration if both start and end times exist
            if self.metadata["start_time"] and self.metadata["end_time"]:
                start = datetime.fromisoformat(self.metadata["start_time"])
                end = datetime.fromisoformat(self.metadata["end_time"])
                self.metadata["timing"]["total_duration"] = (end - start).total_seconds()
            
            with open(metadata_file, 'w') as f:
                json.dump(self.metadata, f, indent=2)
    
    def finalize(self, status: str = "completed"):
        """Finalize experiment logging."""
        self.set_status(status)
        self.save_metadata()
        self.log_summary("SYSTEM", "INFO", f"Experiment {status}: {self.experiment_id}")


def get_experiment_list(base_log_dir: str = "logs") -> List[Dict]:
    """
    Get list of all experiments with their metadata.
    
    Args:
        base_log_dir: Base directory for logs
        
    Returns:
        List of experiment metadata dictionaries
    """
    experiments = []
    experiments_dir = os.path.join(base_log_dir, "experiments")
    
    if not os.path.exists(experiments_dir):
        return experiments
    
    for exp_dir in os.listdir(experiments_dir):
        exp_path = os.path.join(experiments_dir, exp_dir)
        if not os.path.isdir(exp_path):
            continue
        
        metadata_file = os.path.join(exp_path, "experiment_metadata.json")
        if os.path.exists(metadata_file):
            try:
                with open(metadata_file, 'r') as f:
                    metadata = json.load(f)
                    experiments.append(metadata)
            except Exception:
                # Skip corrupted metadata files
                continue
    
    # Sort by start time (newest first)
    experiments.sort(key=lambda x: x.get("start_time", ""), reverse=True)
    return experiments


def get_experiment_errors(experiment_id: str, base_log_dir: str = "logs") -> List[Dict]:
    """
    Get all errors from an experiment.
    
    Args:
        experiment_id: Experiment ID
        base_log_dir: Base directory for logs
        
    Returns:
        List of error dictionaries
    """
    metadata_file = os.path.join(base_log_dir, "experiments", experiment_id, "experiment_metadata.json")
    
    if not os.path.exists(metadata_file):
        return []
    
    try:
        with open(metadata_file, 'r') as f:
            metadata = json.load(f)
            return metadata.get("errors", [])
    except Exception:
        return []
