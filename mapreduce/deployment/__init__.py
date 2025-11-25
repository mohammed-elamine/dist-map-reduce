"""
MapReduce Deployment Package

This package handles remote deployment and worker management for the
distributed MapReduce system.
"""

__version__ = "1.0.0"
__author__ = "MapReduce Team"

from .config import DeploymentConfig
from .deployer import Deployer
from .worker_manager import WorkerManager
from .orchestrator import Orchestrator
from .worker_discovery import WorkerDiscovery

__all__ = [
    'DeploymentConfig',
    'Deployer',
    'WorkerManager',
    'Orchestrator',
    'WorkerDiscovery',
]
