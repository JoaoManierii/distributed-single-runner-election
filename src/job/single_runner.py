"""
Single Runner Job execution.

Only the elected leader runs the periodic job. When leadership
changes, the previous leader stops and the new leader starts.
"""

import logging
import threading
import time
from typing import Callable, Optional

from ..models import NodeConfig, NodeState, NodeRole


class JobRunner:
    """
    Executes a periodic job only when the node is the leader.
    
    The job runs in a separate thread at the configured interval.
    It automatically stops when the node loses leadership and
    starts when the node becomes leader.
    
    Attributes:
        config: Node configuration
        state: Shared node state
        job_func: Optional custom job function to execute
    """
    
    def __init__(
        self,
        config: NodeConfig,
        state: NodeState,
        job_func: Optional[Callable[[], None]] = None,
        logger: Optional[logging.Logger] = None
    ):
        """
        Initialize the job runner.
        
        Args:
            config: Node configuration
            state: Shared node state
            job_func: Optional custom job function. If None, uses default_job.
            logger: Optional logger instance
        """
        self.config = config
        self.state = state
        self.job_func = job_func or self._default_job
        self.logger = logger or logging.getLogger(__name__)
        
        self._thread: Optional[threading.Thread] = None
        self._running = threading.Event()
        self._stop_event = threading.Event()
        self._execution_count = 0
        self._lock = threading.Lock()
    
    def start(self) -> None:
        """
        Start the job runner thread.
        
        Should be called when node becomes leader.
        """
        with self._lock:
            if self._running.is_set():
                self.logger.debug("Job runner already running")
                return
            
            self._stop_event.clear()
            self._running.set()
            
            self._thread = threading.Thread(
                target=self._runner_loop,
                name=f"JobRunner-{self.config.node_id}",
                daemon=True
            )
            self._thread.start()
            
            self.logger.info("Job runner started")
    
    def stop(self) -> None:
        """
        Stop the job runner thread.
        
        Should be called when node loses leadership.
        """
        with self._lock:
            if not self._running.is_set():
                return
            
            self._running.clear()
            self._stop_event.set()
            
            if self._thread and self._thread.is_alive():
                self._thread.join(timeout=2.0)
            
            self._thread = None
            self.logger.info("Job runner stopped")
    
    def is_running(self) -> bool:
        """Check if job runner is currently running."""
        return self._running.is_set()
    
    def start_if_leader(self) -> None:
        """
        Start the job runner if this node is the leader.
        
        Convenience method to conditionally start based on role.
        """
        with self.state:
            is_leader = self.state.is_leader()
        
        if is_leader:
            self.start()
    
    def stop_if_not_leader(self) -> None:
        """
        Stop the job runner if this node is not the leader.
        
        Convenience method to conditionally stop based on role.
        """
        with self.state:
            is_leader = self.state.is_leader()
        
        if not is_leader:
            self.stop()
    
    def get_execution_count(self) -> int:
        """Get the number of times the job has been executed."""
        return self._execution_count
    
    def _runner_loop(self) -> None:
        """
        Main runner loop that executes the job periodically.
        
        Runs until stop() is called or node loses leadership.
        """
        self.logger.debug("Job runner loop started")
        
        while self._running.is_set():
            # Check if still leader
            with self.state:
                if not self.state.is_leader():
                    self.logger.debug("No longer leader, stopping job runner")
                    break
            
            # Execute the job
            try:
                self.job_func()
                self._execution_count += 1
            except Exception as e:
                self.logger.error(f"Job execution failed: {e}")
            
            # Wait for next interval
            self._stop_event.wait(timeout=self.config.job_interval)
        
        self._running.clear()
        self.logger.debug("Job runner loop ended")
    
    def _default_job(self) -> None:
        """
        Default job implementation.
        
        Logs "JOB_EXECUTED" with node_id and execution count.
        Override with custom job_func if needed.
        """
        with self.state:
            leader_id = self.state.leader_id
        
        self.logger.info(
            f"JOB_EXECUTED | node_id={self.config.node_id} | "
            f"leader_id={leader_id} | "
            f"execution_count={self._execution_count + 1}"
        )


class JobScheduler:
    """
    Manages job runner lifecycle based on leadership changes.
    
    TODO: Implement more sophisticated job scheduling:
    - Multiple job types
    - Cron-like scheduling
    - Job persistence and recovery
    - Distributed job coordination
    """
    
    def __init__(
        self,
        job_runner: JobRunner,
        logger: Optional[logging.Logger] = None
    ):
        """
        Initialize the job scheduler.
        
        Args:
            job_runner: JobRunner instance to manage
            logger: Optional logger instance
        """
        self.job_runner = job_runner
        self.logger = logger or logging.getLogger(__name__)
    
    def on_become_leader(self) -> None:
        """Called when this node becomes leader."""
        self.logger.info("Leadership acquired, starting job runner")
        self.job_runner.start()
    
    def on_lose_leadership(self) -> None:
        """Called when this node loses leadership."""
        self.logger.info("Leadership lost, stopping job runner")
        self.job_runner.stop()
    
    def on_leader_changed(self, new_leader_id: int) -> None:
        """
        Called when the leader changes.
        
        Args:
            new_leader_id: The new leader's node_id
        """
        node_id = self.job_runner.config.node_id
        
        if new_leader_id == node_id:
            self.on_become_leader()
        else:
            self.on_lose_leadership()
