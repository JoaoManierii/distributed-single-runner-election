"""
Heartbeat management for leader failure detection.

HeartbeatSender: Periodically broadcasts heartbeats when node is leader.
HeartbeatMonitor: Monitors heartbeats and triggers election on timeout.
"""

import logging
import threading
import time
from typing import Callable, Optional

from ..models import Message, MessageType, NodeConfig, NodeRole, NodeState, Peer
from ..protocol import build_heartbeat
from ..networking.client import broadcast_message


class HeartbeatSender:
    """
    Sends periodic heartbeat messages when node is the leader.
    
    The sender runs in a separate thread and broadcasts HEARTBEAT
    messages to all peers at the configured interval.
    
    Attributes:
        config: Node configuration
        state: Shared node state
    """
    
    def __init__(
        self,
        config: NodeConfig,
        state: NodeState,
        logger: Optional[logging.Logger] = None
    ):
        """
        Initialize the heartbeat sender.
        
        Args:
            config: Node configuration
            state: Shared node state
            logger: Optional logger instance
        """
        self.config = config
        self.state = state
        self.logger = logger or logging.getLogger(__name__)
        
        self._thread: Optional[threading.Thread] = None
        self._running = threading.Event()
        self._stop_event = threading.Event()
    
    def start(self) -> None:
        """
        Start the heartbeat sender thread.
        
        Should be called when node becomes leader.
        """
        if self._running.is_set():
            self.logger.debug("Heartbeat sender already running")
            return
        
        self._stop_event.clear()
        self._running.set()
        
        self._thread = threading.Thread(
            target=self._sender_loop,
            name=f"HeartbeatSender-{self.config.node_id}",
            daemon=True
        )
        self._thread.start()
        
        self.logger.info("Heartbeat sender started")
    
    def stop(self) -> None:
        """
        Stop the heartbeat sender thread.
        
        Should be called when node loses leadership.
        """
        if not self._running.is_set():
            return
        
        self._running.clear()
        self._stop_event.set()
        
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        
        self._thread = None
        self.logger.info("Heartbeat sender stopped")
    
    def is_running(self) -> bool:
        """Check if sender is currently running."""
        return self._running.is_set()
    
    def _sender_loop(self) -> None:
        """
        Main sender loop that broadcasts heartbeats.
        
        Runs until stop() is called or node is no longer leader.
        """
        self.logger.debug("Heartbeat sender loop started")
        
        while self._running.is_set():
            # Check if still leader
            with self.state:
                if not self.state.is_leader():
                    # Only leaders send heartbeats; stop if we lost leadership.
                    self.logger.debug("No longer leader, stopping heartbeat sender")
                    break
            
            # Send heartbeat to all peers
            heartbeat_msg = build_heartbeat(self.config.node_id)
            results = broadcast_message(
                self.config.peers,
                heartbeat_msg,
                logger=self.logger
            )
            
            success_count = sum(1 for v in results.values() if v)
            self.logger.debug(
                f"Heartbeat sent to {success_count}/{len(self.config.peers)} peers"
            )
            
            # Wait for next interval
            self._stop_event.wait(timeout=self.config.heartbeat_interval)
        
        self._running.clear()
        self.logger.debug("Heartbeat sender loop ended")


class HeartbeatMonitor:
    """
    Monitors heartbeat reception and triggers election on timeout.
    
    The monitor runs in a separate thread and periodically checks
    when the last heartbeat was received. If the timeout is exceeded,
    it triggers the on_suspect_leader_down callback.
    
    Attributes:
        config: Node configuration
        state: Shared node state
        on_suspect_leader_down: Callback when leader is suspected to be down
    """
    
    def __init__(
        self,
        config: NodeConfig,
        state: NodeState,
        on_suspect_leader_down: Callable[[], None],
        logger: Optional[logging.Logger] = None
    ):
        """
        Initialize the heartbeat monitor.
        
        Args:
            config: Node configuration
            state: Shared node state
            on_suspect_leader_down: Callback when heartbeat timeout occurs
            logger: Optional logger instance
        """
        self.config = config
        self.state = state
        self.on_suspect_leader_down = on_suspect_leader_down
        self.logger = logger or logging.getLogger(__name__)
        
        self._thread: Optional[threading.Thread] = None
        self._running = threading.Event()
        self._stop_event = threading.Event()
    
    def start(self) -> None:
        """
        Start the heartbeat monitor thread.
        
        Should be called when node becomes a follower.
        """
        if self._running.is_set():
            self.logger.debug("Heartbeat monitor already running")
            return
        
        self._stop_event.clear()
        self._running.set()
        
        self._thread = threading.Thread(
            target=self._monitor_loop,
            name=f"HeartbeatMonitor-{self.config.node_id}",
            daemon=True
        )
        self._thread.start()
        
        self.logger.info("Heartbeat monitor started")
    
    def stop(self) -> None:
        """
        Stop the heartbeat monitor thread.
        
        Should be called when node becomes leader or during shutdown.
        """
        if not self._running.is_set():
            return
        
        self._running.clear()
        self._stop_event.set()
        
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        
        self._thread = None
        self.logger.info("Heartbeat monitor stopped")
    
    def is_running(self) -> bool:
        """Check if monitor is currently running."""
        return self._running.is_set()
    
    def record_heartbeat(self) -> None:
        """
        Record that a heartbeat was received.
        
        Updates the last_heartbeat_ts in node state.
        """
        with self.state:
            self.state.update_heartbeat()
        self.logger.debug("Heartbeat recorded")
    
    def _monitor_loop(self) -> None:
        """
        Main monitor loop that checks for heartbeat timeout.
        
        Runs until stop() is called or node becomes leader.
        """
        self.logger.debug("Heartbeat monitor loop started")
        
        # Check interval - check more frequently than timeout
        check_interval = min(1.0, self.config.heartbeat_timeout / 4)
        
        while self._running.is_set():
            # Check if we should be monitoring (only followers monitor)
            with self.state:
                role = self.state.role
                leader_id = self.state.leader_id
                last_heartbeat = self.state.last_heartbeat_ts
                election_in_progress = self.state.election_in_progress
            
            if role == NodeRole.LEADER:
                # Leaders do not monitor heartbeats.
                self.logger.debug("Now leader, stopping heartbeat monitor")
                break
            
            if election_in_progress:
                # Avoid triggering another election while one is in progress.
                self._stop_event.wait(timeout=check_interval)
                continue
            
            # Check if heartbeat timeout exceeded
            elapsed = time.time() - last_heartbeat
            
            if elapsed > self.config.heartbeat_timeout:
                # Signal the election layer that the leader is likely down.
                self.logger.warning(
                    f"Heartbeat timeout exceeded ({elapsed:.1f}s > "
                    f"{self.config.heartbeat_timeout}s), leader {leader_id} "
                    f"suspected down"
                )
                
                # Trigger election
                self.on_suspect_leader_down()
                
                # Update heartbeat timestamp to avoid immediate re-trigger
                with self.state:
                    self.state.update_heartbeat()
            
            # Wait for next check
            self._stop_event.wait(timeout=check_interval)
        
        self._running.clear()
        self.logger.debug("Heartbeat monitor loop ended")
