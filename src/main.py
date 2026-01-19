"""
Main entry point for the distributed election node.

Orchestrates all components: TCP server, election logic,
heartbeat management, and job execution.

Usage:
    python -m src.main --node-id 1 --port 5001 --peers "2:127.0.0.1:5002,3:127.0.0.1:5003"
"""

import logging
import signal
import sys
import threading
import time
from queue import Queue, Empty
from typing import Optional

from .config import load_config
from .models import Message, MessageType, NodeConfig, NodeRole, NodeState
from .protocol import ProtocolError
from .networking.server import TCPServer
from .networking.client import send_message
from .election.bully import BullyElection
from .election.heartbeat import HeartbeatSender, HeartbeatMonitor
from .job.single_runner import JobRunner
from .utils.log import setup_logging, get_logger
from .utils.time import sleep_with_jitter


class Node:
    """
    Main node coordinator that orchestrates all components.
    
    Manages:
    - TCP server for incoming messages
    - Bully election algorithm
    - Heartbeat sender (when leader) and monitor (when follower)
    - Job runner (when leader)
    
    Attributes:
        config: Node configuration
        state: Shared node state
    """
    
    def __init__(self, config: NodeConfig):
        """
        Initialize the node.
        
        Args:
            config: Node configuration
        """
        self.config = config
        self.state = NodeState()
        
        # Message queue for incoming messages
        self.inbound_queue: Queue = Queue()
        
        # Shutdown coordination
        self._running = threading.Event()
        self._shutdown_event = threading.Event()
        
        # Setup logging with node context
        setup_logging(
            level=logging.INFO,
            node_id_supplier=lambda: self.config.node_id,
            role_supplier=lambda: self.state.role
        )
        
        self.logger = get_logger(
            "node",
            node_id_supplier=lambda: self.config.node_id,
            role_supplier=lambda: self.state.role
        )
        
        # Initialize components
        self._init_components()
    
    def _init_components(self) -> None:
        """Initialize all node components."""
        # TCP Server
        self.server = TCPServer(
            host=self.config.host,
            port=self.config.port,
            inbound_queue=self.inbound_queue,
            logger=logging.getLogger("networking.server")
        )
        
        # Bully Election
        self.election = BullyElection(
            config=self.config,
            state=self.state,
            on_become_leader=self._on_become_leader,
            on_leader_changed=self._on_leader_changed,
            logger=logging.getLogger("election.bully")
        )
        
        # Heartbeat Sender (used when leader)
        self.heartbeat_sender = HeartbeatSender(
            config=self.config,
            state=self.state,
            logger=logging.getLogger("election.heartbeat")
        )
        
        # Heartbeat Monitor (used when follower)
        self.heartbeat_monitor = HeartbeatMonitor(
            config=self.config,
            state=self.state,
            on_suspect_leader_down=self._on_suspect_leader_down,
            logger=logging.getLogger("election.heartbeat")
        )
        
        # Job Runner (used when leader)
        self.job_runner = JobRunner(
            config=self.config,
            state=self.state,
            logger=logging.getLogger("job.runner")
        )
    
    def start(self) -> None:
        """
        Start the node and all its components.
        
        Starts the TCP server, begins processing messages,
        and initiates the first election.
        """
        self.logger.info(
            f"Starting node {self.config.node_id} on "
            f"{self.config.host}:{self.config.port}"
        )
        self.logger.info(f"Peers: {[str(p) for p in self.config.peers]}")
        
        self._running.set()
        
        # Start TCP server
        try:
            self.server.start()
        except OSError as e:
            self.logger.error(f"Failed to start server: {e}")
            raise
        
        # Wait a short random time before starting election
        # This helps avoid all nodes starting elections simultaneously
        jitter = sleep_with_jitter(0, 0.5)
        self.logger.debug(f"Initial delay: {jitter:.2f}s")
        
        # Start heartbeat monitor (will wait for leader)
        self.heartbeat_monitor.start()
        
        # Start initial election
        self.logger.info("Starting initial election")
        self.election.start_election()
        
        # Enter main message processing loop
        self._message_loop()
    
    def stop(self) -> None:
        """
        Stop the node gracefully.
        
        Stops all components and closes connections.
        """
        if not self._running.is_set():
            return
        
        self.logger.info("Stopping node...")
        self._running.clear()
        self._shutdown_event.set()
        
        # Stop components in reverse order
        self.job_runner.stop()
        self.heartbeat_sender.stop()
        self.heartbeat_monitor.stop()
        self.election.stop()
        self.server.stop()
        
        self.logger.info("Node stopped")
    
    def _message_loop(self) -> None:
        """
        Main message processing loop.
        
        Consumes messages from the inbound queue and routes
        them to appropriate handlers.
        """
        self.logger.debug("Message loop started")
        
        while self._running.is_set():
            try:
                # Get message with timeout to allow checking _running
                message, remote_addr = self.inbound_queue.get(timeout=0.5)
                self._handle_message(message, remote_addr)
                
            except Empty:
                # No message received, continue loop
                continue
            except Exception as e:
                self.logger.error(f"Error in message loop: {e}")
        
        self.logger.debug("Message loop ended")
    
    def _handle_message(
        self,
        message: Message,
        remote_addr: tuple[str, int]
    ) -> None:
        """
        Handle an incoming message.
        
        Routes message to appropriate handler based on type.
        
        Args:
            message: Received message
            remote_addr: Sender's address
        """
        msg_type = message.type
        sender_id = message.sender_id
        
        self.logger.debug(
            f"Handling {msg_type} from node {sender_id}"
        )
        
        if msg_type == MessageType.HEARTBEAT:
            self._handle_heartbeat(message)
        
        elif msg_type == MessageType.ELECTION:
            self.election.handle_message(message)
        
        elif msg_type == MessageType.OK:
            self.election.handle_message(message)
        
        elif msg_type == MessageType.COORDINATOR:
            self.election.handle_message(message)
        
        elif msg_type == MessageType.PING:
            self._handle_ping(message)
        
        else:
            self.logger.warning(f"Unknown message type: {msg_type}")
    
    def _handle_heartbeat(self, message: Message) -> None:
        """
        Handle a HEARTBEAT message from the leader.
        
        Updates last heartbeat timestamp if from current leader.
        
        Args:
            message: HEARTBEAT message
        """
        sender_id = message.sender_id
        
        with self.state:
            current_leader = self.state.leader_id
            
            # Accept heartbeat if from known leader or if we have no leader
            if current_leader is None or sender_id == current_leader:
                self.state.update_heartbeat()
                
                # If we didn't have a leader, accept this one
                if current_leader is None:
                    self.state.leader_id = sender_id
                    self.state.role = NodeRole.FOLLOWER
                    self.logger.info(
                        f"Accepting node {sender_id} as leader via heartbeat"
                    )
            else:
                # Heartbeat from non-leader - possible split brain
                self.logger.warning(
                    f"Received heartbeat from node {sender_id}, "
                    f"but current leader is {current_leader}"
                )
    
    def _handle_ping(self, message: Message) -> None:
        """
        Handle a PING message (health check).
        
        Reserved for future use.
        
        Args:
            message: PING message
        """
        self.logger.debug(f"Received PING from node {message.sender_id}")
        # TODO: Implement PONG response if needed
    
    def _on_become_leader(self) -> None:
        """
        Callback when this node becomes the leader.
        
        Starts heartbeat sender and job runner.
        """
        self.logger.info("This node is now the LEADER")
        
        # Stop heartbeat monitor (leaders don't monitor)
        self.heartbeat_monitor.stop()
        
        # Start heartbeat sender
        self.heartbeat_sender.start()
        
        # Start job runner
        self.job_runner.start()
    
    def _on_leader_changed(self, new_leader_id: int) -> None:
        """
        Callback when the leader changes.
        
        Adjusts components based on whether this node is the new leader.
        
        Args:
            new_leader_id: The new leader's node_id
        """
        is_new_leader = new_leader_id == self.config.node_id
        
        self.logger.info(
            f"Leader changed to node {new_leader_id} "
            f"({'this node' if is_new_leader else 'remote node'})"
        )
        
        if is_new_leader:
            # We are the new leader - handled in _on_become_leader
            pass
        else:
            # We are now a follower
            # Stop leader components
            self.heartbeat_sender.stop()
            self.job_runner.stop()
            
            # Start/restart heartbeat monitor
            if not self.heartbeat_monitor.is_running():
                self.heartbeat_monitor.start()
    
    def _on_suspect_leader_down(self) -> None:
        """
        Callback when heartbeat timeout indicates leader may be down.
        
        Triggers a new election.
        """
        self.logger.warning("Leader suspected down, starting election")
        self.election.start_election()


def setup_signal_handlers(node: Node) -> None:
    """
    Setup signal handlers for graceful shutdown.
    
    Handles SIGINT (Ctrl+C) and SIGTERM.
    
    Args:
        node: Node instance to stop on signal
    """
    def signal_handler(signum, frame):
        signal_name = signal.Signals(signum).name
        print(f"\nReceived {signal_name}, shutting down...")
        node.stop()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)


def main(args: Optional[list[str]] = None) -> None:
    """
    Main entry point.
    
    Parses CLI arguments, creates node, and runs.
    
    Args:
        args: Optional command line arguments (defaults to sys.argv)
    """
    # Parse configuration
    try:
        config = load_config(args)
    except ValueError as e:
        print(f"Configuration error: {e}", file=sys.stderr)
        sys.exit(1)
    except SystemExit:
        raise
    
    # Create and start node
    node = Node(config)
    
    # Setup signal handlers for graceful shutdown
    setup_signal_handlers(node)
    
    try:
        node.start()
    except KeyboardInterrupt:
        print("\nInterrupted")
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        node.stop()


if __name__ == "__main__":
    main()
