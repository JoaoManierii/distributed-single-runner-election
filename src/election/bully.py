"""
Bully Election Algorithm implementation.

The Bully algorithm elects the node with the highest node_id as leader.
When a node suspects the leader has failed, it starts an election by
sending ELECTION messages to all nodes with higher IDs. If any respond
with OK, it waits for a COORDINATOR message. If none respond, it
declares itself leader and broadcasts COORDINATOR.
"""

import logging
import threading
import time
from typing import Callable, Optional

from ..models import Message, MessageType, NodeConfig, NodeRole, NodeState, Peer
from ..protocol import build_election, build_ok, build_coordinator
from ..networking.client import send_message, broadcast_message


class BullyElection:
    """
    Implements the Bully leader election algorithm.
    
    The algorithm works as follows:
    1. When election starts, node sends ELECTION to all higher-ID peers
    2. If any peer responds with OK, wait for COORDINATOR
    3. If no OK received within timeout, become leader and send COORDINATOR
    4. On receiving ELECTION from lower peer, respond with OK and start own election
    5. On receiving COORDINATOR, accept new leader
    
    Attributes:
        config: Node configuration
        state: Shared node state
        on_become_leader: Callback when this node becomes leader
        on_leader_changed: Callback when leader changes (with new leader_id)
    """
    
    def __init__(
        self,
        config: NodeConfig,
        state: NodeState,
        on_become_leader: Optional[Callable[[], None]] = None,
        on_leader_changed: Optional[Callable[[int], None]] = None,
        logger: Optional[logging.Logger] = None
    ):
        """
        Initialize the Bully election handler.
        
        Args:
            config: Node configuration with peers and timeouts
            state: Shared node state
            on_become_leader: Callback invoked when this node becomes leader
            on_leader_changed: Callback invoked when leader changes
            logger: Optional logger instance
        """
        self.config = config
        self.state = state
        self.on_become_leader = on_become_leader
        self.on_leader_changed = on_leader_changed
        self.logger = logger or logging.getLogger(__name__)
        
        self._election_timer: Optional[threading.Timer] = None
        self._election_lock = threading.Lock()
    
    def start_election(self) -> None:
        """
        Start a new election.
        
        Sends ELECTION messages to all higher-ID peers. If no OK is
        received within election_timeout, becomes leader.
        
        This method is thread-safe and reentrant - if an election is
        already in progress, the call is ignored.
        """
        with self._election_lock:
            with self.state:
                # Check if already in election
                if self.state.election_in_progress:
                    self.logger.debug("Election already in progress, ignoring")
                    return
                
                # Start election
                if not self.state.start_election():
                    return
                
                self.logger.info(
                    f"Starting election (node_id={self.config.node_id})"
                )
            
            # Get higher peers
            higher_peers = self.config.get_higher_peers()
            
            if not higher_peers:
                # Bully rule: if no higher-id nodes exist, we win immediately.
                self.logger.info("No higher peers, becoming leader immediately")
                self._become_leader()
                return
            
            # Ask all higher-id nodes to take over if they are alive.
            election_msg = build_election(self.config.node_id)
            
            self.logger.debug(
                f"Sending ELECTION to {len(higher_peers)} higher peers"
            )
            
            for peer in higher_peers:
                send_message(peer, election_msg, logger=self.logger)
            
            # Start timeout timer for waiting for OK/COORDINATOR
            self._start_election_timer()
    
    def handle_message(self, message: Message) -> None:
        """
        Handle an incoming election-related message.
        
        Routes to appropriate handler based on message type.
        
        Args:
            message: Received message
        """
        if message.type == MessageType.ELECTION:
            self._handle_election(message)
        elif message.type == MessageType.OK:
            self._handle_ok(message)
        elif message.type == MessageType.COORDINATOR:
            self._handle_coordinator(message)
    
    def _handle_election(self, message: Message) -> None:
        """
        Handle an ELECTION message from another node.
        
        If the sender has lower ID, respond with OK and start own election.
        
        Args:
            message: ELECTION message
        """
        sender_id = message.sender_id
        
        self.logger.info(
            f"Received ELECTION from node {sender_id}"
        )
        
        # Higher-id nodes "bully" lower-id candidates: reply OK and run our own election.
        if sender_id < self.config.node_id:
            # Send OK to the sender
            sender_peer = self.config.get_peer_by_id(sender_id)
            if sender_peer:
                ok_msg = build_ok(
                    self.config.node_id, 
                    in_response_to=message.message_id
                )
                send_message(sender_peer, ok_msg, logger=self.logger)
                self.logger.debug(f"Sent OK to node {sender_id}")
            
            # Start our own election (we have higher priority)
            self.start_election()
    
    def _handle_ok(self, message: Message) -> None:
        """
        Handle an OK message from a higher node.
        
        This means a higher node is alive and will take over.
        We wait for COORDINATOR.
        
        Args:
            message: OK message
        """
        sender_id = message.sender_id
        
        self.logger.info(
            f"Received OK from node {sender_id}, waiting for COORDINATOR"
        )
        
        # OK means a higher node is alive; we now wait for COORDINATOR.
        with self.state:
            self.state.ok_received = True
        
        # Cancel current timer and start new one for COORDINATOR
        self._cancel_election_timer()
        self._start_election_timer()
    
    def _handle_coordinator(self, message: Message) -> None:
        """
        Handle a COORDINATOR message announcing a new leader.
        
        Args:
            message: COORDINATOR message
        """
        sender_id = message.sender_id
        leader_id = message.payload.get("leader_id", sender_id)
        
        self.logger.info(
            f"Received COORDINATOR from node {sender_id}, "
            f"new leader is {leader_id}"
        )
        
        # Accept the announced leader and end this election round.
        # Cancel any pending election timer
        self._cancel_election_timer()
        
        # Update state
        with self.state:
            old_leader = self.state.leader_id
            self.state.become_follower(leader_id)
        
        # Notify callback
        if self.on_leader_changed and leader_id != old_leader:
            self.on_leader_changed(leader_id)
    
    def _become_leader(self) -> None:
        """
        Transition this node to leader role.
        
        Broadcasts COORDINATOR to all peers.
        """
        self._cancel_election_timer()
        
        with self.state:
            self.state.become_leader()
            self.state.leader_id = self.config.node_id
        
        self.logger.info(
            f"Node {self.config.node_id} is now the LEADER"
        )
        
        # Broadcast COORDINATOR to all peers
        coordinator_msg = build_coordinator(self.config.node_id)
        broadcast_message(self.config.peers, coordinator_msg, logger=self.logger)
        
        # Notify callback
        if self.on_become_leader:
            self.on_become_leader()
        
        if self.on_leader_changed:
            self.on_leader_changed(self.config.node_id)
    
    def _start_election_timer(self) -> None:
        """Start the election timeout timer."""
        self._cancel_election_timer()
        
        self._election_timer = threading.Timer(
            self.config.election_timeout,
            self._on_election_timeout
        )
        self._election_timer.daemon = True
        self._election_timer.start()
        
        self.logger.debug(
            f"Election timer started ({self.config.election_timeout}s)"
        )
    
    def _cancel_election_timer(self) -> None:
        """Cancel any pending election timer."""
        if self._election_timer:
            self._election_timer.cancel()
            self._election_timer = None
    
    def _on_election_timeout(self) -> None:
        """
        Called when election timer expires.
        
        If we're still waiting (no COORDINATOR received), become leader.
        """
        # Two outcomes:
        # - no OK: we are the highest alive node -> become leader
        # - OK but no COORDINATOR: restart election
        self.logger.debug("Election timeout expired")
        
        with self.state:
            if not self.state.election_in_progress:
                # Election was resolved by COORDINATOR
                return
            
            if self.state.ok_received:
                # Got OK but no COORDINATOR - higher node might have failed
                # during election. Restart election.
                self.logger.warning(
                    "Got OK but no COORDINATOR, restarting election"
                )
                self.state.election_in_progress = False
        
        # Either no OK received (we win) or OK but no COORDINATOR
        with self._election_lock:
            with self.state:
                if self.state.election_in_progress and not self.state.ok_received:
                    # No OK received - we are the highest alive node
                    self.logger.info(
                        "No OK received within timeout, becoming leader"
                    )
                    self._become_leader()
                elif not self.state.election_in_progress:
                    return
                else:
                    # OK received but no COORDINATOR - restart
                    self.state.election_in_progress = False
                    self.start_election()
    
    def stop(self) -> None:
        """Stop the election handler and cancel any pending timers."""
        self._cancel_election_timer()
        self.logger.debug("Election handler stopped")
