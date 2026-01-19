"""
Data models for the distributed election system.

Contains dataclasses for configuration, messages, and node state management.
"""

from dataclasses import dataclass, field
from threading import Lock
from typing import Optional
import time as time_module


# =============================================================================
# Node Role Constants
# =============================================================================

class NodeRole:
    """
    Enum-like constants for node roles in the cluster.
    
    FOLLOWER: Node is following a leader
    CANDIDATE: Node is participating in an election
    LEADER: Node is the current leader
    """
    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"


# =============================================================================
# Peer Configuration
# =============================================================================

@dataclass(frozen=True)
class Peer:
    """
    Represents a peer node in the cluster.
    
    Attributes:
        node_id: Unique identifier for the peer
        host: Network host address
        port: Network port number
    """
    node_id: int
    host: str
    port: int
    
    def __str__(self) -> str:
        return f"Peer(id={self.node_id}, {self.host}:{self.port})"
    
    @property
    def address(self) -> tuple[str, int]:
        """Returns (host, port) tuple for socket operations."""
        return (self.host, self.port)


# =============================================================================
# Node Configuration
# =============================================================================

@dataclass(frozen=True)
class NodeConfig:
    """
    Configuration for a node in the cluster.
    
    Attributes:
        node_id: Unique identifier for this node
        host: Host to bind the server socket
        port: Port to bind the server socket
        peers: List of peer nodes
        heartbeat_interval: Seconds between leader heartbeats
        heartbeat_timeout: Seconds before suspecting leader failure
        election_timeout: Seconds to wait during election phases
        job_interval: Seconds between job executions
    """
    node_id: int
    host: str
    port: int
    peers: list[Peer]
    heartbeat_interval: float = 2.0
    heartbeat_timeout: float = 6.0
    election_timeout: float = 5.0
    job_interval: float = 5.0
    
    def get_higher_peers(self) -> list[Peer]:
        """Returns peers with higher node_id than this node."""
        return [p for p in self.peers if p.node_id > self.node_id]
    
    def get_lower_peers(self) -> list[Peer]:
        """Returns peers with lower node_id than this node."""
        return [p for p in self.peers if p.node_id < self.node_id]
    
    def get_peer_by_id(self, node_id: int) -> Optional[Peer]:
        """Returns peer with given node_id, or None if not found."""
        for p in self.peers:
            if p.node_id == node_id:
                return p
        return None


# =============================================================================
# Message
# =============================================================================

@dataclass
class Message:
    """
    Represents a message in the NDJSON protocol.
    
    Attributes:
        type: Message type (HEARTBEAT, ELECTION, OK, COORDINATOR, PING)
        sender_id: node_id of the message sender
        payload: Additional message-specific data
        message_id: Unique identifier for this message (UUID4 string)
        timestamp: Unix timestamp when message was created
        term: Optional election term/epoch (reserved for future use)
    """
    type: str
    sender_id: int
    payload: dict
    message_id: str
    timestamp: float
    term: Optional[int] = None
    
    def __str__(self) -> str:
        return f"Message({self.type} from node {self.sender_id})"


# =============================================================================
# Message Types
# =============================================================================

class MessageType:
    """
    Constants for message types in the protocol.
    """
    HEARTBEAT = "HEARTBEAT"      # Leader -> Followers: "I'm alive"
    ELECTION = "ELECTION"        # Candidate -> Higher nodes: "Starting election"
    OK = "OK"                    # Higher node -> Candidate: "I'm alive, wait"
    COORDINATOR = "COORDINATOR"  # New leader -> All: "I'm the leader"
    PING = "PING"                # Health check (reserved)


# =============================================================================
# Node State
# =============================================================================

@dataclass
class NodeState:
    """
    Thread-safe state container for a node.
    
    All state modifications should be done while holding the lock.
    
    Attributes:
        role: Current role of the node
        leader_id: node_id of the current leader (None if unknown)
        last_heartbeat_ts: Timestamp of last heartbeat received
        election_in_progress: Whether an election is currently running
        _lock: Threading lock for thread-safe access
    """
    role: str = field(default=NodeRole.FOLLOWER)
    leader_id: Optional[int] = field(default=None)
    last_heartbeat_ts: float = field(default_factory=time_module.time)
    election_in_progress: bool = field(default=False)
    ok_received: bool = field(default=False)
    _lock: Lock = field(default_factory=Lock, repr=False)
    
    def acquire_lock(self) -> bool:
        """Acquire the state lock."""
        return self._lock.acquire()
    
    def release_lock(self) -> None:
        """Release the state lock."""
        self._lock.release()
    
    def __enter__(self):
        """Context manager entry - acquire lock."""
        self._lock.acquire()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit - release lock."""
        self._lock.release()
        return False
    
    def set_role(self, role: str) -> None:
        """Set node role (must hold lock)."""
        self.role = role
    
    def set_leader(self, leader_id: Optional[int]) -> None:
        """Set leader ID (must hold lock)."""
        self.leader_id = leader_id
    
    def update_heartbeat(self) -> None:
        """Update last heartbeat timestamp to now (must hold lock)."""
        self.last_heartbeat_ts = time_module.time()
    
    def start_election(self) -> bool:
        """
        Attempt to start an election.
        Returns True if election started, False if already in progress.
        Must hold lock.
        """
        if self.election_in_progress:
            return False
        self.election_in_progress = True
        self.ok_received = False
        self.role = NodeRole.CANDIDATE
        return True
    
    def end_election(self) -> None:
        """End the current election (must hold lock)."""
        self.election_in_progress = False
        self.ok_received = False
    
    def become_leader(self) -> None:
        """Transition to leader role (must hold lock)."""
        self.role = NodeRole.LEADER
        self.election_in_progress = False
        self.ok_received = False
    
    def become_follower(self, leader_id: int) -> None:
        """Transition to follower role (must hold lock)."""
        self.role = NodeRole.FOLLOWER
        self.leader_id = leader_id
        self.election_in_progress = False
        self.ok_received = False
        self.update_heartbeat()
    
    def is_leader(self) -> bool:
        """Check if this node is currently the leader."""
        return self.role == NodeRole.LEADER
    
    def is_follower(self) -> bool:
        """Check if this node is currently a follower."""
        return self.role == NodeRole.FOLLOWER
    
    def is_candidate(self) -> bool:
        """Check if this node is currently a candidate."""
        return self.role == NodeRole.CANDIDATE
