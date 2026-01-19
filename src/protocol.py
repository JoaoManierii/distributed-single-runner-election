"""
NDJSON Protocol implementation for message serialization.

Messages are serialized as newline-delimited JSON (NDJSON):
each message is a single JSON object followed by '\\n'.
"""

import json
import time
import uuid
from typing import Any, Optional

from .models import Message, MessageType


class ProtocolError(Exception):
    """Raised when message parsing or validation fails."""
    pass


# Required fields in every message
REQUIRED_FIELDS = {"type", "sender_id", "message_id", "timestamp"}

# Valid message types
VALID_MESSAGE_TYPES = {
    MessageType.HEARTBEAT,
    MessageType.ELECTION,
    MessageType.OK,
    MessageType.COORDINATOR,
    MessageType.PING,
}


def build_message(
    msg_type: str,
    sender_id: int,
    payload: Optional[dict] = None,
    term: Optional[int] = None
) -> Message:
    """
    Build a new Message with auto-generated message_id and timestamp.
    
    Args:
        msg_type: Message type (HEARTBEAT, ELECTION, OK, COORDINATOR, PING)
        sender_id: node_id of the sender
        payload: Optional additional data
        term: Optional election term/epoch
        
    Returns:
        New Message instance
    """
    return Message(
        type=msg_type,
        sender_id=sender_id,
        payload=payload or {},
        message_id=str(uuid.uuid4()),
        timestamp=time.time(),
        term=term
    )


def serialize_message(message: Message) -> str:
    """
    Serialize a Message to NDJSON format (JSON + newline).
    
    Args:
        message: Message to serialize
        
    Returns:
        JSON string followed by newline
    """
    data = {
        "type": message.type,
        "sender_id": message.sender_id,
        "payload": message.payload,
        "message_id": message.message_id,
        "timestamp": message.timestamp,
    }
    
    if message.term is not None:
        data["term"] = message.term
    
    return json.dumps(data, separators=(",", ":")) + "\n"


def parse_message(line: str) -> Message:
    """
    Parse an NDJSON line into a Message.
    
    Args:
        line: JSON string (with or without trailing newline)
        
    Returns:
        Parsed Message instance
        
    Raises:
        ProtocolError: If parsing fails or message is invalid
    """
    line = line.strip()
    
    if not line:
        raise ProtocolError("Empty message line")
    
    # Parse JSON
    try:
        data = json.loads(line)
    except json.JSONDecodeError as e:
        raise ProtocolError(f"Invalid JSON: {e}")
    
    if not isinstance(data, dict):
        raise ProtocolError(f"Message must be a JSON object, got {type(data).__name__}")
    
    # Validate required fields
    missing_fields = REQUIRED_FIELDS - set(data.keys())
    if missing_fields:
        raise ProtocolError(f"Missing required fields: {missing_fields}")
    
    # Validate field types
    msg_type = data.get("type")
    if not isinstance(msg_type, str):
        raise ProtocolError(f"'type' must be string, got {type(msg_type).__name__}")
    
    if msg_type not in VALID_MESSAGE_TYPES:
        raise ProtocolError(f"Unknown message type: {msg_type}")
    
    sender_id = data.get("sender_id")
    if not isinstance(sender_id, int):
        raise ProtocolError(f"'sender_id' must be int, got {type(sender_id).__name__}")
    
    message_id = data.get("message_id")
    if not isinstance(message_id, str):
        raise ProtocolError(f"'message_id' must be string, got {type(message_id).__name__}")
    
    timestamp = data.get("timestamp")
    if not isinstance(timestamp, (int, float)):
        raise ProtocolError(f"'timestamp' must be number, got {type(timestamp).__name__}")
    
    # Optional fields
    payload = data.get("payload", {})
    if not isinstance(payload, dict):
        raise ProtocolError(f"'payload' must be dict, got {type(payload).__name__}")
    
    term = data.get("term")
    if term is not None and not isinstance(term, int):
        raise ProtocolError(f"'term' must be int or null, got {type(term).__name__}")
    
    return Message(
        type=msg_type,
        sender_id=sender_id,
        payload=payload,
        message_id=message_id,
        timestamp=float(timestamp),
        term=term
    )


def encode_message(message: Message) -> bytes:
    """
    Encode a Message to bytes for network transmission.
    
    Args:
        message: Message to encode
        
    Returns:
        UTF-8 encoded bytes
    """
    return serialize_message(message).encode("utf-8")


def decode_message(data: bytes) -> Message:
    """
    Decode bytes received from network into a Message.
    
    Args:
        data: UTF-8 encoded bytes
        
    Returns:
        Parsed Message instance
        
    Raises:
        ProtocolError: If decoding or parsing fails
    """
    try:
        line = data.decode("utf-8")
    except UnicodeDecodeError as e:
        raise ProtocolError(f"Invalid UTF-8 encoding: {e}")
    
    return parse_message(line)


# =============================================================================
# Convenience builders for specific message types
# =============================================================================

def build_heartbeat(sender_id: int, term: Optional[int] = None) -> Message:
    """Build a HEARTBEAT message."""
    return build_message(MessageType.HEARTBEAT, sender_id, term=term)


def build_election(sender_id: int) -> Message:
    """Build an ELECTION message."""
    return build_message(MessageType.ELECTION, sender_id)


def build_ok(sender_id: int, in_response_to: Optional[str] = None) -> Message:
    """Build an OK message."""
    payload = {}
    if in_response_to:
        payload["in_response_to"] = in_response_to
    return build_message(MessageType.OK, sender_id, payload=payload)


def build_coordinator(sender_id: int) -> Message:
    """Build a COORDINATOR message."""
    return build_message(
        MessageType.COORDINATOR, 
        sender_id, 
        payload={"leader_id": sender_id}
    )


def build_ping(sender_id: int) -> Message:
    """Build a PING message."""
    return build_message(MessageType.PING, sender_id)
