"""
TCP Client for sending outgoing messages.

Implements simple connect-send-close per message pattern.
"""

import logging
import socket
from typing import Optional

from ..models import Message, Peer
from ..protocol import encode_message


# Default connection and send timeout
DEFAULT_TIMEOUT = 5.0


def send_message(
    peer: Peer,
    message: Message,
    timeout: float = DEFAULT_TIMEOUT,
    logger: Optional[logging.Logger] = None
) -> bool:
    """
    Send a message to a peer using TCP.
    
    Opens a new connection, sends the message, and closes.
    This is a simple connect-send-close pattern suitable for
    low-frequency messaging.
    
    Args:
        peer: Target peer to send to
        message: Message to send
        timeout: Connection and send timeout in seconds
        logger: Optional logger instance
        
    Returns:
        True if message was sent successfully, False otherwise
    """
    logger = logger or logging.getLogger(__name__)
    
    sock = None
    try:
        # Create socket and connect
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect(peer.address)
        
        # Send message
        data = encode_message(message)
        sock.sendall(data)
        
        logger.debug(
            f"Sent {message.type} to node {peer.node_id} "
            f"at {peer.host}:{peer.port}"
        )
        return True
        
    except socket.timeout:
        logger.warning(
            f"Timeout sending {message.type} to node {peer.node_id} "
            f"at {peer.host}:{peer.port}"
        )
        return False
        
    except ConnectionRefusedError:
        logger.warning(
            f"Connection refused by node {peer.node_id} "
            f"at {peer.host}:{peer.port}"
        )
        return False
        
    except OSError as e:
        logger.warning(
            f"Network error sending to node {peer.node_id} "
            f"at {peer.host}:{peer.port}: {e}"
        )
        return False
        
    except Exception as e:
        logger.error(
            f"Unexpected error sending to node {peer.node_id} "
            f"at {peer.host}:{peer.port}: {e}"
        )
        return False
        
    finally:
        if sock:
            try:
                sock.close()
            except Exception:
                pass


def broadcast_message(
    peers: list[Peer],
    message: Message,
    timeout: float = DEFAULT_TIMEOUT,
    logger: Optional[logging.Logger] = None
) -> dict[int, bool]:
    """
    Broadcast a message to multiple peers.
    
    Sends the message to each peer sequentially.
    
    Args:
        peers: List of peers to send to
        message: Message to broadcast
        timeout: Connection and send timeout per peer
        logger: Optional logger instance
        
    Returns:
        Dictionary mapping node_id to success (True/False)
        
    Note:
        TODO: Consider parallel sending for better performance.
        For now, sequential sending is simpler and sufficient.
    """
    logger = logger or logging.getLogger(__name__)
    results = {}
    
    for peer in peers:
        results[peer.node_id] = send_message(peer, message, timeout, logger)
    
    return results


def send_message_with_response(
    peer: Peer,
    message: Message,
    timeout: float = DEFAULT_TIMEOUT,
    logger: Optional[logging.Logger] = None
) -> Optional[bytes]:
    """
    Send a message and wait for a response.
    
    Note: This is reserved for future use. Current protocol
    uses fire-and-forget messaging with separate response handling.
    
    Args:
        peer: Target peer
        message: Message to send
        timeout: Total timeout for send and receive
        logger: Optional logger instance
        
    Returns:
        Response bytes if received, None otherwise
        
    TODO: Implement if request-response pattern is needed.
    """
    logger = logger or logging.getLogger(__name__)
    
    sock = None
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect(peer.address)
        
        # Send message
        data = encode_message(message)
        sock.sendall(data)
        
        # Wait for response
        response = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            response += chunk
            if b"\n" in response:
                break
        
        return response if response else None
        
    except Exception as e:
        logger.warning(f"Error in request-response to {peer}: {e}")
        return None
        
    finally:
        if sock:
            try:
                sock.close()
            except Exception:
                pass
