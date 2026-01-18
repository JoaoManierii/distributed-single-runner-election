"""
Configuration parsing for the distributed election system.

Handles CLI argument parsing and configuration construction.
"""

import argparse
from typing import Optional

from .models import NodeConfig, Peer


def parse_peers(peers_str: str) -> list[Peer]:
    """
    Parse a comma-separated peers string into a list of Peer objects.
    
    Format: "id:host:port,id:host:port,..."
    Example: "2:127.0.0.1:5002,3:127.0.0.1:5003"
    
    Args:
        peers_str: Comma-separated peer definitions
        
    Returns:
        List of Peer objects
        
    Raises:
        ValueError: If peer format is invalid
    """
    peers = []
    
    if not peers_str.strip():
        return peers
    
    for peer_def in peers_str.split(","):
        peer_def = peer_def.strip()
        if not peer_def:
            continue
            
        parts = peer_def.split(":")
        if len(parts) != 3:
            raise ValueError(
                f"Invalid peer format: '{peer_def}'. "
                f"Expected 'id:host:port'"
            )
        
        try:
            node_id = int(parts[0])
            host = parts[1]
            port = int(parts[2])
        except ValueError as e:
            raise ValueError(
                f"Invalid peer format: '{peer_def}'. "
                f"node_id and port must be integers. Error: {e}"
            )
        
        peers.append(Peer(node_id=node_id, host=host, port=port))
    
    return peers


def create_argument_parser() -> argparse.ArgumentParser:
    """
    Create and configure the CLI argument parser.
    
    Returns:
        Configured ArgumentParser instance
    """
    parser = argparse.ArgumentParser(
        description="Distributed Single Runner Election Node",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    
    # Required arguments
    parser.add_argument(
        "--node-id",
        type=int,
        required=True,
        help="Unique integer identifier for this node"
    )
    
    parser.add_argument(
        "--port",
        type=int,
        required=True,
        help="Port to bind the TCP server"
    )
    
    parser.add_argument(
        "--peers",
        type=str,
        required=True,
        help="Comma-separated peer list: 'id:host:port,id:host:port,...'"
    )
    
    # Optional arguments with defaults
    parser.add_argument(
        "--host",
        type=str,
        default="127.0.0.1",
        help="Host to bind the TCP server"
    )
    
    parser.add_argument(
        "--heartbeat-interval",
        type=float,
        default=2.0,
        help="Seconds between leader heartbeats"
    )
    
    parser.add_argument(
        "--heartbeat-timeout",
        type=float,
        default=6.0,
        help="Seconds before suspecting leader failure"
    )
    
    parser.add_argument(
        "--election-timeout",
        type=float,
        default=5.0,
        help="Seconds to wait during election phases"
    )
    
    parser.add_argument(
        "--job-interval",
        type=float,
        default=5.0,
        help="Seconds between job executions (leader only)"
    )
    
    return parser


def parse_args(args: Optional[list[str]] = None) -> argparse.Namespace:
    """
    Parse command line arguments.
    
    Args:
        args: Optional list of arguments (defaults to sys.argv)
        
    Returns:
        Parsed arguments namespace
    """
    parser = create_argument_parser()
    return parser.parse_args(args)


def build_config(args: argparse.Namespace) -> NodeConfig:
    """
    Build a NodeConfig from parsed arguments.
    
    Args:
        args: Parsed command line arguments
        
    Returns:
        NodeConfig instance
        
    Raises:
        ValueError: If configuration is invalid
    """
    # Parse peers string
    peers = parse_peers(args.peers)
    
    # Validate node_id is not in peers
    peer_ids = {p.node_id for p in peers}
    if args.node_id in peer_ids:
        raise ValueError(
            f"node_id {args.node_id} should not be in peers list"
        )
    
    # Validate no duplicate peer IDs
    if len(peer_ids) != len(peers):
        raise ValueError("Duplicate node_id found in peers list")
    
    # Validate timeouts
    if args.heartbeat_timeout <= args.heartbeat_interval:
        raise ValueError(
            "heartbeat_timeout should be greater than heartbeat_interval"
        )
    
    return NodeConfig(
        node_id=args.node_id,
        host=args.host,
        port=args.port,
        peers=peers,
        heartbeat_interval=args.heartbeat_interval,
        heartbeat_timeout=args.heartbeat_timeout,
        election_timeout=args.election_timeout,
        job_interval=args.job_interval
    )


def load_config(args: Optional[list[str]] = None) -> NodeConfig:
    """
    Parse CLI arguments and build configuration.
    
    Convenience function combining parse_args and build_config.
    
    Args:
        args: Optional list of arguments (defaults to sys.argv)
        
    Returns:
        NodeConfig instance
    """
    parsed_args = parse_args(args)
    return build_config(parsed_args)
