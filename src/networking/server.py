"""
TCP Server for receiving incoming messages.

The server listens on a configured host:port and handles incoming
connections in separate threads. Each message is parsed and placed
in a thread-safe inbound queue.
"""

import logging
import socket
import threading
from queue import Queue
from typing import Callable, Optional

from ..models import Message
from ..protocol import parse_message, ProtocolError


# Buffer size for socket recv
RECV_BUFFER_SIZE = 4096

# Connection timeout in seconds
CONNECTION_TIMEOUT = 30.0


class TCPServer:
    """
    TCP server that receives NDJSON messages and queues them.
    
    Each incoming connection is handled in a separate thread.
    Messages are parsed and placed in the inbound queue as tuples
    of (Message, remote_address).
    
    Attributes:
        host: Host address to bind
        port: Port number to bind
        inbound_queue: Thread-safe queue for received messages
    """
    
    def __init__(
        self,
        host: str,
        port: int,
        inbound_queue: Queue,
        logger: Optional[logging.Logger] = None
    ):
        """
        Initialize the TCP server.
        
        Args:
            host: Host address to bind
            port: Port number to bind
            inbound_queue: Queue to place received messages
            logger: Optional logger instance
        """
        self.host = host
        self.port = port
        self.inbound_queue = inbound_queue
        self.logger = logger or logging.getLogger(__name__)
        
        self._server_socket: Optional[socket.socket] = None
        self._accept_thread: Optional[threading.Thread] = None
        self._running = threading.Event()
        self._client_threads: list[threading.Thread] = []
        self._threads_lock = threading.Lock()
    
    def start(self) -> None:
        """
        Start the TCP server.
        
        Creates a server socket and starts the accept loop thread.
        
        Raises:
            RuntimeError: If server is already running
            OSError: If binding fails
        """
        if self._running.is_set():
            raise RuntimeError("Server is already running")
        
        self.logger.info(f"Starting TCP server on {self.host}:{self.port}")
        
        # Create and configure server socket
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.settimeout(1.0)  # Allow periodic checking of _running
        
        try:
            self._server_socket.bind((self.host, self.port))
            self._server_socket.listen(10)
        except OSError as e:
            self._server_socket.close()
            self._server_socket = None
            raise
        
        self._running.set()
        
        # Start accept loop thread
        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name=f"TCPServer-Accept-{self.port}",
            daemon=True
        )
        self._accept_thread.start()
        
        self.logger.info(f"TCP server started on {self.host}:{self.port}")
    
    def stop(self) -> None:
        """
        Stop the TCP server gracefully.
        
        Signals the accept loop to stop, closes the server socket,
        and waits for all handler threads to complete.
        """
        if not self._running.is_set():
            return
        
        self.logger.info("Stopping TCP server...")
        self._running.clear()
        
        # Close server socket to unblock accept()
        if self._server_socket:
            try:
                self._server_socket.close()
            except Exception as e:
                self.logger.warning(f"Error closing server socket: {e}")
            self._server_socket = None
        
        # Wait for accept thread
        if self._accept_thread and self._accept_thread.is_alive():
            self._accept_thread.join(timeout=2.0)
        
        # Wait for client handler threads
        with self._threads_lock:
            threads = list(self._client_threads)
        
        for thread in threads:
            if thread.is_alive():
                thread.join(timeout=1.0)
        
        self.logger.info("TCP server stopped")
    
    def is_running(self) -> bool:
        """Check if server is currently running."""
        return self._running.is_set()
    
    def _accept_loop(self) -> None:
        """
        Accept loop that runs in a separate thread.
        
        Accepts incoming connections and spawns handler threads.
        """
        self.logger.debug("Accept loop started")
        
        while self._running.is_set():
            try:
                client_socket, client_addr = self._server_socket.accept()
                self.logger.debug(f"Accepted connection from {client_addr}")
                
                # Start handler thread for this connection
                handler_thread = threading.Thread(
                    target=self._handle_connection,
                    args=(client_socket, client_addr),
                    name=f"TCPServer-Handler-{client_addr[1]}",
                    daemon=True
                )
                
                with self._threads_lock:
                    self._client_threads.append(handler_thread)
                
                handler_thread.start()
                
            except socket.timeout:
                # Normal timeout, check if we should keep running
                continue
            except OSError as e:
                if self._running.is_set():
                    self.logger.error(f"Accept error: {e}")
                break
        
        self.logger.debug("Accept loop ended")
    
    def _handle_connection(
        self,
        client_socket: socket.socket,
        client_addr: tuple[str, int]
    ) -> None:
        """
        Handle a single client connection.
        
        Reads lines from the socket, parses messages, and queues them.
        
        Args:
            client_socket: Connected client socket
            client_addr: Client address tuple (host, port)
        """
        client_socket.settimeout(CONNECTION_TIMEOUT)
        buffer = ""
        
        try:
            while self._running.is_set():
                try:
                    data = client_socket.recv(RECV_BUFFER_SIZE)
                    if not data:
                        # Connection closed by client
                        break
                    
                    buffer += data.decode("utf-8")
                    
                    # Process complete lines
                    while "\n" in buffer:
                        line, buffer = buffer.split("\n", 1)
                        line = line.strip()
                        
                        if not line:
                            continue
                        
                        try:
                            message = parse_message(line)
                            self.inbound_queue.put((message, client_addr))
                            self.logger.debug(
                                f"Received {message.type} from {message.sender_id}"
                            )
                        except ProtocolError as e:
                            self.logger.warning(
                                f"Protocol error from {client_addr}: {e}"
                            )
                
                except socket.timeout:
                    # No data received within timeout
                    break
                except UnicodeDecodeError as e:
                    self.logger.warning(f"Decode error from {client_addr}: {e}")
                    break
        
        except Exception as e:
            self.logger.error(f"Handler error for {client_addr}: {e}")
        
        finally:
            try:
                client_socket.close()
            except Exception:
                pass
            
            # Remove from threads list
            with self._threads_lock:
                current_thread = threading.current_thread()
                if current_thread in self._client_threads:
                    self._client_threads.remove(current_thread)
            
            self.logger.debug(f"Connection from {client_addr} closed")
