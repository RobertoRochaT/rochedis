#!/usr/bin/env python3
"""
Client for Rochedis server (compatible with both gevent and standard library versions)
"""

import socket
import time
import logging
from collections import namedtuple
from io import BytesIO

# Import protocol handler
try:
    from server_stdlib import ProtocolHandler, CommandError, Error, Disconnect
except ImportError:
    from main import ProtocolHandler, CommandError, Error, Disconnect

# Configure client logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
client_logger = logging.getLogger('rochedis_client')


class RochedisClient(object):
    """Thread-safe Rochedis client with automatic reconnection"""
    
    def __init__(self, host='127.0.0.1', port=31337, retry_attempts=3):
        self._protocol = ProtocolHandler()
        self._host = host
        self._port = port
        self._retry_attempts = retry_attempts
        self._socket = None
        self._fh = None
        self._connect()
    
    def _connect(self):
        """Establish connection to server"""
        for attempt in range(self._retry_attempts):
            try:
                if self._socket:
                    self._socket.close()
                
                client_logger.info(f"Attempting to connect to {self._host}:{self._port} (attempt {attempt + 1})")
                self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self._socket.settimeout(10)  # 10 second timeout
                self._socket.connect((self._host, self._port))
                self._fh = self._socket.makefile('rwb')
                client_logger.info(f"Successfully connected to {self._host}:{self._port}")
                return
            except socket.error as e:
                client_logger.warning(f"Connection attempt {attempt + 1} failed: {e}")
                if attempt < self._retry_attempts - 1:
                    time.sleep(0.5 * (2 ** attempt))  # Exponential backoff
                else:
                    raise ConnectionError(f"Failed to connect after {self._retry_attempts} attempts: {e}")
    
    def _ensure_connected(self):
        """Ensure connection is active, reconnect if needed"""
        if not self._socket:
            self._connect()
            return
        
        # Test connection with a simple ping-like operation
        try:
            # Try to send empty data to test connection
            self._socket.send(b'')
        except socket.error:
            client_logger.info("Connection lost, attempting to reconnect...")
            self._connect()
    
    def execute(self, *args):
        """Execute a command with automatic reconnection"""
        for attempt in range(self._retry_attempts):
            try:
                self._ensure_connected()
                self._protocol.write_response(self._fh, args)
                resp = self._protocol.handle_request(self._fh)

                if isinstance(resp, Error):
                    raise CommandError(resp.message)
                return resp
            
            except (socket.error, ConnectionError, Disconnect) as e:
                client_logger.warning(f"Command execution failed (attempt {attempt + 1}): {e}")
                if attempt < self._retry_attempts - 1:
                    time.sleep(0.1 * (2 ** attempt))
                    continue
                else:
                    raise ConnectionError(f"Command failed after {self._retry_attempts} attempts: {e}")
    
    def close(self):
        """Close the connection"""
        try:
            if self._fh:
                self._fh.close()
            if self._socket:
                self._socket.close()
        except:
            pass
        self._socket = None
        self._fh = None
        client_logger.info("Connection closed")
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
    
    # Redis-like command methods
    def ping(self):
        """Test server connectivity"""
        return self.execute('PING')
    
    def get(self, key):
        """Get value for key"""
        return self.execute('GET', key)

    def set(self, key, value):
        """Set key to value"""
        return self.execute('SET', key, value)

    def delete(self, key):
        """Delete key"""
        return self.execute('DELETE', key)

    def flush(self):
        """Clear all keys"""
        return self.execute('FLUSH')

    def mget(self, *keys):
        """Get multiple keys"""
        return self.execute('MGET', *keys)

    def mset(self, *items):
        """Set multiple key-value pairs"""
        return self.execute('MSET', *items)
    
    def incr(self, key, amount=1):
        """Increment key by amount"""
        return self.execute('INCR', key, amount)
    
    def decr(self, key, amount=1):
        """Decrement key by amount"""
        return self.execute('DECR', key, amount)
    
    def exists(self, key):
        """Check if key exists"""
        return self.execute('EXISTS', key)
    
    def keys(self, pattern='*'):
        """Get keys matching pattern"""
        return self.execute('KEYS', pattern)
    
    def expire(self, key, seconds):
        """Set expiration for key"""
        return self.execute('EXPIRE', key, seconds)
    
    def ttl(self, key):
        """Get time to live for key"""
        return self.execute('TTL', key)
    
    def append(self, key, value):
        """Append to string value"""
        return self.execute('APPEND', key, value)
    
    def strlen(self, key):
        """Get length of string value"""
        return self.execute('STRLEN', key)
    
    def type(self, key):
        """Get type of value"""
        return self.execute('TYPE', key)


def main():
    """Example usage and interactive mode"""
    import argparse
    import readline  # Enable command history
    
    parser = argparse.ArgumentParser(description='Rochedis Client')
    parser.add_argument('--host', default='127.0.0.1', help='Server host')
    parser.add_argument('--port', type=int, default=31337, help='Server port')
    parser.add_argument('--interactive', '-i', action='store_true', 
                       help='Start interactive mode')
    
    args = parser.parse_args()
    
    try:
        with RochedisClient(args.host, args.port) as client:
            if args.interactive:
                print(f"Connected to Rochedis server at {args.host}:{args.port}")
                print("Type 'help' for available commands, 'quit' to exit")
                
                while True:
                    try:
                        command = input("rochedis> ").strip()
                        if not command:
                            continue
                        
                        if command.lower() in ['quit', 'exit']:
                            break
                        elif command.lower() == 'help':
                            print("Available commands:")
                            print("  GET key")
                            print("  SET key value")
                            print("  DELETE key")
                            print("  EXISTS key")
                            print("  KEYS [pattern]")
                            print("  INCR key [amount]")
                            print("  DECR key [amount]")
                            print("  EXPIRE key seconds")
                            print("  TTL key")
                            print("  APPEND key value")
                            print("  STRLEN key")
                            print("  TYPE key")
                            print("  FLUSH")
                            print("  PING")
                            continue
                        
                        # Parse and execute command
                        parts = command.split()
                        cmd = parts[0].upper()
                        args = parts[1:]
                        
                        result = client.execute(cmd, *args)
                        print(f"-> {result}")
                        
                    except (KeyboardInterrupt, EOFError):
                        break
                    except Exception as e:
                        print(f"Error: {e}")
                
                print("\\nGoodbye!")
            else:
                # Example operations
                print("Running example operations...")
                
                print(f"PING: {client.ping()}")
                print(f"SET test_key test_value: {client.set('test_key', 'test_value')}")
                print(f"GET test_key: {client.get('test_key')}")
                print(f"EXISTS test_key: {client.exists('test_key')}")
                print(f"INCR counter: {client.incr('counter')}")
                print(f"INCR counter 5: {client.incr('counter', 5)}")
                print(f"GET counter: {client.get('counter')}")
                print(f"KEYS *: {client.keys('*')}")
                
    except Exception as e:
        print(f"Client error: {e}")


if __name__ == '__main__':
    main()