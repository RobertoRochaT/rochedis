from main import *
import time
import logging

# Configure client logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
client_logger = logging.getLogger('rochedis_client')

class Client(object):
    def __init__(self,host='127.0.0.1', port=31337, retry_attempts=3):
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
        
        # Test connection with a simple ping
        try:
            # Try to send/receive data to test connection
            self._socket.send(b'')
        except socket.error:
            self._connect()

    def execute(self, *args):
        """Execute a command with automatic reconnection"""
        for attempt in range(self._retry_attempts):
            try:
                self._ensure_connected()
                self._protocol.write_response(self._fh, args)
                resp = self._protocol.handle_request(self._fh)

                if isinstance(resp,Error):
                    raise CommandError(resp.message)
                return resp
            
            except (socket.error, ConnectionError, Disconnect) as e:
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
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def get(self, key):
        return self.execute('GET', key)

    def set(self, key, value):
        return self.execute('SET', key, value)

    def delete(self, key):
        return self.execute('DELETE', key)

    def flush(self):
        return self.execute('FLUSH')

    def mget(self, *keys):
        return self.execute('MGET', *keys)

    def mset(self, *items):
        return self.execute('MSET', *items)
    
    def incr(self, key, amount=1):
        return self.execute('INCR', key, amount)
    
    def decr(self, key, amount=1):
        return self.execute('DECR', key, amount)
    
    def exists(self, key):
        return self.execute('EXISTS', key)
    
    def keys(self, pattern='*'):
        return self.execute('KEYS', pattern)
    
    def expire(self, key, seconds):
        return self.execute('EXPIRE', key, seconds)
    
    def ttl(self, key):
        return self.execute('TTL', key)
    
    def append(self, key, value):
        return self.execute('APPEND', key, value)
    
    def strlen(self, key):
        return self.execute('STRLEN', key)
    
    def type(self, key):
        return self.execute('TYPE', key)

if __name__ == '__main__':
    from gevent import monkey; monkey.patch_all()
    Server().run()
    
