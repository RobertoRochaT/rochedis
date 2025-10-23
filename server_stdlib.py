#!/usr/bin/env python3
"""
Alternative Rochedis server implementation using standard library
SocketServer.ThreadingTCPServer instead of gevent
"""

import socketserver
import threading
import socket
from collections import namedtuple
from io import BytesIO
import time
import re
import logging
import json

class CommandError(Exception):
    pass

class Disconnect(Exception):
    pass

Error = namedtuple('Error', ('message',))

class ProtocolHandler(object):
    def __init__(self):
        self.handlers = {
            '+': self.handle_simple_string,
            '-': self.handle_error,
            ':': self.handle_integer,
            '$': self.handle_string,
            '*': self.handle_array,
            '%': self.handle_dict
        }
    
    def handle_request(self, socket_file):
        first_byte = socket_file.read(1)
        if not first_byte:
            raise Disconnect()

        try:
            return self.handlers[first_byte.decode('utf-8')](socket_file)
        except (KeyError, UnicodeDecodeError):
            raise CommandError('bad request')

    def handle_simple_string(self, socket_file):
        return socket_file.readline().decode('utf-8').rstrip('\r\n')

    def handle_error(self, socket_file):
        return Error(socket_file.readline().decode('utf-8').rstrip('\r\n'))

    def handle_integer(self, socket_file):
        return int(socket_file.readline().decode('utf-8').rstrip('\r\n'))

    def handle_string(self, socket_file):
        # First read the length ($<length>\r\n).
        length = int(socket_file.readline().decode('utf-8').rstrip('\r\n'))
        if length == -1:
            return None  # Special-case for NULLs.
        length += 2  # Include the trailing \r\n in count.
        data = socket_file.read(length)
        return data[:-2].decode('utf-8')

    def handle_array(self, socket_file):
        num_elements = int(socket_file.readline().decode('utf-8').rstrip('\r\n'))
        return [self.handle_request(socket_file) for _ in range(num_elements)]

    def handle_dict(self, socket_file):
        num_items = int(socket_file.readline().decode('utf-8').rstrip('\r\n'))
        elements = [self.handle_request(socket_file)
                    for _ in range(num_items * 2)]
        return dict(zip(elements[::2], elements[1::2]))

    def write_response(self, socket_file, data):
        buf = BytesIO()
        self._write(buf, data)
        buf.seek(0)
        socket_file.write(buf.getvalue())
        socket_file.flush()

    def _write(self, buf, data):
        if isinstance(data, str):
            data = data.encode('utf-8')

        if isinstance(data, bytes):
            buf.write(f'${len(data)}\r\n'.encode('utf-8'))
            buf.write(data)
            buf.write(b'\r\n')
        elif isinstance(data, int):
            buf.write(f':{data}\r\n'.encode('utf-8'))
        elif isinstance(data, Error):
            buf.write(f'-{data.message}\r\n'.encode('utf-8'))
        elif isinstance(data, (list, tuple)):
            buf.write(f'*{len(data)}\r\n'.encode('utf-8'))
            for item in data:
                self._write(buf, item)
        elif isinstance(data, dict):
            buf.write(f'%{len(data)}\r\n'.encode('utf-8'))
            for key in data:
                self._write(buf, key)
                self._write(buf, data[key])
        elif data is None:
            buf.write(b'$-1\r\n')
        else:
            raise CommandError('unrecognized type: %s' % type(data))


class RochedisHandler(socketserver.BaseRequestHandler):
    """Request handler for Rochedis server"""
    
    def handle(self):
        """Handle a client connection"""
        self.socket_file = self.request.makefile('rwb')
        client_address = self.client_address
        
        logging.info(f"New connection from {client_address}")
        
        # Set socket timeout
        self.request.settimeout(300)  # 5 minutes timeout
        
        try:
            while True:
                try:
                    data = self.server.protocol.handle_request(self.socket_file)
                except Disconnect:
                    logging.info(f"Client {client_address} disconnected")
                    break
                except socket.error as e:
                    logging.error(f"Socket error with client {client_address}: {e}")
                    break
                except Exception as e:
                    logging.error(f"Unexpected error reading from client {client_address}: {e}")
                    break
                
                try:
                    resp = self.server.get_response(data)
                except CommandError as exc:
                    resp = Error(exc.args[0])
                    logging.warning(f"Command error from {client_address}: {exc.args[0]}")
                except Exception as exc:
                    resp = Error(f"Internal server error: {str(exc)}")
                    logging.error(f"Internal error processing command from {client_address}: {exc}")
                
                try:
                    self.server.protocol.write_response(self.socket_file, resp)
                except socket.error as e:
                    logging.error(f"Error writing response to client {client_address}: {e}")
                    break
                except Exception as e:
                    logging.error(f"Unexpected error writing to client {client_address}: {e}")
                    break
        finally:
            try:
                self.socket_file.close()
            except:
                pass
            logging.info(f"Connection with {client_address} closed")


class ThreadingTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    """Threading TCP Server with proper shutdown"""
    allow_reuse_address = True
    daemon_threads = True


class RochedisServer(ThreadingTCPServer):
    """Main Rochedis server using standard library threading"""
    
    def __init__(self, host='127.0.0.1', port=31337, logfile='rochedis.log', loglevel=logging.INFO):
        # Configure logging
        logging.basicConfig(
            level=loglevel,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler('rochedis_server.log'),
                logging.StreamHandler()
            ]
        )
        
        super().__init__((host, port), RochedisHandler)
        
        self.protocol = ProtocolHandler()
        self._kv = {}
        self._expires = {}
        self._logfile = logfile
        self._lock = threading.RLock()  # Thread-safe operations
        
        logging.info(f"Starting Rochedis server on {host}:{port}")
        logging.info(f"Log file: {logfile}")
        
        # Load data from log file on startup
        self._load_from_log()
        
        self._commands = self.get_commands()
    
    def get_commands(self):
        return {
            'GET': self.get,
            'SET': self.set,
            'DELETE': self.delete,
            'FLUSH': self.flush,
            'MGET': self.mget,
            'MSET': self.mset,
            'INCR': self.incr,
            'DECR': self.decr,
            'EXISTS': self.exists,
            'KEYS': self.keys,
            'EXPIRE': self.expire,
            'TTL': self.ttl,
            'APPEND': self.append,
            'STRLEN': self.strlen,
            'TYPE': self.type_of,
            'PING': self.ping
        }
    
    def get_response(self, data):
        if not isinstance(data, list):
            try:
                data = data.split()
            except:
                raise CommandError('Request must be list or simple string.')
        if not data:
            raise CommandError('Missing command')
        command = data[0].upper()
        if command not in self._commands:
            raise CommandError('Unrecognized command: %s' % command)
        
        # Log write operations for persistence
        write_commands = {'SET', 'DELETE', 'MSET', 'INCR', 'DECR', 'EXPIRE', 'APPEND', 'FLUSH'}
        if command in write_commands:
            self._log_command(data)
        
        return self._commands[command](*data[1:])
    
    def _log_command(self, command_data):
        """Log command to append-only file"""
        try:
            with self._lock:
                with open(self._logfile, 'a') as f:
                    timestamp = time.time()
                    log_entry = f"{timestamp}:{':'.join(str(x) for x in command_data)}\n"
                    f.write(log_entry)
                    f.flush()
        except IOError as e:
            logging.error(f"Failed to write to log file: {e}")
    
    def _load_from_log(self):
        """Load and replay commands from log file"""
        try:
            with open(self._logfile, 'r') as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    
                    try:
                        timestamp, command_str = line.split(':', 1)
                        command_data = command_str.split(':')
                        
                        # Skip expired commands during loading
                        if len(command_data) >= 3 and command_data[0].upper() == 'EXPIRE':
                            expire_time = float(timestamp) + int(command_data[2])
                            if time.time() > expire_time:
                                continue
                        
                        self._execute_command_no_log(command_data)
                    except (ValueError, CommandError) as e:
                        logging.warning(f"Skipping invalid log entry: {line} - {e}")
                        
        except FileNotFoundError:
            pass
        except IOError as e:
            logging.error(f"Failed to read log file: {e}")
    
    def _execute_command_no_log(self, data):
        """Execute command without logging (used for replay)"""
        if not data:
            return
        
        command = data[0].upper()
        if command in self._commands:
            return self._commands[command](*data[1:])
    
    def _is_expired(self, key):
        """Check if a key has expired (thread-safe)"""
        with self._lock:
            if key in self._expires:
                if time.time() > self._expires[key]:
                    del self._kv[key]
                    del self._expires[key]
                    return True
        return False
    
    # Command implementations (thread-safe)
    def ping(self):
        return "PONG"
    
    def get(self, key):
        with self._lock:
            if self._is_expired(key):
                return None
            return self._kv.get(key)
    
    def set(self, key, value):
        if not key:
            raise CommandError('Key cannot be empty')
        with self._lock:
            self._kv[key] = value
            return 1
    
    def delete(self, key):
        with self._lock:
            if key in self._kv:
                del self._kv[key]
                if key in self._expires:
                    del self._expires[key]
                return 1
            return 0
    
    def flush(self):
        with self._lock:
            kvlen = len(self._kv)
            self._kv.clear()
            self._expires.clear()
            return kvlen
    
    def mget(self, *keys):
        with self._lock:
            return [self._kv.get(key) if not self._is_expired(key) else None for key in keys]
    
    def mset(self, *items):
        data = list(zip(items[::2], items[1::2]))
        with self._lock:
            for key, value in data:
                self._kv[key] = value
            return len(data)
    
    def incr(self, key, amount=1):
        with self._lock:
            if self._is_expired(key):
                self._kv[key] = 0
            try:
                current = int(self._kv.get(key, 0))
                self._kv[key] = str(current + int(amount))
                return self._kv[key]
            except ValueError:
                raise CommandError('value is not an integer')
    
    def decr(self, key, amount=1):
        return self.incr(key, -int(amount))
    
    def exists(self, key):
        with self._lock:
            if self._is_expired(key):
                return 0
            return 1 if key in self._kv else 0
    
    def keys(self, pattern='*'):
        with self._lock:
            # Clean up expired keys first
            expired = [k for k in list(self._kv.keys()) if self._is_expired(k)]
            
            if pattern == '*':
                return list(self._kv.keys())
            
            # Simple pattern matching
            pattern = pattern.replace('*', '.*')
            regex = re.compile(pattern)
            return [k for k in self._kv.keys() if regex.match(k)]
    
    def expire(self, key, seconds):
        with self._lock:
            if key not in self._kv:
                return 0
            try:
                seconds = int(seconds)
                if seconds <= 0:
                    raise CommandError('Expiration time must be positive')
                self._expires[key] = time.time() + seconds
                return 1
            except ValueError:
                raise CommandError('Invalid expiration time')
    
    def ttl(self, key):
        with self._lock:
            if key not in self._kv:
                return -2
            if key not in self._expires:
                return -1
            
            remaining = self._expires[key] - time.time()
            if remaining <= 0:
                self._is_expired(key)
                return -2
            return int(remaining)
    
    def append(self, key, value):
        with self._lock:
            if self._is_expired(key):
                self._kv[key] = ''
            current = self._kv.get(key, '')
            self._kv[key] = current + str(value)
            return len(self._kv[key])
    
    def strlen(self, key):
        with self._lock:
            if self._is_expired(key) or key not in self._kv:
                return 0
            return len(str(self._kv[key]))
    
    def type_of(self, key):
        with self._lock:
            if self._is_expired(key) or key not in self._kv:
                return 'none'
            
            value = self._kv[key]
            try:
                int(value)
                return 'integer'
            except (ValueError, TypeError):
                return 'string'


def main():
    import argparse
    
    parser = argparse.ArgumentParser(description='Rochedis Server (Standard Library Version)')
    parser.add_argument('--host', default='127.0.0.1', help='Host to bind to')
    parser.add_argument('--port', type=int, default=31337, help='Port to bind to')
    parser.add_argument('--logfile', default='rochedis.log', help='Command log file')
    parser.add_argument('--loglevel', default='INFO', 
                       choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
                       help='Logging level')
    
    args = parser.parse_args()
    
    loglevel = getattr(logging, args.loglevel)
    server = RochedisServer(args.host, args.port, args.logfile, loglevel)
    
    try:
        logging.info("Server started. Press Ctrl+C to stop.")
        server.serve_forever()
    except KeyboardInterrupt:
        logging.info("Shutting down server...")
        server.shutdown()
        server.server_close()


if __name__ == '__main__':
    main()