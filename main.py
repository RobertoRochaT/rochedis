from gevent import socket
from gevent.pool import Pool
from gevent.server import StreamServer

from collections import namedtuple
from io import BytesIO
from socket import error as socket_error
import time
import re
import logging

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
            return self.handlers[first_byte](socket_file)
        except KeyError:
            raise CommandError('bad request')

    def handle_simple_string(self, socket_file):
        return socket_file.readline().rstrip('\r\n')

    def handle_error(self, socket_file):
        return Error(socket_file.readline().rstrip('\r\n'))

    def handle_integer(self, socket_file):
        return int(socket_file.readline().rstrip('\r\n'))

    def handle_string(self, socket_file):
        # First read the length ($<length>\r\n).
        length = int(socket_file.readline().rstrip('\r\n'))
        if length == -1:
            return None  # Special-case for NULLs.
        length += 2  # Include the trailing \r\n in count.
        return socket_file.read(length)[:-2]

    def handle_array(self, socket_file):
        num_elements = int(socket_file.readline().rstrip('\r\n'))
        return [self.handle_request(socket_file) for _ in range(num_elements)]

    def handle_dict(self, socket_file):
        num_items = int(socket_file.readline().rstrip('\r\n'))
        elements = [self.handle_request(socket_file)
                    for _ in range(num_items * 2)]
        return dict(zip(elements[::2], elements[1::2]))

    def write_response(self, socket_file, data):
        buf = BytesIO()
        self._write(buf,data)
        buf.seek(0)
        socket_file.write(buf.getvalue())
        socket_file.flush()

    def _write(self,buf,data):
        if isinstance(data,str):
            data = data.encode('utf-8')

        if isinstance(data, bytes):
            buf.write('$%s\r\n%s\r\n' % (len(data), data))
        elif isinstance(data, int):
            buf.write(':%s\r\n' % data)
        elif isinstance(data, Error):
            buf.write('-%s\r\n' % data.message)
        elif isinstance(data, (list, tuple)):
            buf.write('*%s\r\n' % len(data))
            for item in data:
                self._write(buf, item)
        elif isinstance(data, dict):
            buf.write('%%%s\r\n' % len(data))
            for key in data:
                self._write(buf, key)
                self._write(buf, data[key])
        elif data is None:
            buf.write('$-1\r\n')
        else:
            raise CommandError('unrecognized type: %s' % type(data))


class Server(object):
    def __init__(self,host='127.0.0.1', port=31337, max_clients=64, logfile='rochedis.log', loglevel=logging.INFO):
        # Configure logging
        logging.basicConfig(
            level=loglevel,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler('rochedis_server.log'),
                logging.StreamHandler()
            ]
        )
        
        self._pool = Pool(max_clients)
        self._server = StreamServer(
            (host, port),
            self.connection_handler,
            spawn=self._pool
        )
        self._protocol = ProtocolHandler()
        self._kv = {}
        self._expires = {}  # Track expiration times
        self._logfile = logfile
        
        logging.info(f"Starting Rochedis server on {host}:{port}")
        logging.info(f"Max clients: {max_clients}, Log file: {logfile}")
        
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
            'TYPE': self.type_of
        }


    def connection_handler(self,conn,address):
        socket_file = conn.makefile('rwb')
        logging.info(f"New connection from {address}")
        
        # Set socket timeout
        conn.settimeout(300)  # 5 minutes timeout
        
        try:
            while True:
                try:
                    data = self._protocol.handle_request(socket_file)
                except Disconnect:
                    logging.info(f"Client {address} disconnected")
                    break
                except socket_error as e:
                    logging.error(f"Socket error with client {address}: {e}")
                    break
                except Exception as e:
                    logging.error(f"Unexpected error reading from client {address}: {e}")
                    break
                
                try:
                    resp = self.get_response(data)
                except CommandError as exc:
                    resp = Error(exc.args[0])
                    logging.warning(f"Command error from {address}: {exc.args[0]}")
                except Exception as exc:
                    resp = Error(f"Internal server error: {str(exc)}")
                    logging.error(f"Internal error processing command from {address}: {exc}")
                
                try:
                    self._protocol.write_response(socket_file, resp)
                except socket_error as e:
                    logging.error(f"Error writing response to client {address}: {e}")
                    break
                except Exception as e:
                    logging.error(f"Unexpected error writing to client {address}: {e}")
                    break
        finally:
            try:
                socket_file.close()
                conn.close()
            except:
                pass
            logging.info(f"Connection with {address} closed")

    def get_response(self, data):
        if not isinstance(data,list):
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
    
    def get(self,key):
        return self._kv.get(key)
    def set(self,key,value):
        if not key:
            raise CommandError('Key cannot be empty')
        self._kv[key] = value
        return 1
    def delete(self,key):
        if key in self._kv:
            del self._kv[key]
            return 1
        return 0
    def flush(self):
        kvlen = len(self._kv)
        self._kv.clear()
        return kvlen
    def mget(self, *keys):
        return [self._kv.get(key) for key in keys]
    def mset(self, *items):
        data = list(zip(items[::2], items[1::2]))
        for key,value in data:
            self._kv[key] = value
        return len(data)
    
    def _is_expired(self, key):
        """Check if a key has expired"""
        if key in self._expires:
            if time.time() > self._expires[key]:
                del self._kv[key]
                del self._expires[key]
                return True
        return False
    
    def incr(self, key, amount=1):
        """Increment a key's value"""
        if self._is_expired(key):
            self._kv[key] = 0
        try:
            current = int(self._kv.get(key, 0))
            self._kv[key] = str(current + int(amount))
            return self._kv[key]
        except ValueError:
            raise CommandError('value is not an integer')
    
    def decr(self, key, amount=1):
        """Decrement a key's value"""
        return self.incr(key, -int(amount))
    
    def exists(self, key):
        """Check if key exists"""
        if self._is_expired(key):
            return 0
        return 1 if key in self._kv else 0
    
    def keys(self, pattern='*'):
        """Get all keys matching pattern"""
        # Clean up expired keys first
        expired = [k for k in self._kv if self._is_expired(k)]
        
        if pattern == '*':
            return list(self._kv.keys())
        
        # Simple pattern matching (only * wildcard)
        pattern = pattern.replace('*', '.*')
        regex = re.compile(pattern)
        return [k for k in self._kv.keys() if regex.match(k)]
    
    def expire(self, key, seconds):
        """Set expiration time for key"""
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
        """Get time to live for key"""
        if key not in self._kv:
            return -2  # Key doesn't exist
        if key not in self._expires:
            return -1  # Key exists but no expiration
        
        remaining = self._expires[key] - time.time()
        if remaining <= 0:
            self._is_expired(key)  # Clean up
            return -2
        return int(remaining)
    
    def _log_command(self, command_data):
        """Log command to append-only file"""
        try:
            with open(self._logfile, 'a') as f:
                # Log timestamp and command
                timestamp = time.time()
                log_entry = f"{timestamp}:{':'.join(str(x) for x in command_data)}\n"
                f.write(log_entry)
                f.flush()  # Ensure immediate write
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
                        # Parse timestamp and command
                        timestamp, command_str = line.split(':', 1)
                        command_data = command_str.split(':')
                        
                        # Skip expired commands during loading
                        if len(command_data) >= 3 and command_data[0].upper() == 'EXPIRE':
                            expire_time = float(timestamp) + int(command_data[2])
                            if time.time() > expire_time:
                                continue
                        
                        # Replay the command (without logging again)
                        self._execute_command_no_log(command_data)
                    except (ValueError, CommandError) as e:
                        logging.warning(f"Skipping invalid log entry: {line} - {e}")
                        
        except FileNotFoundError:
            # Log file doesn't exist yet, that's ok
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
    
    def append(self, key, value):
        """Append value to key"""
        if self._is_expired(key):
            self._kv[key] = ''
        current = self._kv.get(key, '')
        self._kv[key] = current + str(value)
        return len(self._kv[key])
    
    def strlen(self, key):
        """Get length of string value"""
        if self._is_expired(key) or key not in self._kv:
            return 0
        return len(str(self._kv[key]))
    
    def type_of(self, key):
        """Get type of value stored at key"""
        if self._is_expired(key) or key not in self._kv:
            return 'none'
        
        value = self._kv[key]
        try:
            int(value)
            return 'integer'
        except (ValueError, TypeError):
            return 'string'

    def run(self):
        self._server.serve_forever()

