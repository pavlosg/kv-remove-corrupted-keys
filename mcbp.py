import json
import random
import socket
import struct
import ssl

DTYPE_RAW = 0x00
DTYPE_JSON = 0x01
DTYPE_SNAPPY = 0x02
DTYPE_XATTR = 0x04

CMD_GET = 0x00
CMD_SET = 0x01
CMD_ADD = 0x02
CMD_REPLACE = 0x03
CMD_DELETE = 0x04
CMD_HELO = 0x1f
CMD_SASL_AUTH = 0x21
CMD_SELECT_BUCKET = 0x89
CMD_GET_CLUSTER_CONFIG = 0xb5
CMD_GET_COLLECTION_ID = 0xbb
CMD_RANGE_SCAN_CREATE = 0xda
CMD_RANGE_SCAN_CONTINUE = 0xdb
CMD_RANGE_SCAN_CANCEL = 0xdc

FEATURE_XATTR = 0x06
FEATURE_XERROR = 0x07
FEATURE_SELECT_BUCKET = 0x08
FEATURE_SNAPPY = 0x0a
FEATURE_JSON = 0x0b
FEATURE_COLLECTIONS = 0x12

STATUS_SUCCESS = 0x00
STATUS_KEY_ENOENT = 0x01
STATUS_KEY_EEXISTS = 0x02
STATUS_NOT_MY_VBUCKET = 0x07

class Client:
    def __init__(self, host, port, ssl=False):
        self.host = host
        self.port = port
        self.ssl = ssl
        self.sock = None
        self.random = random.Random()

    def connect(self):
        host = self.host
        if host.startswith('[') and host.endswith(']'):
            host = host[1:-1]
        for (family, type, proto, canonname, sockaddr) in socket.getaddrinfo(host, self.port, socket.AF_UNSPEC, socket.SOCK_STREAM):
            try:
                self._connect(family, type, sockaddr)
                return
            except Exception:
                pass
        self._connect(socket.AF_INET, socket.SOCK_STREAM, (host, self.port))
    
    def _connect(self, family, type, sockaddr):
        self.sock = socket.socket(family, type)
        if self.ssl:
            self.sock = ssl._create_unverified_context().wrap_socket(self.sock)
        try:
            self.sock.connect(sockaddr)
        except:
            self.sock.close()
            self.sock = None
            raise

    def send(self, req):
        self.sock.sendall(req.encode())

    def _recv(self, count):
        data = b''
        while len(data) < count:
            data += self.sock.recv(count - len(data))
        return data

    def recv(self):
        header = self._recv(24)
        magic, opcode, key_len, extras_len, data_type, status, body_len, opaque, cas = struct.unpack('>BBHBBHIIQ', header)
        assert magic == 0x81
        body = self._recv(body_len)
        extras = body[:extras_len]
        key = body[extras_len:extras_len+key_len]
        value = body[extras_len+key_len:]
        return Response(opcode, key, value, data_type, status, opaque, cas, extras)

    def close(self):
        self.sock.close()

    def request(self, opcode, key, value, extras=b'', data_type=0, vbucket_id=0, cas=0):
        opaque = self.random.randrange(0, 2**32)
        req = Request(opcode, key, value, opaque, extras, data_type, vbucket_id, cas)
        self.send(req)
        res = self.recv()
        assert res.opaque == opaque
        return res

    def helo(self, name, features={FEATURE_SELECT_BUCKET, FEATURE_JSON}):
        return self.request(CMD_HELO, name, struct.pack('>' + 'H' * len(features), *features))
    
    def sasl_auth_plain(self, username, password):
        return self.request(CMD_SASL_AUTH, 'PLAIN', '\0'.join(['', username, password]))
    
    def select_bucket(self, name):
        return self.request(CMD_SELECT_BUCKET, name, '')
    
    def get_cluster_config(self):
        return self.request(CMD_GET_CLUSTER_CONFIG, '', '')

    def get_collection_id(self, scope, collection):
        return self.request(CMD_GET_COLLECTION_ID, '', scope + '.' + collection)
    
    def get(self, vbucket_id, key):
        return self.request(CMD_GET, key, '', vbucket_id=vbucket_id)
    
    def set(self, vbucket_id, key, value, data_type=0):
        return self.request(CMD_SET, key, value, data_type=data_type, vbucket_id=vbucket_id)
    
    def add(self, vbucket_id, key, value, data_type=0):
        return self.request(CMD_ADD, key, value, data_type=data_type, vbucket_id=vbucket_id)
    
    def delete(self, vbucket_id, key):
        return self.request(CMD_DELETE, key, b'', vbucket_id=vbucket_id)
    
    def range_scan_create(self, vbucket_id, **kwargs):
        return self.request(CMD_RANGE_SCAN_CREATE, b'', json.dumps(kwargs), data_type=DTYPE_JSON, vbucket_id=vbucket_id)

    def range_scan_continue(self, vbucket_id, scan_id: bytes, count=32):
        opaque = self.random.randrange(0, 2**32)
        extras = scan_id + struct.pack('>III', count, 0, 0)
        req = Request(CMD_RANGE_SCAN_CONTINUE, b'', b'', opaque, extras, 0, vbucket_id, 0)
        self.send(req)
        return opaque

class Request:
    magic = 0x80
    opcode = 0
    data_type = 0
    vbucket_id = 0
    opaque = 0
    cas = 0
    extras = b''
    key = b''
    value = b''

    def __init__(self, opcode, key, value, opaque, extras=b'', data_type=0, vbucket_id=0, cas=0):
        self.opcode = opcode
        self.key = key
        self.value = value
        self.opaque = opaque
        self.extras = extras
        self.data_type = data_type
        self.vbucket_id = vbucket_id
        self.cas = cas

    def encode(self):
        extras = self.extras
        if isinstance(extras, str):
            extras = extras.encode()
        key = self.key
        if isinstance(key, str):
            key = key.encode()
        value = self.value
        if isinstance(value, str):
            value = value.encode()
        return struct.pack('>BBHBBHIIQ',
                           self.magic,
                           self.opcode,
                           len(key),
                           len(extras),
                           self.data_type,
                           self.vbucket_id,
                           len(key) + len(extras) + len(value),
                           self.opaque,
                           self.cas) + extras + key + value

class Response:
    magic = 0x81
    opcode = 0
    data_type = 0
    status = 0
    opaque = 0
    cas = 0
    extras = b''
    key = b''
    value = b''

    def __init__(self, opcode, key, value, data_type, status, opaque, cas, extras):
        self.opcode = opcode
        self.key = key
        self.value = value
        self.data_type = data_type
        self.status = status
        self.opaque = opaque
        self.cas = cas
        self.extras = extras
    
    def __str__(self):
        return f'Response(opcode=0x{self.opcode:02x}, key={self.key}, value={self.value}, data_type={self.data_type}, status={self.status}, opaque={self.opaque}, cas={self.cas})'
