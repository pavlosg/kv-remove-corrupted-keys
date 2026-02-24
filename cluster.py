import array
import base64
import json
import struct
import re
import zlib

import mcbp
from exceptions import KeyValueException, ErrorKeyNotFound

def check_status(resp: mcbp.Response):
    if resp.status:
        raise KeyValueException(resp.value.decode(errors='backslashreplace'), status=resp.status)
    return resp

class Cluster:
    def __init__(self, connstr, username, password, client_name='cb_kv_client'):
        m = re.match(r'couchbase(s?)://([^:]+|\[[0-9a-fA-F:]+\])(:\d+)?$', connstr)
        if m is None:
            raise ValueError('Invalid connection string')
        self.ssl = m.group(1) == 's'
        self.host = m.group(2)
        self.port = 11207 if self.ssl else 11210
        self.username = username
        self.password = password
        self.client_name = client_name
        if m.group(3):
            self.port = int(m.group(3)[1:])
        self.client = self.connect_client(self.host, self.port)
    
    def bucket(self, bucket_name):
        return Bucket(self, bucket_name)
    
    def connect_client(self, host, port):
        client = mcbp.Client(host, port, self.ssl)
        client.connect()
        check_status(client.helo(self.client_name, {
            mcbp.FEATURE_XERROR,
            mcbp.FEATURE_SELECT_BUCKET,
            mcbp.FEATURE_JSON,
            mcbp.FEATURE_COLLECTIONS}))
        check_status(client.sasl_auth_plain(self.username, self.password))
        return client
    
    def close(self):
        if self.client:
            self.client.close()
        self.client = None

class Bucket:
    def __init__(self, cluster: Cluster, bucket_name):
        self.cluster = cluster
        self.bucket_name = bucket_name
        self._kv_nodes = []
        self._vb_map = {}
        self.get_config()

    def scope(self, scope):
        return Scope(self, scope)
    
    def close(self):
        for client in self._kv_nodes:
            client.close()
        self._kv_nodes.clear()
        self._vb_map.clear()
    
    def get_config(self):
        self.close()
        client = self.cluster.client
        check_status(client.select_bucket(self.bucket_name))
        config = json.loads(check_status(client.get_cluster_config()).value)
        for server in config['vBucketServerMap']['serverList']:
            host = server.split(':')
            port = int(host[-1])
            host = ':'.join(host[:-1])
            if host == '$HOST':
                host = self.cluster.host
            if self.cluster.ssl:
                port = self.cluster.port
            client = self.cluster.connect_client(host, port)
            check_status(client.select_bucket(self.bucket_name))
            self._kv_nodes.append(client)
        for vbid, servers in enumerate(config['vBucketServerMap']['vBucketMap']):
            self._vb_map[vbid] = self._kv_nodes[servers[0]]
    
    def get_client_by_vbid(self, vbid) -> mcbp.Client:
        return self._vb_map[vbid]
    
    def get_vbid(self, id):
        if isinstance(id, str):
            id = id.encode()
        return ((zlib.crc32(id) >> 16) & 0x7fff) % len(self._vb_map)

class Scope:
    def __init__(self, bucket, scope):
        self._bucket = bucket
        self._scope = scope
    
    def collection(self, collection):
        return Collection(self._bucket, self._scope, collection)

class Collection:
    def __init__(self, bucket: Bucket, scope, collection):
        self._bucket = bucket
        client = bucket.get_client_by_vbid(0)
        resp = check_status(client.get_collection_id(scope, collection))
        cid = struct.unpack('>QI', resp.extras)[1]
        self._cid = cid
        prefix = array.array('B', [])
        while True:
            byte = cid & 0x7f
            cid >>= 7
            if cid > 0:
                prefix.append(byte | 0x80)
            else:
                prefix.append(byte)
                break
        self._prefix = prefix.tobytes()

    def get(self, id):
        vbid = self._bucket.get_vbid(id)
        client = self._bucket.get_client_by_vbid(vbid)
        return check_status(client.get(vbid, self._prefix + id.encode()))
    
    def set(self, id, value, data_type=0):
        vbid = self._bucket.get_vbid(id)
        client = self._bucket.get_client_by_vbid(vbid)
        return check_status(client.set(vbid, self._prefix + id.encode(), value, data_type=data_type))
    
    def delete(self, id, vbucket_id=None):
        if isinstance(id, str):
            id = id.encode()
        if vbucket_id is None:
            vbucket_id = self._bucket.get_vbid(id)
        client = self._bucket.get_client_by_vbid(vbucket_id)
        return check_status(client.delete(vbucket_id, self._prefix + id))
    
    def scan_keys(self, start, end, vbucket_id=None):
        if isinstance(start, str):
            start = start.encode()
        if isinstance(end, str):
            end = end.encode()
        if vbucket_id is None:
            for vbid in self._bucket._vb_map.keys():
                yield from self.scan_keys(start, end, vbid)
            return
        client = self._bucket.get_client_by_vbid(vbucket_id)
        try:
            resp = check_status(client.range_scan_create(vbucket_id, collection=f'{self._cid:x}', key_only=True, range={
                'start': base64.b64encode(start).decode(),
                'end': base64.b64encode(end).decode()}))
        except ErrorKeyNotFound:
            return
        scan_id = resp.value
        opaque = None
        while True:
            if opaque is None or resp.status == 0xa6:
                opaque = client.range_scan_continue(vbucket_id, scan_id, 1024)
            resp = client.recv()
            assert resp.opaque == opaque
            if not(resp.status == 0 or resp.status == 0xa6 or resp.status == 0xa7):
                check_status(resp)
            i = 0
            while i < len(resp.value):
                bits = 0
                n = 0
                while True:
                    n += (resp.value[i] & 0x7f) << bits
                    bits += 7
                    i += 1
                    if resp.value[i-1] < 0x80:
                        break
                key = resp.value[i:i+n]
                i += n
                yield (key, vbucket_id)
            if resp.status == 0xa7:
                break
