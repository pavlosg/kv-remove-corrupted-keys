from argparse import ArgumentParser, ArgumentTypeError

from cluster import Cluster

def quoted_str(s: str):
    bs = s.encode()
    if '\\' not in s:
        return bs
    res = bytearray()
    i = 0
    while i < len(bs):
        if bs[i] == ord('\\'):
            i += 1
            if i >= len(bs):
                raise ArgumentTypeError('Invalid escape sequence')
            if bs[i] == ord('x'):
                if i + 2 >= len(bs):
                    raise ArgumentTypeError('Invalid escape sequence')
                res.append(int(bs[i+1:i+3], 16))
                i += 2
            elif bs[i] == ord('n'):
                res.append(ord('\n'))
            elif bs[i] == ord('r'):
                res.append(ord('\r'))
            elif bs[i] == ord('t'):
                res.append(ord('\t'))
            elif bs[i] == ord('\\'):
                res.append(ord('\\'))
            else:
                raise ArgumentTypeError(f'Unknown escape sequence \\{chr(bs[i])}')
        else:
            res.append(bs[i])
        i += 1
    return res

def parse_args():
    parser = ArgumentParser(allow_abbrev=False)
    parser.add_argument('-c', '--cluster', default='couchbase://localhost')
    parser.add_argument('-b', '--bucket', default='default')
    parser.add_argument('-u', '--username', default='Administrator')
    parser.add_argument('-p', '--password', default='', help='"" for password prompt')
    parser.add_argument('--scope', default='_default')
    parser.add_argument('--collection', default='_default')
    parser.add_argument('--start', type=quoted_str, default='')
    parser.add_argument('--end', type=quoted_str, default='\\xff'*240)
    parser.add_argument('--substring', type=quoted_str, help='Only keys containing this substring')
    parser.add_argument('--delete', action='store_true', help='Delete keys found')
    return parser.parse_args()

def main():
    opt = parse_args()
    password = opt.password
    if len(password) == 0:
        import getpass
        password = getpass.getpass()
    clstr = Cluster(opt.cluster, opt.username, password, 'key-range-scan')
    bucket = clstr.bucket(opt.bucket)
    try:
        coll = bucket.scope(opt.scope).collection(opt.collection)
        keys = coll.scan_keys(opt.start, opt.end)
        if opt.substring:
            keys = filter(lambda kv: opt.substring in kv[0], keys)
        if opt.delete:
            keys = list(keys)
        for key, vbid in keys:
            print('Got', key, 'vb:', vbid)
            if opt.delete:
                coll.delete(key, vbucket_id=vbid)
                print('Deleted', key, 'vb:', vbid)
    finally:
        bucket.close()
        clstr.close()

if __name__ == '__main__':
    main()
