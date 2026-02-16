class CouchbaseException(Exception):
    def __init__(self, message):
        Exception.__init__(self, message)

class KeyValueExceptionMetaclass(type):
    _dispatch = {}

    def __new__(meta, name, bases, dct):
        cls = (super(KeyValueExceptionMetaclass, meta).__new__(meta, name, bases, dct))
        if 'ERRCODE' in dct:
            meta._dispatch[dct['ERRCODE']] = cls
        return cls

    def __call__(cls, *args, **kwargs):
        status = kwargs.get('status', 0)
        if status in cls._dispatch:
            cls = cls._dispatch[status]
        return super(KeyValueExceptionMetaclass, cls).__call__(*args, **kwargs)

class KeyValueException(CouchbaseException, metaclass=KeyValueExceptionMetaclass):
    def __init__(self, message, status=0):
        self.repr = f'KeyValueException(status={status}, message={message})'
        CouchbaseException.__init__(self, self.repr)
        self.message = message
        self.status = status

    def __repr__(self):
        return self.repr

class ErrorKeyNotFound(KeyValueException): ERRCODE = 0x1
class ErrorKeyExists(KeyValueException): ERRCODE = 0x2
class ErrorE2big(KeyValueException): ERRCODE = 0x3
class ErrorEinval(KeyValueException): ERRCODE = 0x4
class ErrorNotStored(KeyValueException): ERRCODE = 0x5
class ErrorNotMyVbucket(KeyValueException): ERRCODE = 0x7
class ErrorNoBucket(KeyValueException): ERRCODE = 0x8
class ErrorLocked(KeyValueException): ERRCODE = 0x9
class ErrorAuthStale(KeyValueException): ERRCODE = 0x1f
class ErrorAuthError(KeyValueException): ERRCODE = 0x20
class ErrorAuthContinue(KeyValueException): ERRCODE = 0x21
class ErrorErange(KeyValueException): ERRCODE = 0x22
class ErrorRollback(KeyValueException): ERRCODE = 0x23
class ErrorEaccess(KeyValueException): ERRCODE = 0x24
class ErrorNotInitialized(KeyValueException): ERRCODE = 0x25
class ErrorUnknownCommand(KeyValueException): ERRCODE = 0x81
class ErrorEnomem(KeyValueException): ERRCODE = 0x82
class ErrorNotSupported(KeyValueException): ERRCODE = 0x83
class ErrorInternal(KeyValueException): ERRCODE = 0x84
class ErrorBusy(KeyValueException): ERRCODE = 0x85
class ErrorTmpFail(KeyValueException): ERRCODE = 0x86
class ErrorXattrEinval(KeyValueException): ERRCODE = 0x87
class ErrorUnknownCollection(KeyValueException): ERRCODE = 0x88
class ErrorNoCollectionManifest(KeyValueException): ERRCODE = 0x89
class ErrorRangeScanCancelled(KeyValueException): ERRCODE = 0xa5
