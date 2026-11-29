"""Install the controller's authenticated, revisioned hierarchy on this machine."""
from contextlib import contextmanager
import json
import logging
import os
from pathlib import Path
import re
import stat
from tempfile import NamedTemporaryFile

from csl_bridge_store import BridgeError, encode

MAX_DOCUMENT = 64 * 1024
MARKER = re.compile(r'\n<!-- CSL hierarchy ([a-z0-9-]+) ([0-9]+) -->\n\Z')
LOG = logging.getLogger(__name__)


def revision(value):
    if type(value) is not int or not 0 < value < 2**64:
        raise BridgeError('Invalid hierarchy revision')
    return value


class Hierarchy:
    def __init__(self, path, tenant):
        self.path = path
        self.tenant = tenant

    @contextmanager
    def locked(self):
        import fcntl

        parent = self.path.parent
        parent.mkdir(mode=0o700, exist_ok=True)
        info = parent.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise BridgeError('Hierarchy requires an owned directory without shared write access')
        lock_path = self.path.with_name('.csl-hierarchy.lock')
        with os.fdopen(os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)) as lock:
            info = os.fstat(lock.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise BridgeError('Hierarchy requires a private local write lock')
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def current(self):
        try:
            with os.fdopen(os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK),
                           encoding='utf-8') as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
                    raise BridgeError('Hierarchy requires an owned regular file without shared write access')
                marker = MARKER.search(stream.read(MAX_DOCUMENT + 150))
        except FileNotFoundError:
            return 0
        if marker is None:
            return 0
        if marker[1] != self.tenant:
            raise BridgeError('Hierarchy file belongs to a different NATS tenant')
        return revision(int(marker[2]))

    def install(self, new_revision, markdown):
        if not isinstance(markdown, str) or not markdown.strip() or len(markdown.encode('utf-8')) > MAX_DOCUMENT:
            raise BridgeError('Invalid hierarchy document')
        with self.locked():
            if new_revision <= self.current():
                return
            # Persist revision and rendered text together so a restart cannot regress the file.
            content = markdown.rstrip('\n') + f'\n\n<!-- CSL hierarchy {self.tenant} {new_revision} -->\n'
            temporary = None
            try:
                with NamedTemporaryFile(mode='w', encoding='utf-8', dir=self.path.parent,
                                        prefix='.csl-hierarchy-', delete=False) as output:
                    temporary = Path(output.name)
                    output.write(content)
                    output.flush()
                    os.fsync(output.fileno())
                os.replace(temporary, self.path)
                directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)


class HierarchySubscription:
    def __init__(self, client, document):
        self.client = client
        self.document = document
        self.pending = True
        self.hinted = 0
        self.subscription = None
        self.subscribed = False

    async def refresh(self, *, reconcile=False):
        from csl_nats import ControlRejected

        if not (self.pending or reconcile):
            return
        current = self.document.current()
        try:
            response = await self.client.request('ctl.hierarchy', {'revision': current} if current else {})
        except ControlRejected as error:
            if error.code == 'not_found' and str(error) == 'unknown control operation':
                self.pending = False
                return
            raise
        if len(encode(response).encode('utf-8')) > MAX_DOCUMENT:
            raise BridgeError('Hierarchy response exceeds 64 KiB')
        remote = revision(response.get('revision'))
        if remote > current:
            self.document.install(remote, response.get('markdown'))
        self.pending = self.hinted > remote

    async def start(self):
        subject = f'{self.client.root}.agent.{self.client.agent}.wake'

        async def hint(message):
            if message.subject != subject or len(message.data) > 1024:
                return
            try:
                payload = json.loads(message.data)
                if isinstance(payload, dict) and 'hierarchy_revision' in payload:
                    remote = revision(payload['hierarchy_revision'])
                    if remote > self.document.current():
                        self.hinted = max(self.hinted, remote)
                        self.pending = True
            except (ValueError, OSError, UnicodeError):
                LOG.debug('Ignored invalid hierarchy hint')

        if self.subscription is None:
            self.subscription = await self.client.connection.subscribe(subject, cb=hint)
        await self.client.connection.flush(timeout=2)
        self.subscribed = True
