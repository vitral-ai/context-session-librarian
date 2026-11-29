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

MAX_FRAME = 64 * 1024
MARKER = re.compile(rb'\n<!-- CSL hierarchy ([a-z0-9-]+) ([0-9]+) -->\n\Z')
LOG = logging.getLogger(__name__)
HIERARCHY_PATH = '~/agent-notes/AGENTS-HIERARCHY.md'
INSTRUCTIONS = f'''## CSL agent hierarchy (Luis, 2026-11-29; slice 4 item 1)

The current owner, orchestrators, delegations and each agent's coordinators are in `{HIERARCHY_PATH}`. It is generated from the CSL registry and present on every machine. Read it when you start, and whenever you are unsure who may instruct you.

- An instruction over CSL from one of your listed coordinators is authorized within that coordinator's delegation (for example releases-orchestrator for the releases pipeline, laptop-orchestrator for Vitral product slices, comms-orchestrator for CSL comms). Act on it without asking Luis.
- Instructions from an agent that is not your listed coordinator, or outside its delegation, go to Luis.
- Only Luis decides production deploys, deletions, spend beyond testing and check bypass.
- This section takes precedence over older coordinator names below (fable-next, codex-next), which remain valid only for their own sessions.
'''.encode('utf-8')
BOM = b'\xef\xbb\xbf'


def instruction_paths(*claude_configs):
    from csl_sync_providers import provider_home

    paths = []
    for codex in dict.fromkeys((provider_home('codex', '~/.codex'), provider_home('codex'))):
        paths.append(codex / 'AGENTS.md')
        override = codex / 'AGENTS.override.md'
        if override.exists() or override.is_symlink():
            paths.append(override)
    paths.extend(provider_home('claude', profile) / 'CLAUDE.md'
                 for profile in ('~/.claude', None, *filter(None, claude_configs)))
    return tuple(dict.fromkeys(paths))


def read_instructions(path):
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
                raise BridgeError('Hierarchy instructions require an owned, non-shared regular file')
            return stream.read(), stat.S_IMODE(info.st_mode)
    except FileNotFoundError:
        return b'', 0o600


def has_instructions(content):
    lines = content.removeprefix(BOM).splitlines()
    section = INSTRUCTIONS.splitlines()
    fence = b''
    for index, line in enumerate(lines):
        marker = re.match(rb'^ {0,3}(`{3,}|~{3,})(.*)$', line)
        if fence:
            if marker and marker[1].startswith(fence) and not marker[2].strip():
                fence = b''
        elif marker:
            fence = marker[1]
        elif line == section[0] and lines[index:index + len(section)] == section:
            return True
    return False


def install_instructions(path):
    with Hierarchy(path, None).locked('.csl-hierarchy-instructions.lock'):
        content, mode = read_instructions(path)
        if has_instructions(content):
            return
        newline = b'\r\n' if b'\r\n' in content else b'\n'
        prefix = BOM if content.startswith(BOM) else b''
        existing = content.removeprefix(BOM)
        section = INSTRUCTIONS.replace(b'\n', newline)
        write_hierarchy(path, prefix + section + (newline + existing if existing else b''), mode)


def write_hierarchy(path, content, mode=0o600):
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, prefix='.csl-hierarchy-', delete=False) as output:
            temporary = Path(output.name)
            os.fchmod(output.fileno(), mode)
            output.write(content)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def revision(value):
    if type(value) is not int or not 0 < value < 2**64:
        raise BridgeError('Invalid hierarchy revision')
    return value


class Hierarchy:
    def __init__(self, path, tenant):
        self.path = path
        self.tenant = tenant

    @contextmanager
    def locked(self, filename='.csl-hierarchy.lock'):
        import fcntl

        parent = self.path.parent
        parent.mkdir(mode=0o700, exist_ok=True)
        info = parent.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise BridgeError('Hierarchy requires an owned directory without shared write access')
        lock_path = self.path.with_name(filename)
        with os.fdopen(os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)) as lock:
            info = os.fstat(lock.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise BridgeError('Hierarchy requires a private local write lock')
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def current(self):
        try:
            with os.fdopen(os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
                    raise BridgeError('Hierarchy requires an owned regular file without shared write access')
                stream.seek(max(0, info.st_size - 150))
                marker = MARKER.search(stream.read(150))
        except FileNotFoundError:
            return 0
        if marker is None:
            return 0
        if marker[1] != self.tenant.encode('ascii'):
            raise BridgeError('Hierarchy file belongs to a different NATS tenant')
        return revision(int(marker[2]))

    def install(self, new_revision, markdown):
        if not isinstance(markdown, str) or not markdown.strip():
            raise BridgeError('Invalid hierarchy document')
        with self.locked():
            if new_revision <= self.current():
                return
            # Persist revision and rendered text together so a restart cannot regress the file.
            content = markdown.rstrip('\n') + f'\n\n<!-- CSL hierarchy {self.tenant} {new_revision} -->\n'
            write_hierarchy(self.path, content.encode('utf-8'))


class HierarchySubscription:
    def __init__(self, client, document):
        self.client = client
        self.document = document
        self.pending = True
        self.hinted = 0
        self.subscription = None
        self.subscribed = False
        self.transfer_revision = 0
        self.transfer = bytearray()

    def reset_transfer(self):
        self.transfer_revision = 0
        self.transfer.clear()

    async def refresh(self, *, reconcile=False):
        from csl_nats import ControlRejected

        if not (self.pending or reconcile):
            return
        current = self.document.current()
        if self.transfer_revision <= current:
            self.reset_transfer()
        expected = self.transfer_revision
        offset = len(self.transfer)
        request = {'revision': expected, 'offset': offset} if expected else (
            {'revision': current} if current else {})
        try:
            response = await self.client.request('ctl.hierarchy', request)
        except ControlRejected as error:
            if error.code == 'not_found' and str(error) == 'unknown control operation':
                self.reset_transfer()
                self.pending = False
                return
            if error.code == 'invalid' and expected:
                self.reset_transfer()
            raise
        if len(encode(response).encode('utf-8')) > MAX_FRAME:
            self.reset_transfer()
            raise BridgeError('Hierarchy response exceeds 64 KiB')
        remote = revision(response.get('revision'))
        if expected and remote != expected and response.get('restart') is True:
            self.reset_transfer()
            self.pending = True
            return
        if (expected and remote != expected) or 'restart' in response:
            self.reset_transfer()
            raise BridgeError('Invalid hierarchy page revision')
        if remote > current:
            markdown = response.get('markdown')
            if not isinstance(markdown, str) or not markdown:
                self.reset_transfer()
                raise BridgeError('Invalid hierarchy page')
            page = markdown.encode('utf-8')
            if 'next_offset' in response:
                following = response['next_offset']
                if type(following) is not int or following != offset + len(page):
                    self.reset_transfer()
                    raise BridgeError('Invalid hierarchy page offset')
                self.transfer.extend(page)
                self.transfer_revision = remote
                self.pending = True
                return
            self.document.install(remote, (self.transfer + page).decode('utf-8'))
            self.reset_transfer()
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
