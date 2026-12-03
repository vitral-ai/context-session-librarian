"""One-shot operations on the authenticated NATS control API."""
import base64
import binascii
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryFile
import uuid

from csl_bridge_store import BridgeError, contains_findings, encode, identifier, message_selector
from csl_nats import Client, agent_name, close_best_effort, config, run_cli

CHUNK_BYTES = 256 * 1024
MAX_FILE_BYTES = 25 * 1024 * 1024


def file_id(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
        raise BridgeError('File ID must be a lowercase SHA-256 digest')
    return value


def file_name(value):
    if (not isinstance(value, str) or not value or len(value.encode('utf-8')) > 255
            or value in ('.', '..') or any(char in value for char in '/\\\0\r\n')):
        raise BridgeError('Invalid file name')
    return value


def attachment(value):
    if (not isinstance(value, dict) or set(value) != {'id', 'name', 'size'}
            or type(value['size']) is not int or not 0 <= value['size'] <= MAX_FILE_BYTES):
        raise BridgeError('Invalid NATS attachment metadata')
    file_id(value['id'])
    file_name(value['name'])
    return value


def attachments(values):
    if not isinstance(values, list):
        raise BridgeError('Invalid NATS attachment list')
    for value in values:
        attachment(value)


async def put(client, stream, name, recipients):
    allowed = sorted({agent_name(recipient, registration=True) for recipient in recipients})
    name = file_name(name)
    digest = hashlib.sha256()
    size = 0
    # Use a private snapshot so the bytes sent still match the digest if the input changes.
    with TemporaryFile() as snapshot:
        while chunk := stream.read(CHUNK_BYTES):
            size += len(chunk)
            if size > MAX_FILE_BYTES:
                raise BridgeError('File exceeds the 25 MiB limit')
            digest.update(chunk)
            snapshot.write(chunk)
        snapshot.seek(0)
        info = {'id': digest.hexdigest(), 'name': name, 'size': size}
        offset = 0
        while True:
            chunk = snapshot.read(CHUNK_BYTES)
            result = await client.request('ctl.put', {
                **info, 'allowed': allowed, 'offset': offset, 'data': base64.b64encode(chunk).decode('ascii'),
            })
            verify_file_receipt(result, info)
            next_offset = result['next_offset']
            if next_offset is None:
                # The server may already have a complete object with this exact digest and ACL.
                return info
            if type(next_offset) is not int or not offset + len(chunk) <= next_offset < size:
                raise BridgeError('Invalid NATS upload offset')
            offset = snapshot.seek(next_offset)


def verify_file_receipt(result, info):
    if type(result.get('size')) is not int or any(result.get(key) != value for key, value in info.items()):
        raise BridgeError('NATS file metadata changed')


@contextmanager
def download_target(directory, directory_fd, filename):
    owned = directory_fd is None
    parent = os.open(directory, os.O_RDONLY | os.O_DIRECTORY) if owned else directory_fd
    temporary = '.csl-download-' + uuid.uuid4().hex
    try:
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, 'wb') as stream:
                yield stream
            os.link(temporary, filename, src_dir_fd=parent, dst_dir_fd=parent, follow_symlinks=False)
        finally:
            os.unlink(temporary, dir_fd=parent)
    finally:
        if owned:
            os.close(parent)


async def fetch(client, value, out=None, *, directory=Path('.'), directory_fd=None):
    identifier = file_id(value)
    first = await client.request('ctl.fetch', {'id': identifier, 'offset': 0})
    info = attachment({'id': identifier, 'name': first.get('name'), 'size': first.get('size')})
    size = info['size']
    dest = out if out is not None else directory / info['name']
    digest = hashlib.sha256()
    offset, page = 0, first
    # Publish the fully verified file without replacing an existing path.
    with download_target(dest.parent, directory_fd, dest.name) as temporary:
        while True:
            verify_file_receipt(page, info)
            try:
                chunk = base64.b64decode(page.get('data', ''), validate=True)
            except (binascii.Error, TypeError, ValueError):
                raise BridgeError('Invalid NATS download encoding') from None
            if len(chunk) != min(CHUNK_BYTES, size - offset):
                raise BridgeError('Invalid NATS download chunk size')
            digest.update(chunk)
            temporary.write(chunk)
            offset += len(chunk)
            next_offset = page['next_offset']
            if offset == size and next_offset is None:
                break
            if type(next_offset) is not int or next_offset != offset or offset >= size:
                raise BridgeError('Invalid NATS download offset')
            page = await client.request('ctl.fetch', {'id': identifier, 'offset': offset})
        if digest.hexdigest() != identifier:
            raise BridgeError('Downloaded file does not match its SHA-256 ID')
    return {**info, 'path': str(dest)}


def duration_seconds(value):
    match = re.fullmatch(r'([1-9][0-9]{0,8})([hm])', value or '')
    if not match:
        raise BridgeError('Use a positive duration such as 2h or 30m')
    count, unit = match.groups()
    return int(count) * (3600 if unit == 'h' else 60)


def rfc3339(value):
    if not isinstance(value, str) or not re.fullmatch(
            r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)', value):
        raise BridgeError('Expected an RFC3339 timestamp')
    try:
        return datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        raise BridgeError('Expected an RFC3339 timestamp') from None


def since_timestamp(value):
    if not value.endswith(('h', 'm')):
        rfc3339(value)
        return value
    try:
        return (datetime.now(timezone.utc) - timedelta(seconds=duration_seconds(value))).isoformat()
    except OverflowError:
        raise BridgeError('History duration is out of range') from None


async def history(client, *, partner=None, message_id=None, last=None, since=None, agreed=False):
    if (message_id and (partner or since is not None or agreed)) or not (
            partner or message_id or since is not None or agreed):
        raise BridgeError('History requires --with, --id, --since or --agreed; --id selects one message')
    if last is not None and (type(last) is not int or not 1 <= last <= 10000):
        raise BridgeError('Invalid history limit')
    request = {}
    if agreed:
        if not getattr(client, 'message_kinds', False):
            raise BridgeError('--agreed requires NATS control with message kinds enabled')
        request['agreed'] = True
    if partner:
        request['with'] = agent_name(partner, registration=True)
    if message_id:
        request['id'] = message_selector(message_id)
    if since is not None:
        request['since'] = since_timestamp(since)
    if last is not None:
        request['last'] = last
    page = await client.request('ctl.history', request)
    if message_id:
        return page
    messages = page['messages']
    retention = page['retention']
    remaining = None if last is None and (agreed or (since is not None and not partner)) else (
        (last if last is not None else min(5, retention)) - len(messages))
    seen = set()
    while (remaining is None or remaining > 0) and page.get('next_before'):
        before = identifier(page['next_before'])
        if not page['messages'] or before != page['messages'][0]['id'] or before in seen:
            raise BridgeError('Invalid NATS history cursor')
        seen.add(before)
        size = retention if remaining is None else remaining
        page = await client.request('ctl.history', {**request, 'last': size, 'before': before})
        messages = page['messages'] + messages
        if remaining is not None:
            remaining -= len(page['messages'])
    return {'messages': messages, 'retention': retention}


def latest_lines(rows):
    lines = []
    for row in rows:
        partner = agent_name(row['with'])
        source = agent_name(row['from'])
        at = rfc3339(row['at'])
        short_id = identifier(row['id'])[:8]
        preview = ''.join(char if char.isprintable() else ' ' for char in row['preview'][:120])
        lines.append((at, f'{partner}  {row["at"]}  {source}  {preview}  {short_id}'))
    return [line for _, line in sorted(lines, key=lambda item: item[0], reverse=True)]


def watch_request(args):
    if args.list or args.cancel:
        if args.after is not None or args.note is not None:
            raise BridgeError('--after and --note are only valid with --agent')
        return {'action': 'list'} if args.list else {'action': 'cancel', 'id': identifier(args.cancel)}
    if not args.after or not args.note or not args.note.strip():
        raise BridgeError('--agent requires --after and --note')
    if contains_findings(args.note):
        raise BridgeError('Possible secrets detected; redact the note before creating a watch')
    return {'action': 'create', 'agent': agent_name(args.agent, registration=True),
            'after_seconds': duration_seconds(args.after), 'note': args.note}


def expect_request(args):
    request = {'agent': agent_name(args.agent, registration=True)}
    if args.clear:
        if args.until is not None:
            raise BridgeError('--until requires --reason')
        return dict(request, clear=True)
    if not args.reason.strip() or len(args.reason.encode('utf-8')) > 512:
        raise BridgeError('--reason must contain text and fit within 512 UTF-8 bytes')
    if contains_findings(args.reason):
        raise BridgeError('Possible secrets detected; redact the expectation reason')
    request['reason'] = args.reason
    if args.until is not None:
        if rfc3339(args.until) <= datetime.now(timezone.utc):
            raise BridgeError('--until must be in the future')
        request['until'] = args.until
    return request


def call(path, source, operation, *, validate_settings=None):
    settings = config(path)
    agent = agent_name(source or os.environ.get('CSL_AGENT'), registration=True)
    if validate_settings is not None:
        validate_settings(settings)

    async def run():
        client = await Client.connect_active(settings, agent)
        try:
            return await operation(client)
        finally:
            await close_best_effort(client.connection)

    try:
        return run_cli(run())
    except (OSError, ValueError, KeyError, BridgeError):
        raise
    except Exception as error:
        raise BridgeError(f'NATS operation unconfirmed ({type(error).__name__})') from None


def command(args):
    if args.hub_action == 'delivery':
        return delivery_command(args)
    builders = {'watch': watch_request, 'expect': expect_request}
    request_body = builders[args.hub_action](args) if args.hub_action in builders else None
    move = None
    if args.hub_action == 'move':
        from csl_nats_enrollment import machine
        move = {'id': identifier(args.id) if args.id else str(uuid.uuid4()),
                'name': agent_name(args.name, registration=True), 'to': machine(args.to)}
        if args.now_if_idle:
            move['now_if_idle'] = True

    async def operation(client):
        if args.hub_action == 'check':
            from csl_nats_check import check
            return await check(client, agent=args.agent, machine=args.machine)
        if move:
            print('operation_id=' + move['id'], file=sys.stderr)
            return await client.request('ctl.move', move)
        if args.hub_action == 'history':
            return await history(client, partner=args.partner, message_id=args.message_id, last=args.last,
                                 since=args.since, agreed=getattr(args, 'agreed', False))
        if args.hub_action in ('allow', 'deny'):
            return await client.request('ctl.pairs', {'action': args.hub_action,
                                        'a': agent_name(args.pair_a, registration=True),
                                        'b': agent_name(args.pair_b, registration=True)})
        if args.hub_action == 'pairs':
            result = await client.request('ctl.pairs', {'action': 'list', 'pending': args.pending})
            return {'pending': result['pending']} if args.pending else result
        if request_body is not None:
            return await client.request('ctl.' + args.hub_action, request_body)
        if args.hub_action == 'put':
            with args.path.open('rb') as stream:
                return await put(client, stream, args.path.name, args.to)
        if args.hub_action == 'fetch':
            return await fetch(client, args.id, args.out)
        request = {}
        if getattr(args, 'partner', None):
            request['with'] = agent_name(args.partner, registration=True)
        if getattr(args, 'task', None):
            request['task'] = args.task
        return await client.request('ctl.' + args.hub_action, request)

    if not args.nats_config:
        raise BridgeError('No NATS enrollment for this agent; identify it with --from or pass --nats-config PATH')
    from csl_agents import nats_source

    source = nats_source(args.source, args.nats_config)
    if args.hub_action == 'complete':
        from csl_nats_turns import complete

        options = {}
        if args.partner:
            options['with'] = agent_name(args.partner, registration=True)
        if args.task:
            if contains_findings(args.task):
                raise BridgeError('Possible secrets detected; redact the completion task')
            options['task'] = args.task
        result = complete(config(args.nats_config), source, options)
        print(encode(result))
        if result['state'] == 'pending':
            raise BridgeError('Completion queued locally; waiting for control acknowledgment')
        if result['state'] == 'failed':
            raise BridgeError('Control rejected completion (' + result['reason'] + ')')
        return
    result = call(args.nats_config, source, operation)
    if args.hub_action == 'latest':
        partner = agent_name(args.name, registration=True) if args.name else None
        for line in latest_lines(row for row in result if partner is None or row['with'] == partner):
            print(line)
    else:
        print(encode(result))
        if args.hub_action == 'check' and any(row['state'] != 'replied' for row in result['agents']):
            raise BridgeError('One or more delivery checks did not reach replied')


def delivery_command(args):
    target = agent_name(args.name, registration=True)
    mode = args.delivery
    if mode != 'immediate':
        minutes = re.fullmatch(r'grouped:([1-9][0-9]{0,8})', mode)
        if not minutes or int(minutes[1]) > (2**63 - 1) // 60_000_000_000:
            raise BridgeError('Delivery must be immediate or grouped:N with a positive integer minute count')
    if not args.nats_config:
        raise BridgeError('Delivery configuration requires NATS enrollment or --nats-config')

    async def update(request):
        expected = {'name': target, 'delivery': mode}
        changed = await request(expected)
        if changed != expected:
            raise BridgeError('Delivery update returned an unexpected agent or mode')
        readback = await request({'name': target})
        if readback != expected:
            raise BridgeError('Delivery mode readback did not match the requested agent and mode')
        return readback

    if args.delegate_creds:
        if args.source not in (None, 'comms-orchestrator'):
            raise BridgeError('Delegated delivery uses the comms-orchestrator credential')
        from csl_move_operator import call_delegate

        async def delegated(body):
            return await call_delegate(args.nats_config, args.delegate_creds, {'action': 'delivery', **body})

        result = run_cli(update(delegated))
    else:
        from csl_agents import nats_source

        async def operation(client):
            async def settings(body):
                return await client.request('ctl.settings', body)
            return await update(settings)

        result = call(args.nats_config, nats_source(args.source, args.nats_config), operation)
    print(encode(result))


def add_options(parser):
    parser.add_argument('--nats-config', type=Path)
    parser.add_argument('--from', dest='source')
