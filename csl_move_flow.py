"""Persist the point of no return for a same-name CSL agent move."""
import fcntl
import os
from pathlib import Path

from csl_bridge_store import BridgeError, encode, identifier, private_directory
from csl_nats_machine import read_private, write_private


def coordinate(root, operation, request, *, export, transfer, stage, verify, rebind, rollback, finish):
    def prepare(op, plan):
        packet = export(op, plan)
        if packet['state'] != 'exported':
            return packet
        transfer(op, plan, packet)
        staged = stage(op, plan)
        if staged['state'] == 'ready':
            verify(op, plan)
        return staged

    return move(root, operation, request, prepare=prepare, rebind=rebind, rollback=rollback, finish=finish)


def move(root, operation, request, *, prepare, rebind, rollback, finish):
    operation = identifier(operation)
    root = private_directory(root, create=True)
    path = root / (operation + '.json')
    with os.fdopen(os.open(root / (operation + '.lock'), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)) as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {'id': operation, 'state': 'pending', 'step': 'operation_busy'}
        return run_move(path, operation, request, prepare, rebind, rollback, finish)


def run_move(path: Path, operation, request, prepare, rebind, rollback, finish):
    def save(phase, **fields):
        journal.update(phase=phase, **fields)
        write_private(path, encode(journal))

    try:
        journal = read_private(path)
    except FileNotFoundError:
        journal = {'request': request}
        save('prepare')
    if journal['request'] != request:
        raise BridgeError('Move operation ID is already bound to different inputs')
    if journal['phase'] in ('moved', 'failed'):
        return journal['result']

    if journal['phase'] == 'prepare':
        try:
            staged = prepare(operation, request)
            if staged['state'] in ('busy', 'owner_start'):
                return dict(staged, id=operation)
            if staged['state'] != 'ready':
                raise BridgeError('Unexpected move target readiness')
            target = identifier(staged['thread'])
            if target == request['thread']:
                raise BridgeError('Move target reused the source thread ID')
        except (BridgeError, OSError):
            save('rollback', failure='preflight')
        else:
            # A lost rebind response is indistinguishable from a committed fence.
            save('rebind', target=target)

    if journal['phase'] == 'rebind':
        body = {'action': 'rebind', 'id': operation, 'name': request['name'],
                'from_machine': request['from_machine'], 'machine': request['machine'],
                'thread': journal['target']}
        try:
            receipt = rebind(body)
        except (BridgeError, OSError):
            return {'id': operation, 'state': 'pending', 'step': 'rebind_unconfirmed'}
        if receipt.get('id') != operation:
            return {'id': operation, 'state': 'pending', 'step': 'rebind_unconfirmed'}
        if receipt.get('state') == 'rebound' and receipt.get('step') == 'complete':
            save('finish')
        elif (receipt.get('state') == 'failed' and receipt.get('step') == 'pre_fence'
              and receipt.get('source_resume_safe') is True):
            save('rollback', failure='pre_fence')
        else:
            return {'id': operation, 'state': 'pending', 'step': receipt.get('step', 'rebind_unconfirmed')}

    if journal['phase'] == 'rollback':
        cleanup = rollback(operation, request)
        if cleanup.get('state') != 'discarded':
            return {**cleanup, 'id': operation, 'state': 'pending'}
        result = {'id': operation, 'state': 'failed', 'step': journal['failure']}
        save('failed', result=result)
        return result

    if journal['phase'] != 'finish':
        raise BridgeError('Invalid saved move phase')
    warning = finish(operation, request)
    result = {'id': operation, 'state': 'moved', 'thread': journal['target']}
    if warning:
        result['warning'] = warning
    save('moved', result=result)
    return result
