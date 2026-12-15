"""Persist the point of no return for a same-name CSL agent move."""
import fcntl
import os
from pathlib import Path

from csl_bridge_store import BridgeError, encode, identifier, private_directory
from csl_nats_machine import read_private, write_private


class MovePreparationError(BridgeError):
    def __init__(self, reason, *, count=None, message=None):
        super().__init__(message or reason)
        self.detail = {'reason': reason}
        if type(count) is int and count > 0:
            self.detail['count'] = count


def prepare_step(reason, callback, *args):
    try:
        return callback(*args)
    except MovePreparationError:
        raise
    except (BridgeError, OSError):
        raise MovePreparationError(reason) from None


def coordinate(root, operation, request, *, export, transfer, stage, verify, rebind, rollback, finish, audit=None):
    def prepare(op, plan):
        packet = prepare_step('source_export', export, op, plan)
        if packet.get('state') == 'failed':
            reason = packet.get('step')
            if reason == 'export_secret_findings':
                raise MovePreparationError(reason, count=packet.get('count'))
            if reason in ('export_timeout_or_launch', 'export_command', 'source_changed'):
                raise MovePreparationError(reason)
            raise MovePreparationError('source_export')
        if packet['state'] != 'exported':
            return packet
        prepare_step('package_transfer', transfer, op, plan, packet)
        staged = prepare_step('target_stage', stage, op, plan)
        if staged['state'] == 'ready':
            prepare_step('source_verify', verify, op, plan)
        return staged

    return move(root, operation, request, prepare=prepare, rebind=rebind, rollback=rollback, finish=finish, audit=audit)


def move(root, operation, request, *, prepare, rebind, rollback, finish, audit=None):
    operation = identifier(operation)
    root = private_directory(root, create=True)
    path = root / (operation + '.json')
    with os.fdopen(os.open(root / (operation + '.lock'), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)) as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {'id': operation, 'state': 'pending', 'step': 'operation_busy'}
        return run_move(path, operation, request, prepare, rebind, rollback, finish, audit)


def run_move(path: Path, operation, request, prepare, rebind, rollback, finish, audit):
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
        plan = request
        if request.get('retain_secret_findings') is True:
            expected = 'retain-secret-findings by ' + request['retention_actor']
            if journal.get('audit') != expected:
                try:
                    observed = audit(operation, request) if audit else None
                except (BridgeError, OSError):
                    observed = None
                if observed != expected:
                    return {'id': operation, 'state': 'pending', 'step': 'export_audit'}
                save('prepare', audit=observed)
            plan = dict(request, retention_audit=journal['audit'])
        try:
            staged = prepare(operation, plan)
            if staged['state'] in ('busy', 'owner_start'):
                return dict(staged, id=operation)
            if staged['state'] != 'ready':
                raise BridgeError('Unexpected move target readiness')
            target = identifier(staged['thread'])
            if target == request['thread']:
                raise BridgeError('Move target reused the source thread ID')
        except MovePreparationError as error:
            step = 'export_secret_findings' if error.detail['reason'] == 'export_secret_findings' else 'preflight'
            save('rollback', failure=step, failure_detail=error.detail)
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
            return {'id': operation, 'state': 'pending', 'step': receipt.get('step', 'rebind_unconfirmed'),
                    **{key: receipt[key] for key in ('blocking_ids', 'blockers_truncated') if key in receipt}}

    if journal['phase'] == 'rollback':
        cleanup = rollback(operation, request)
        if cleanup.get('state') != 'discarded':
            return {**cleanup, 'id': operation, 'state': 'pending'}
        detail = journal.get('failure_detail', {})
        result = {'id': operation, 'state': 'failed', 'step': journal['failure'],
                  **{key: value for key, value in detail.items()
                     if key != 'reason' or value != journal['failure']}}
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
