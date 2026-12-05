"""One bounded Claude inbox pull while this host has no connector owner."""
import asyncio
from functools import partial
import logging
import os
from pathlib import Path
import socket
import sqlite3
import stat

from csl_bridge_engine import claim_connector
from csl_bridge_store import BridgeError, Store
from csl_nats import (ClaudePending, Client, Ledger, close_best_effort, config, receive_one, recover_acks)
from csl_nats_check import readiness

LOG = logging.getLogger(__name__)
PULL_BUDGET = 3
SETTLE_BUDGET = 2


def adapter_path(agent, explicit):
    from csl_agents import enrollment_path, sender_routes

    value = explicit or os.environ.get('CSL_NATS_CONFIG')
    if not value:
        routes = sender_routes()
        value = routes['senders'].get(agent) if routes else None
    return enrollment_path(value) if value else None


def socket_is_live(home):
    path = home / 'connector.sock'
    try:
        info = path.lstat()
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid():
            raise BridgeError('Unverified connector socket')
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.settimeout(.15)
            connection.connect(str(path))
    except (FileNotFoundError, ConnectionRefusedError):
        return False
    return True


def enrolled_hook(inbox, explicit):
    tenant, agent, session = inbox.route
    path = adapter_path(agent, explicit)
    if path is None:
        return None
    settings = config(path, quarantine=True)
    endpoint = settings['agents'].get(agent)
    if (settings['tenant'] != tenant or not endpoint or endpoint.get('cli') != 'claude'
            or endpoint['session'] != session or Path(endpoint['mailbox_home']).resolve() != inbox.store.home):
        raise BridgeError('NATS hook does not match its adapter binding')
    return path, settings, endpoint


def surface_offline(inbox, limit, emit, explicit=None):
    """Return whether the hook boundary ran while holding the connector lock."""
    try:
        enrolled = enrolled_hook(inbox, explicit)
        if not enrolled:
            return False
        path, settings, endpoint = enrolled
        home = settings['connector_home']
        if socket_is_live(home) or inbox.move_paused():
            return False
        lock = claim_connector(home)
    except (BridgeError, OSError, sqlite3.Error):
        return False
    with lock:
        try:
            if socket_is_live(home) or inbox.move_paused():
                return False
        except (BridgeError, OSError, sqlite3.Error):
            return False
        try:
            from nats.errors import Error, TimeoutError as NatsTimeout
        except ImportError:
            return False
        try:
            store = Store(home)
        except (BridgeError, OSError, sqlite3.Error):
            return False
        try:
            asyncio.run(pull_at_boundary(settings, endpoint, path, inbox, store, limit, emit,
                                         (Error, OSError, ValueError, sqlite3.Error), NatsTimeout))
        finally:
            store.close()
    return True


async def pull_at_boundary(settings, endpoint, path, inbox, store, limit, emit, errors, fetch_timeout):
    tenant, agent, session = inbox.route
    ledger = Ledger(store, tenant, agent, session)
    pending = ClaudePending(inbox, retire=inbox.retire)
    stage = partial(inbox.stage, config_path=path)
    check = partial(readiness, None, agent, endpoint, claude=inbox)
    client = None
    try:
        try:
            async with asyncio.timeout(PULL_BUDGET):
                client = await Client.connect_active(settings, agent)
                subscription = await client.pull()
                try:
                    messages = await subscription.fetch(min(limit, 16), timeout=.5)
                except fetch_timeout:
                    messages = []
                for message in messages:
                    try:
                        await receive_one(client, ledger, message, stage, woken_ids=inbox.woken_ids,
                                          staged=True, hold=pending.hold, retire=inbox.retire, check_probe=check,
                                          check_expiry=True, unstaged=inbox.unstaged_ids)
                    except errors:
                        LOG.debug('Claude fallback left an inbox frame unacknowledged')
                await pending.settle(client, ledger, stage, errors)
        except errors:
            LOG.debug('Claude fallback pull deferred')
        emit()
        if client is not None:
            try:
                async with asyncio.timeout(SETTLE_BUDGET):
                    await pending.settle(client, ledger, stage, errors)
                    await recover_acks(client, ledger, errors)
            except errors:
                LOG.debug('Claude fallback acknowledgment deferred')
    finally:
        if client is not None:
            try:
                async with asyncio.timeout(.5):
                    await close_best_effort(client.connection)
            except TimeoutError:
                LOG.debug('Claude fallback connection close deferred')
