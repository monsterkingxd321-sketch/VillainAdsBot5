"""
Memory-bounded Telethon sessions and clients, plus session format conversion.

Why this exists
---------------
* A SQLite ``.session`` file stores every user / chat the account ever saw in
  its ``entities`` table. It grows without bound (137 KB - 3.5 MB per account
  in production) and is written on the event loop after every request.
* Telethon's plain ``StringSession`` keeps the same rows in an unbounded set.
* ``CompactSession`` keeps the ~350 byte string plus a small LRU of peers.
"""
import asyncio
import hashlib
import logging
import os
import sqlite3
import tempfile
import time
import zipfile
from collections import OrderedDict

from telethon import TelegramClient, utils as tl_utils
from telethon.crypto import AuthKey
from telethon.sessions import SQLiteSession, StringSession
from telethon.tl.types import PeerChannel, PeerChat, PeerUser

logger = logging.getLogger(__name__)

# Peers kept in RAM per account. 44 accounts x 1000 is a few MB.
ENTITY_CACHE_SIZE = int(os.getenv("SESSION_ENTITY_CACHE", "1000"))
# Telethon's own access-hash cache, flushed when it reaches this size.
TELETHON_ENTITY_LIMIT = int(os.getenv("TELETHON_ENTITY_CACHE", "2000"))

DC_MAP = {
    1: ("149.154.175.53", 443),
    2: ("149.154.167.51", 443),
    3: ("149.154.175.100", 443),
    4: ("149.154.167.91", 443),
    5: ("91.108.56.130", 443),
}
MAX_MEMBER_BYTES = 20 * 1024 * 1024
MAX_UPLOAD_SESSIONS = 5000


class CompactSession(StringSession):
    """StringSession whose entity cache is a bounded LRU instead of a set."""

    def __init__(self, string: str = None):
        super().__init__(string)
        self._entities = OrderedDict()  # peer id -> (id, hash, username, phone, None)

    def process_entities(self, tlo):
        cache = self._entities
        for row in self._entities_to_rows(tlo):
            cache[row[0]] = (row[0], row[1], row[2], row[3], None)
            cache.move_to_end(row[0])
        while len(cache) > ENTITY_CACHE_SIZE:
            cache.popitem(last=False)

    def get_entity_rows_by_id(self, id, exact=True):
        ids = (id,) if exact else (
            tl_utils.get_peer_id(PeerUser(id)),
            tl_utils.get_peer_id(PeerChat(id)),
            tl_utils.get_peer_id(PeerChannel(id)),
        )
        for candidate in ids:
            row = self._entities.get(candidate)
            if row:
                return row[0], row[1]
        return None

    def _find(self, column, value):
        for row in self._entities.values():
            if row[column] == value:
                return row[0], row[1]
        return None

    def get_entity_rows_by_username(self, username):
        return self._find(2, username)

    def get_entity_rows_by_phone(self, phone):
        return self._find(3, phone)

    def get_entity_rows_by_name(self, name):
        return None


def _warm_on_miss(client):
    """
    Nothing about peers survives a restart with a string session, so a numeric
    id that cannot be resolved triggers one dialog scan (at most every 10
    minutes per account) to learn the access hashes again.

    Patched on the instance on purpose: PyTgCalls rejects TelegramClient
    subclasses (it looks at the module of the client's class).
    """
    resolve = client.get_input_entity
    last_warm = None

    async def get_input_entity(peer):
        nonlocal last_warm
        try:
            return await resolve(peer)
        except ValueError:
            numeric = isinstance(peer, (int, PeerUser, PeerChat, PeerChannel))
            if not numeric or (last_warm is not None and time.monotonic() - last_warm < 600):
                raise
            last_warm = time.monotonic()
            await scan_dialogs(client, limit=200, timeout=15.0)
            return await resolve(peer)

    client.get_input_entity = get_input_entity


def make_client(session_string, api_id, api_hash, *, listen: bool = False, **kwargs):
    """Builds a memory-bounded client. ``listen=False`` receives no updates."""
    kwargs.setdefault("entity_cache_limit", TELETHON_ENTITY_LIMIT)
    session = session_string if isinstance(session_string, StringSession) else CompactSession(session_string)
    client = TelegramClient(session, api_id, api_hash,
                            receive_updates=listen, catch_up=False, **kwargs)
    _warm_on_miss(client)
    return client


def trim_client(client):
    """Drops Telethon's access-hash cache entries that updates do not need."""
    try:
        cache = client._mb_entity_cache
        if len(cache) > TELETHON_ENTITY_LIMIT // 2:
            keep = client._message_box.map
            cache.retain(lambda i: i == cache.self_id or i in keep)
    except Exception as e:
        logger.debug(f"trim_client: {e}")


# ---------------------------------------------------------------- dialogs

class GroupRef:
    """What the bot needs to know about a group. Never holds a Dialog/Message."""
    __slots__ = ("id", "title", "input_entity", "call_active")
    is_group = True
    is_user = False
    entity = None

    def __init__(self, dialog):
        self.id = dialog.id
        self.title = dialog.title or ""
        self.input_entity = dialog.input_entity
        self.call_active = bool(
            getattr(dialog.entity, "call_active", False)
            or getattr(dialog.entity, "call_not_empty", False)
        )


async def scan_dialogs(client, limit: int = 200, timeout: float = 30.0):
    """
    Returns ``(groups, user_count, complete)``. Dialogs are reduced to
    ``GroupRef`` as they arrive; a timeout keeps what was already read.
    """
    groups, users = [], 0

    async def _scan():
        nonlocal users
        async for dialog in client.iter_dialogs(limit=limit):
            dialog.message = None
            if dialog.is_user:
                users += 1
            elif dialog.is_group and not getattr(dialog.entity, "broadcast", False):
                groups.append(GroupRef(dialog))

    try:
        await asyncio.wait_for(_scan(), timeout=timeout)
    except asyncio.TimeoutError:
        if not groups and not users:
            raise
        return groups, users, False
    return groups, users, True


# ---------------------------------------------------------------- conversion

def make_string(dc_id: int, server: str, port: int, auth_key: bytes) -> str:
    if not auth_key or len(auth_key) != 256:
        raise ValueError("missing or invalid auth key")
    session = StringSession()
    default_ip, default_port = DC_MAP.get(int(dc_id), (None, 443))
    if not server:
        server = default_ip
    if not server:
        raise ValueError(f"unknown data center {dc_id}")
    session.set_dc(int(dc_id), server, int(port or default_port))
    session.auth_key = AuthKey(bytes(auth_key))
    return session.save()


def key_hash(session_string: str) -> str:
    """Stable identity of a login: the hash of its auth key."""
    return hashlib.sha256(StringSession(session_string).auth_key.key).hexdigest()


def string_from_sqlite_file(path: str) -> str:
    """Reads a Telethon or Pyrogram SQLite session. No network."""
    uri = "file:" + os.path.abspath(path).replace("%", "%25").replace("?", "%3f").replace("#", "%23")
    conn = sqlite3.connect(uri + "?mode=ro&immutable=1", uri=True)
    try:
        columns = [r[1] for r in conn.execute("PRAGMA table_info(sessions)")]
        if "auth_key" not in columns:
            raise ValueError("not a session database")
        if "server_address" in columns:
            row = conn.execute(
                "SELECT dc_id, server_address, port, auth_key FROM sessions "
                "WHERE length(auth_key) > 0 LIMIT 1").fetchone()
        else:  # Pyrogram
            row = conn.execute(
                "SELECT dc_id, NULL, NULL, auth_key FROM sessions LIMIT 1").fetchone()
    finally:
        conn.close()
    if not row:
        raise ValueError("no auth key in session")
    return make_string(*row)


def string_from_bytes(data: bytes) -> str:
    """Converts the content of a ``.session`` file (or a session string)."""
    if not data:
        raise ValueError("empty file")
    if data.startswith(b"SQLite format 3\x00"):
        fd, path = tempfile.mkstemp(suffix=".session")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            return string_from_sqlite_file(path)
        finally:
            os.remove(path)
    text = data.decode("ascii").strip()
    session = StringSession(text)
    if not session.auth_key:
        raise ValueError("session string without auth key")
    return session.save()


def string_from_doc(sess: dict):
    """Session string of a database document, from whatever it has."""
    if not sess:
        return None
    if sess.get("session_string"):
        return sess["session_string"]
    try:
        if sess.get("session_bytes"):
            return string_from_bytes(bytes(sess["session_bytes"]))
    except Exception as e:
        logger.warning(f"Could not convert session blob of {sess.get('session_id')}: {e}")
    path = sess.get("session_file")
    try:
        if path and os.path.exists(path):
            return string_from_sqlite_file(path)
    except Exception as e:
        logger.warning(f"Could not convert session file {path}: {e}")
    return None


def write_sqlite_session(session_string: str, path: str) -> str:
    """Writes a small ``.session`` file (exports, backups, log group)."""
    source = StringSession(session_string)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    for suffix in ("", "-wal", "-shm", "-journal"):
        if os.path.exists(path + suffix):
            os.remove(path + suffix)
    target = SQLiteSession(path[:-8] if path.endswith(".session") else path)
    target.set_dc(source.dc_id, source.server_address, source.port)
    target.auth_key = source.auth_key
    target.save()
    target.close()
    return path


# ---------------------------------------------------------------- uploads

def _string_lines(data: bytes):
    text = data.decode("utf-8", errors="ignore")
    return [ln.strip() for ln in text.splitlines()
            if len(ln.strip()) >= 80 and " " not in ln.strip()]


def parse_upload(path: str, file_name: str) -> dict:
    """
    Extracts every session of a ``.zip`` / ``.session`` / ``.txt`` upload
    without any network. Blocking - call through ``asyncio.to_thread``.

    Returns ``{"sessions": [{label, session_string, auth_key_hash}],
    "found", "duplicates", "corrupt": [label], "skipped"}``.
    """
    result = {"sessions": [], "found": 0, "duplicates": 0, "corrupt": [], "skipped": 0}
    seen = set()

    def add(label, data):
        if result["found"] >= MAX_UPLOAD_SESSIONS:
            result["skipped"] += 1
            return
        result["found"] += 1
        try:
            string = string_from_bytes(data)
            digest = key_hash(string)
        except Exception as e:
            logger.info(f"Unreadable session {label}: {type(e).__name__}: {e}")
            result["corrupt"].append(label)
            return
        if digest in seen:
            result["duplicates"] += 1
            return
        seen.add(digest)
        result["sessions"].append(
            {"label": label, "session_string": string, "auth_key_hash": digest})

    def add_file(name, data):
        base = name.rsplit("/", 1)[-1]
        if base.lower().endswith(".session"):
            add(base, data)
        else:
            lines = _string_lines(data)
            for i, line in enumerate(lines, 1):
                add(f"{base}#{i}" if len(lines) > 1 else base, line.encode("utf-8"))

    if not zipfile.is_zipfile(path):
        if file_name.lower().endswith(".zip"):
            raise ValueError("the zip archive is damaged")
        with open(path, "rb") as f:
            add_file(file_name, f.read(MAX_MEMBER_BYTES))
        return result

    with zipfile.ZipFile(path) as archive:
        for info in archive.infolist():
            name = info.filename.replace("\\", "/")
            parts = [p for p in name.split("/") if p not in ("", ".", "..")]
            if info.is_dir() or not parts:
                continue
            if "__MACOSX" in parts or any(p.startswith(".") for p in parts):
                continue
            base = parts[-1]
            if not base.lower().endswith((".session", ".txt")):
                continue
            try:
                if info.file_size > MAX_MEMBER_BYTES:
                    raise ValueError("member too large")
                data = archive.read(info)
            except Exception as e:  # bad CRC, password, truncated member
                logger.info(f"Unreadable zip member {name}: {e}")
                result["found"] += 1
                result["corrupt"].append(base)
                continue
            add_file(base, data)
    return result
