"""
Session storage, upload, migration, caches and sharding.

The MongoDB parts run only when a local server answers on MONGODB_URI (they use
and drop their own ``_scale_test`` database).
"""
import asyncio
import gc
import inspect
import os
import sys
import tempfile
import time
import weakref
import zipfile
from types import SimpleNamespace

sys.path.insert(0, os.path.abspath("."))
os.environ.setdefault("API_ID", "1")
os.environ.setdefault("API_HASH", "a")

from telethon.tl import types

from villain_ads_bot import config
from villain_ads_bot.core import tg_session
from villain_ads_bot.data import database


def ok(label, condition):
    print(f"  {'OK  ' if condition else 'FAIL'}  {label}")
    assert condition, label


def new_string():
    return tg_session.make_string(2, "149.154.167.51", 443, os.urandom(256))


def sqlite_bytes(string, folder, entities=0):
    path = os.path.join(folder, "x.session")
    tg_session.write_sqlite_session(string, path)
    if entities:
        import sqlite3
        conn = sqlite3.connect(path)
        conn.executemany("INSERT INTO entities VALUES (?,?,?,?,?,?)",
                         [(i, i, f"user{i}", None, "n" * 100, 0) for i in range(1, entities + 1)])
        conn.commit()
        conn.close()
    with open(path, "rb") as f:
        return f.read()


def build_zip(folder, count):
    strings = [new_string() for _ in range(count)]
    data = [sqlite_bytes(s, folder) for s in strings]
    path = os.path.join(folder, "up.zip")
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for i, blob in enumerate(data):
            ext = ".SESSION" if i % 2 else ".session"
            zf.writestr(f"a/b{i}/same_name{ext}", blob)
        zf.writestr("copy/dup.session", data[0])
        zf.writestr("strings/list.txt", new_string() + "\n" + new_string() + "\n")
        zf.writestr("__MACOSX/a/b0/._same_name.session", b"junk")
        zf.writestr(".hidden/x.session", b"junk")
        zf.writestr("readme.md", "hello")
        zf.writestr("bad/broken.session", b"SQLite format 3\x00garbage")
    return path, strings


def test_offline(tmp):
    string = new_string()
    blob = sqlite_bytes(string, tmp, entities=5000)
    ok("a bloated SQLite blob converts to the same login",
       tg_session.string_from_bytes(blob) == string and len(blob) > 300_000 and len(string) < 400)

    path, strings = build_zip(tmp, 300)
    started = time.perf_counter()
    parsed = tg_session.parse_upload(path, "up.zip")
    elapsed = time.perf_counter() - started
    print(f"        parsed {parsed['found']} sessions in {elapsed:.2f}s")
    got = {s["session_string"] for s in parsed["sessions"]}
    ok("every session of the zip is captured", set(strings) <= got and len(got) == 302)
    ok("duplicates and corrupt files are counted",
       parsed["duplicates"] == 1 and parsed["corrupt"] == ["broken.session"] and parsed["found"] == 304)
    ok("300 files parse in under 4s", elapsed < 4)

    session = tg_session.CompactSession(string)
    for i in range(3000):
        session.process_entities(types.contacts.ResolvedPeer(
            peer=types.PeerUser(i + 1), chats=[],
            users=[types.User(id=i + 1, access_hash=i + 10, username=f"u{i}")]))
    ok("the entity cache stays bounded", len(session._entities) == tg_session.ENTITY_CACHE_SIZE)
    ok("recent peers still resolve", session.get_entity_rows_by_id(3000) == (3000, 3009))


async def test_pytgcalls_client():
    """PyTgCalls must accept our clients and release its engine afterwards."""
    from pytgcalls import PyTgCalls
    from villain_ads_bot.services.userbot import UserBot

    bot = UserBot("+1")
    bot.client = tg_session.make_client(new_string(), 1, "a")
    engines = []
    for _ in range(3):
        before = bot.client.list_event_handlers()
        bot.pytgcalls_client = PyTgCalls(bot.client)
        bot._pytg_handlers = [h for h in bot.client.list_event_handlers() if h not in before]
        engines.append(weakref.ref(bot.pytgcalls_client))
        await bot._destroy_pytgcalls()
    gc.collect()
    ok("PyTgCalls accepts the client", True)
    ok("no handlers are left behind", not bot.client.list_event_handlers())
    ok("destroyed engines are freed", not any(ref() for ref in engines))


def test_shards():
    from villain_ads_bot.services import userbot_manager as manager
    total, shard = config.TOTAL_SHARDS, config.SHARD_ID
    try:
        config.TOTAL_SHARDS = 4
        ids = [f"+91{n:010d}" for n in range(2000)]
        counts = [0] * 4
        for sid in ids:
            counts[manager.shard_of(sid)] += 1
        ok("2000 sessions spread over 4 shards", min(counts) > 400)
        ok("the '+' prefix does not change the shard",
           all(manager.shard_of(s) == manager.shard_of(s[1:]) for s in ids))
    finally:
        config.TOTAL_SHARDS, config.SHARD_ID = total, shard


class FakeClient:
    def __init__(self, session_string):
        self.string = session_string

    async def connect(self):
        await asyncio.sleep(0.01)

    async def disconnect(self):
        pass

    async def get_me(self):
        n = int(tg_session.key_hash(self.string)[:8], 16)
        return types.User(id=n, first_name="Acc", phone=str(10**10 + n))


class FakeMessage:
    def __init__(self):
        self.edits = []

    async def edit(self, text, **kwargs):
        self.edits.append(text)


class FakeBot:
    def __init__(self):
        self.handlers = {}
        self.upload = None

    def on(self, builder):
        def register(fn):
            self.handlers[fn.__name__] = fn
            return fn
        return register

    async def download_media(self, media, file):
        with open(self.upload, "rb") as src, open(file, "wb") as dst:
            dst.write(src.read())


async def test_upload_flow(tmp):
    from villain_ads_bot.core import utils
    from villain_ads_bot.handlers import add_bot, my_bots
    from villain_ads_bot.services import userbot_manager

    started = []

    async def fake_start(sid, owner_id=None):
        started.append(sid)
        return True

    async def nothing(*args, **kwargs):
        return None

    tg_session.make_client = lambda string, *a, **k: FakeClient(string)
    userbot_manager.start_userbot = fake_start
    my_bots.show_bots_list = nothing
    utils.safe_send_to_log_group = nothing
    utils.get_allowed_slots = lambda uid: 10
    config.DOWNLOADS_DIR = os.path.join(tmp, "dl")
    config.USER_DATA_DIR = os.path.join(tmp, "users")

    bot = FakeBot()
    add_bot.register_handlers(bot)
    bot.upload, _ = build_zip(tmp, 8)
    user_id = 777
    add_bot._login_states[user_id] = {"step": "WAITING_FOR_SESSION_FILE", "remaining_slots": 6}

    prog = FakeMessage()

    async def reply(text, **kwargs):
        return prog

    document = SimpleNamespace(attributes=[SimpleNamespace(file_name="up.zip")], mime_type="application/zip")
    event = SimpleNamespace(
        sender_id=user_id, chat_id=user_id, is_private=True, text="", raw_text="",
        media=object(), document=document, reply=reply, respond=reply, edit=prog.edit,
        answer=nothing,
        message=SimpleNamespace(document=document, media=object(), message="", text=""))

    handler = next(fn for fn in bot.handlers.values()
                   if "WAITING_FOR_SESSION_FILE" in inspect.getsource(fn)
                   and "WAITING_FOR_OTP" in inspect.getsource(fn))
    await handler(event)
    state = add_bot._login_states[user_id]
    for _ in range(200):
        if state.get("step") == "WAITING_FOR_SESSION_MODE":
            break
        await asyncio.sleep(0.05)
    ok("the upload reaches the Fresh/Keep choice", state.get("step") == "WAITING_FOR_SESSION_MODE")
    ok("accounts are accepted up to the slot limit", len(state["pending_sessions"]) == 6)
    ok("the counts are reported",
       any("Found :</b> 12" in e and "Captured :</b> 10" in e for e in prog.edits))
    ok("captures are stored", database._db.session_captures.count_documents({"user_id": user_id}) == 10)

    await bot.handlers["sess_mode_keep_callback"](event)
    database.flush_pending_writes()
    docs = list(database._db.sessions.find({"user_id": user_id}))
    ok("every accepted account is hosted", len(docs) == 6 and len(started) == 6)
    ok("only the compact string is stored",
       all(d.get("session_string") and "session_bytes" not in d for d in docs))
    ok("hosted captures are removed",
       database._db.session_captures.count_documents({"user_id": user_id}) == 4)


def test_database(tmp):
    from villain_ads_bot.tools.migrate_sessions import migrate

    strings = [new_string() for _ in range(3)]
    for i, string in enumerate(strings):
        database._db.sessions.insert_one(
            {"session_id": f"+100{i}", "user_id": 1, "session_bytes": sqlite_bytes(string, tmp, 3000)})
    database._db.sessions.insert_one({"session_id": "+999", "user_id": 1, "session_bytes": b"broken"})

    ok("a dry run changes nothing",
       migrate(dry_run=True)["converted"] == 3 and len(database.legacy_blob_sessions()) == 4)
    result = migrate()
    ok("blobs are converted", result["converted"] == 3 and len(result["failed"]) == 1)
    stored = {d["session_id"]: d for d in database._db.sessions.find()}
    ok("the string is kept and the blob dropped",
       all(stored[f"+100{i}"]["session_string"] == s and "session_bytes" not in stored[f"+100{i}"]
           for i, s in enumerate(strings)))
    ok("an unreadable blob is left alone", stored["+999"]["session_bytes"] == b"broken")

    database.mark_invalid_entity("-100123", 3600)
    database.flush_pending_writes()
    ok("unreachable targets survive a restart", "-100123" in database.load_invalid_entities(10))
    ttl = database._db.invalid_entities.index_information()
    ok("they expire through a TTL index", any("expireAfterSeconds" in v for v in ttl.values()))


def run_tests():
    print("=" * 60)
    print("RUNNING SESSION / UPLOAD / SCALE TESTS")
    print("=" * 60)
    with tempfile.TemporaryDirectory() as tmp:
        test_offline(tmp)
        asyncio.run(test_pytgcalls_client())
        test_shards()

        uri = os.getenv("MONGODB_URI", "")
        if "localhost" not in uri and "127.0.0.1" not in uri:
            print("  SKIP  MongoDB tests (set MONGODB_URI to a local server)")
        else:
            from pymongo import MongoClient
            client = MongoClient(uri, serverSelectionTimeoutMS=3000)
            client.drop_database("_scale_test")
            config.MONGODB_URI = uri.split("?")[0].rsplit("/", 1)[0] + "/_scale_test"
            database.db_init()
            try:
                test_database(tmp)
                asyncio.run(test_upload_flow(tmp))
            finally:
                database.flush_pending_writes()
                client.drop_database("_scale_test")
    print("ALL SESSION / SCALE TESTS PASSED")


if __name__ == "__main__":
    run_tests()
