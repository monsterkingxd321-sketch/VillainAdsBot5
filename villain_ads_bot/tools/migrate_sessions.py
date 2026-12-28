"""
Converts every SQLite ``session_bytes`` blob into a compact ``session_string``.

    python -m villain_ads_bot.tools.migrate_sessions [--dry-run]

A blob is removed only after the string was rebuilt, written and read back.
Blobs that cannot be converted are left untouched.
"""
import sys

from villain_ads_bot.core import tg_session
from villain_ads_bot.data import database


def migrate(dry_run: bool = False) -> dict:
    """Blocking - call through ``asyncio.to_thread`` from the bot."""
    result = {"total": 0, "converted": 0, "failed": [], "bytes_freed": 0}
    for ref in database.legacy_blob_sessions():
        # One blob in memory at a time.
        sess = database.get_session_blob(ref["_id"])
        if not sess:
            continue
        result["total"] += 1
        name = sess.get("session_id") or sess.get("phone") or str(sess["_id"])
        blob = bytes(sess.get("session_bytes") or b"")
        try:
            # The blob is the newest state unless a string was saved after it.
            string = sess.get("session_string") or tg_session.string_from_bytes(blob)
            digest = tg_session.key_hash(string)
            if not dry_run and not database.store_session_string(name, string, digest, drop_blob=True):
                raise RuntimeError("read-back did not match")
            result["converted"] += 1
            result["bytes_freed"] += len(blob)
        except Exception as e:
            result["failed"].append(f"{name}: {type(e).__name__}: {e}")
    return result


def main():
    dry_run = "--dry-run" in sys.argv[1:]
    database.db_init()
    result = migrate(dry_run)
    print(f"{'Would convert' if dry_run else 'Converted'} {result['converted']}/{result['total']} "
          f"sessions, {result['bytes_freed'] / 1024 / 1024:.1f} MB of blobs.")
    for line in result["failed"]:
        print("  kept blob:", line)


if __name__ == "__main__":
    main()
