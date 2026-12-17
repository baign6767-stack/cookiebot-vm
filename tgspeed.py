"""Measure direct Telegram MTProto download speed from the runner.

Each bot token opens CONN independent MTProto connections to the file's DC
(exported auth senders) and each connection streams 1 MiB upload.getFile
chunks. This mirrors gotd's UploadClient multi-connection pool.
"""
import asyncio, base64, json, os, sys, time

from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import InputDocumentFileLocation

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
DOC = json.loads(os.environ["TG_DOC"])
TOKENS = [t.strip() for t in os.environ.get("TG_TOKENS", "").split(",") if t.strip()]
WORKERS = DOC.get("workers") or [
    dict(token=t, doc_id=DOC["doc_id"], access_hash=DOC["access_hash"],
         file_reference=DOC["file_reference"], dc_id=DOC.get("dc_id"))
    for t in TOKENS
]
LIMIT = int(os.environ.get("TG_LIMIT", "0"))  # 0 = all tokens
SKIP = int(os.environ.get("TG_SKIP", "0"))
if SKIP:
    WORKERS = WORKERS[SKIP:]
if LIMIT:
    WORKERS = WORKERS[:LIMIT]
SESSIONS = json.loads(os.environ.get("TG_SESSIONS") or "{}")
DUR = float(os.environ.get("TG_DUR", "12"))
CONC = int(os.environ.get("TG_CONC", "1"))  # iterators per connection
CONN = int(os.environ.get("TG_CONN", "4"))  # independent connections per token
CHUNK = int(os.environ.get("TG_CHUNK", str(1 << 20)))
SIZE = int(DOC["size"])

# shared state (single asyncio thread)
stop_evt = None
counter = 0
errors = {}


def make_doc(w):
    return InputDocumentFileLocation(
        id=w["doc_id"],
        access_hash=w["access_hash"],
        file_reference=base64.b64decode(w["file_reference"]),
        thumb_size="",
    )


async def stream(cli, sender, doc, wid, phase):
    global counter
    pos = (wid * CHUNK + phase * 8 * CHUNK) % max(1, SIZE - CHUNK)
    while not stop_evt.is_set():
        try:
            res = await cli._call(sender, GetFileRequest(doc, offset=pos, limit=CHUNK))
            data = res.bytes
            n = len(data)
            if n == 0:
                await asyncio.sleep(0.05)
                continue
            pos += n
            if pos >= SIZE:
                pos = 0
            counter += n
        except FloodWaitError as e:
            errors["FLOOD_WAIT"] = errors.get("FLOOD_WAIT", 0) + 1
            await asyncio.sleep(min(e.seconds + 0.5, 30))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            key = "%s: %s" % (type(e).__name__, str(e)[:100])
            errors[key] = errors.get(key, 0) + 1
            await asyncio.sleep(1)


async def make_sender(cli, dc, attempts=4):
    last = None
    for i in range(attempts):
        try:
            s = await cli._create_exported_sender(dc)
            return s
        except FloodWaitError as e:
            last = e
            await asyncio.sleep(min(e.seconds + 0.5, 15))
        except Exception as e:
            last = e
            await asyncio.sleep(0.5 * (i + 1))
    raise last


async def main():
    global stop_evt, counter
    stop_evt = asyncio.Event()
    t_boot = time.time()
    clients = []
    for i, w in enumerate(WORKERS):
        sess = SESSIONS.get(w["token"])
        cli = TelegramClient(StringSession(sess or None), API_ID, API_HASH)
        await cli.connect()
        if not sess:
            try:
                await cli.sign_in(bot_token=w["token"])
            except Exception as e:
                print("sign_in token#%d failed: %r" % (i, e), flush=True)
                continue
        try:
            await cli.get_me()
        except Exception as e:
            print("session token#%d invalid: %r" % (i, e), flush=True)
            continue
        clients.append((cli, make_doc(w), int(w.get("dc_id") or 1)))
    conns = []
    for i, (cli, doc, dc) in enumerate(clients):
        for j in range(CONN):
            try:
                s = await make_sender(cli, dc)
                conns.append((cli, s, doc))
            except Exception as e:
                print("sender token#%d conn#%d failed: %r" % (i, j, e), flush=True)
    print("tokens=%d senders=%d iterators_per_sender=%d chunk=%d boot=%.1fs dur=%ss"
          % (len(clients), len(conns), CONC, CHUNK, time.time() - t_boot, DUR), flush=True)
    if not conns:
        print("RESULT no connections", flush=True)
        return
    # warmup: one 64 KiB request per sender
    await asyncio.gather(*[
        cli._call(s, GetFileRequest(doc, offset=0, limit=65536)) for cli, s, doc in conns
    ], return_exceptions=True)
    tasks = []
    for i, (cli, s, doc) in enumerate(conns):
        for p in range(CONC):
            tasks.append(asyncio.create_task(stream(cli, s, doc, i, p)))
    t0 = time.time()
    last = 0
    last_t = t0
    while time.time() - t0 < DUR:
        await asyncio.sleep(1)
        now = time.time()
        c = counter
        inst = (c - last) / max(1e-6, now - last_t)
        last, last_t = c, now
        print("  %.1fs  total=%.1f MB  inst=%.1f MB/s" % (now - t0, c / 1e6, inst / 1e6), flush=True)
    stop_evt.set()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    elapsed = time.time() - t0
    c = counter
    print("RESULT %.1f MB in %.1fs = %.1f MB/s errors=%d"
          % (c / 1e6, elapsed, c / elapsed / 1e6, sum(errors.values())), flush=True)
    for k, v in list(errors.items())[:12]:
        print("  error x%d: %s" % (v, k), flush=True)
    for cli, _doc, _dc in clients:
        await cli.disconnect()


asyncio.run(main())
