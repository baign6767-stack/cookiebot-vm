"""Measure direct Telegram MTProto download speed from the runner."""
import asyncio, base64, json, os, sys, time

from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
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
DUR = float(os.environ.get("TG_DUR", "12"))
CONC = int(os.environ.get("TG_CONC", "1"))
CONN = int(os.environ.get("TG_CONN", "1"))
CHUNK = int(os.environ.get("TG_CHUNK", str(1 << 20)))
DC = int(DOC.get("dc_id") or 0)
SIZE = int(DOC["size"])
BLOCKS = int(os.environ.get("TG_BLOCKS", "8"))  # chunks per iterator call

def make_doc(w):
    return InputDocumentFileLocation(
        id=w["doc_id"],
        access_hash=w["access_hash"],
        file_reference=base64.b64decode(w["file_reference"]),
        thumb_size="",
    )

stop_evt = None
counter = 0
errors = {}
lock = None


async def stream(cli, doc, wdc, worker_id, stride):
    global counter
    pos = worker_id * CHUNK
    while not stop_evt.is_set():
        try:
            got = 0
            async for data in cli.iter_download(
                doc, offset=pos, limit=BLOCKS, request_size=CHUNK, dc_id=wdc
            ):
                n = len(data)
                got += n
                pos += n
                if pos >= SIZE:
                    pos = worker_id * CHUNK
                async with lock:
                    counter += n
            if got == 0:
                await asyncio.sleep(0.05)
        except FloodWaitError as e:
            sys.stdout.write("FLOOD_WAIT %s on worker %d\n" % (e.seconds, worker_id))
            sys.stdout.flush()
            await asyncio.sleep(min(e.seconds + 0.5, 30))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            key = "%s: %s" % (type(e).__name__, str(e)[:120])
            async with lock:
                errors[key] = errors.get(key, 0) + 1
            await asyncio.sleep(1)


async def main():
    global stop_evt, lock
    stop_evt = asyncio.Event()
    lock = asyncio.Lock()
    clients = []
    async def mk(w):
        cli = TelegramClient(StringSession(), API_ID, API_HASH)
        await cli.connect()
        await cli.sign_in(bot_token=w["token"])
        return (cli, make_doc(w), int(w.get("dc_id") or DC or 0))
    jobs = [mk(w) for w in WORKERS for _ in range(CONN)]
    for c in await asyncio.gather(*jobs):
        clients.append(c)
    print("clients=%d conns=%d conc=%d chunk=%d dc=%s dur=%ss" % (len(clients), CONN, CONC, CHUNK, DC, DUR), flush=True)
    tasks = []
    nw = len(clients) * CONC
    for i, (cli, doc, wdc) in enumerate(clients):
        for j in range(CONC):
            wid = i * CONC + j
            tasks.append(asyncio.create_task(stream(cli, doc, wdc, wid, nw)))
    t0 = time.time()
    last = 0.0
    last_t = t0
    while time.time() - t0 < DUR:
        await asyncio.sleep(1)
        now = time.time()
        async with lock:
            c = counter
        inst = (c - last) / max(1e-6, now - last_t)
        last, last_t = c, now
        print("  %.1fs  total=%.1f MB  inst=%.1f MB/s" % (now - t0, c / 1e6, inst / 1e6), flush=True)
    stop_evt.set()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    elapsed = time.time() - t0
    async with lock:
        c = counter
    print("RESULT %.1f MB in %.1fs = %.1f MB/s errors=%d" % (c / 1e6, elapsed, c / elapsed / 1e6, sum(errors.values())), flush=True)
    for k, v in list(errors.items())[:10]:
        print("  error x%d: %s" % (v, k), flush=True)
    for cli, _d, _c in clients:
        await cli.disconnect()


asyncio.run(main())
