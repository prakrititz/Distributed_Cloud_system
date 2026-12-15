"""Scanning uploads in the background (the scanner itself is scanner/).

After an upload has been stored, its id is queued here. A few threads take
ids from the queue, read the object back chunk by chunk (as a download would,
checksums checked) and stream it to the scanner, then keep the verdict with
the object (ObjectMetadata.scan):

    clean        nothing found
    infected     a YARA rule matched: nobody may download it
    sensitive    leaked secrets in it: only its owner may download it
    unscannable  the scanner refused it (too large): downloads stay allowed

The upload itself never waits for this: it answers 201 at once, and the
object counts as "pending" until its verdict is in. Pending objects can be
downloaded, so the store works the same while the scanner is down.

Nothing is lost when the scanner is down, a chunk cannot be read or the
controller restarts: every SCAN_RETRY_SECONDS, and once at start, every object
without a verdict is queued again (objects stored before scanning existed
included).

A verdict worth knowing about (infected, sensitive) is a security event, so it
lands on the Kibana security dashboard. The findings carry only the kind of
secret and a hint, never the secret itself.
"""
import logging
import queue
import threading
import time

import requests

from helpers.log import log_event, security_event

# Verdicts that block downloads (for everyone / for everyone but the owner).
BLOCKED_FOR_ALL = "infected"
OWNER_ONLY = "sensitive"


class _SizedBody:
    """Blocks of bytes with a known total. requests sends a body with a length
    as it is, with Content-Length; a plain generator would be announced as
    "chunked" (and, with a Content-Length header added by hand, sent unframed
    under that announcement, which the scanner cannot read)."""

    def __init__(self, blocks, size: int):
        self.blocks = blocks
        self.size = size

    def __len__(self):
        return self.size

    def __iter__(self):
        return iter(self.blocks)


class ScannerClient:
    """Talks to the scanner over HTTP."""

    def __init__(self, url: str, timeout: float):
        self.url = url
        self.timeout = timeout
        self.session = requests.Session()

    def scan(self, blocks, size, object_id: str, name: str) -> dict:
        """Stream the bytes to the scanner; its answer, or ValueError if it
        will not scan this object (too large). requests.RequestException if
        it cannot be reached."""
        body = blocks if size is None else _SizedBody(blocks, size)   # unknown size: sent chunked
        r = self.session.post(f"{self.url}/scan", params={"object_id": object_id, "name": name},
                              data=body, headers={"Content-Type": "application/octet-stream"},
                              timeout=(2, self.timeout))
        if r.status_code == 413:
            raise ValueError(r.json().get("error", "too large to scan"))
        r.raise_for_status()
        return r.json()


class Scanning:
    def __init__(self, distributor, client=None, threads: int = 2, retry_seconds: float = 30):
        self.distributor = distributor
        self.client = client
        self.threads = threads
        self.retry_seconds = retry_seconds
        self._queue = queue.Queue()
        self._queued = set()
        self._lock = threading.Lock()
        self._started = False
        self._stop = threading.Event()

    @property
    def enabled(self) -> bool:
        return self.client is not None

    def status_of(self, meta) -> dict:
        """The scan as the API shows it: the verdict, or "pending" while there
        is none yet (or "off" when there is no scanner)."""
        if meta.scan.get("status"):
            return meta.scan
        return {"status": "pending" if self.enabled else "off"}

    def start(self) -> bool:
        """Start the scanning threads and queue everything without a verdict."""
        if not self.enabled or self._started:
            return False
        self._started = True
        for i in range(self.threads):
            threading.Thread(target=self._work, name=f"scan-{i}", daemon=True).start()
        threading.Thread(target=self._retry_loop, name="scan-retry", daemon=True).start()
        return True

    def stop(self) -> None:
        """Stop the threads (after the object each is scanning)."""
        self._stop.set()

    def submit(self, object_id: str) -> None:
        """Queue an object (once: queuing it again while it waits does nothing)."""
        if not self.enabled:
            return
        with self._lock:
            if object_id in self._queued:
                return
            self._queued.add(object_id)
        self._queue.put(object_id)

    def wait_idle(self, seconds: float) -> bool:
        """For tests: True once nothing is queued or being scanned."""
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            with self._lock:
                if not self._queued:
                    return True
            time.sleep(0.05)
        return False

    # --- the threads ---------------------------------------------------------
    def _retry_loop(self) -> None:
        while not self._stop.is_set():
            try:
                for object_id in self.distributor.objects_to_scan():
                    self.submit(object_id)
            except Exception as e:                       # never let the thread die
                log_event("scan.error", f"could not list the objects to scan: {e}", level=logging.ERROR)
            self._stop.wait(self.retry_seconds)

    def _work(self) -> None:
        while not self._stop.is_set():
            try:
                object_id = self._queue.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                self.scan_one(object_id)
            except Exception as e:                       # never let the thread die
                log_event("scan.error", f"scanning {object_id} failed: {e}", level=logging.ERROR,
                          object_id=object_id, exc_info=True)
            finally:
                with self._lock:
                    self._queued.discard(object_id)

    def scan_one(self, object_id: str) -> None:
        """Scan one object now and keep the verdict. If it cannot be scanned
        now (scanner or a chunk unreachable) it keeps no verdict, so the next
        retry round queues it again."""
        try:
            meta, chunks = self.distributor.stream_object(object_id, use_cache=True)
        except KeyError:
            return                                       # deleted meanwhile
        except RuntimeError as e:
            log_event("scan.deferred", f"{object_id}: cannot read it now ({e}); trying again later",
                      level=logging.WARNING, object_id=object_id)
            return
        sizes = [c.size for c in meta.chunks]
        started = time.monotonic()
        try:
            with chunks:
                answer = self.client.scan(chunks, None if None in sizes else sum(sizes), object_id, meta.name)
        except ValueError as e:
            self._keep(meta, {"status": "unscannable", "reason": str(e)})
            return
        except (requests.RequestException, RuntimeError) as e:
            log_event("scan.deferred", f"{object_id}: not scanned now ({type(e).__name__}: {e}); "
                      "trying again later", level=logging.WARNING, object_id=object_id)
            return
        self._keep(meta, {"status": answer["verdict"], "findings": answer.get("findings", []),
                          "rules": answer.get("rules", ""),
                          "scanned_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                          "duration_ms": round((time.monotonic() - started) * 1000, 1)})

    def _keep(self, meta, scan: dict) -> None:
        try:
            self.distributor.set_scan(meta.object_id, scan)
        except KeyError:
            return                                       # deleted while it was scanned
        status = scan["status"]
        rules = [f["rule"] for f in scan.get("findings", []) if f.get("type") == "malware"]
        kinds = sorted({f["kind"] for f in scan.get("findings", []) if f.get("type") == "secret"})
        fields = dict(object_id=meta.object_id, name=meta.name, client=meta.client_id, verdict=status,
                      bytes=meta.size, rules=rules, secret_kinds=kinds)
        if status == BLOCKED_FOR_ALL:
            security_event("scan.infected", f"'{meta.name}' ({meta.object_id}) of '{meta.client_id}' matched "
                           f"{', '.join(rules)}: quarantined, nobody may download it", level=logging.ERROR, **fields)
        elif status == OWNER_ONLY:
            security_event("scan.sensitive", f"'{meta.name}' ({meta.object_id}) of '{meta.client_id}' holds "
                           f"{', '.join(kinds)}: only its owner may download it", **fields)
        elif status == "unscannable":
            log_event("scan.unscannable", f"'{meta.name}' ({meta.object_id}): {scan.get('reason')}",
                      level=logging.WARNING, **fields)
        else:
            log_event("scan.clean", f"'{meta.name}' ({meta.object_id}): clean", **fields)


def download_refusal(meta, scan: dict, may_change: bool):
    """Why this download must be refused because of the object's scan, or None.
    may_change: the caller owns the object (or is an admin)."""
    status = scan.get("status")
    if status == BLOCKED_FOR_ALL:
        rules = ", ".join(f["rule"] for f in scan.get("findings", []) if f.get("type") == "malware")
        return f"Object '{meta.object_id}' is quarantined: the upload scanner found malware ({rules})"
    if status == OWNER_ONLY and not may_change:
        return (f"Object '{meta.object_id}' holds secrets (the upload scanner found them): "
                "only its owner may download it")
    return None
