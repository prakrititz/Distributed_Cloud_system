"""Upload scanning end to end: the real controller and workers (the test
cluster) and the real scanner (scanner/server.py) on a local port.

What a client sees:
- the upload answers at once, with the scan "pending"
- the verdict appears with the object soon after
- an infected object cannot be downloaded by anyone, not even its owner
- a sensitive one only by its owner (and admins), not by clients it was
  shared with
- with the scanner down, uploads and downloads go on, and the objects are
  scanned once it is back
- a client cannot change a verdict
"""
import sqlite3
import threading
import time

import pytest
import requests

pytest.importorskip("yara")

from controller.access import ClientSlots, KeyRing, RateLimiter      # noqa: E402
from controller.metadata_store import SqliteStore                    # noqa: E402
from controller.scanning import ScannerClient, Scanning              # noqa: E402
from tests.cluster import free_port                                  # noqa: E402
from tests.util import TIMEOUT                                       # noqa: E402

KEYS = {"alice": "alice-key-0001", "bob": "bob-key-00002", "admin": "admin-key-0003"}
EICAR = b"X5O!P%@AP[4\\PZX54(P^)7CC)7}$EICAR" + b"-STANDARD-ANTIVIRUS-TEST-FILE!$H+H*"
AWS_KEY_ID = b"AKIA" + b"Q7XK2MZ4WB9TRL3D"


def auth(who):
    return {"Authorization": f"Bearer {KEYS[who]}"}


@pytest.fixture(scope="module")
def scanner_url():
    from werkzeug.serving import make_server
    from scanner import server
    port = free_port()
    srv = make_server("127.0.0.1", port, server.app, threaded=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{port}"
    srv.shutdown()


def start_scanning(cluster, monkeypatch, url):
    scanning = Scanning(cluster.distributor, ScannerClient(url, 30), threads=2, retry_seconds=0.5)
    monkeypatch.setattr(cluster.app_module, "scanning", scanning)
    scanning.start()
    return scanning


@pytest.fixture
def store(cluster, monkeypatch, scanner_url):
    """The cluster with authentication on and uploads scanned."""
    app = cluster.app_module
    monkeypatch.setattr(app, "keyring", KeyRing(KEYS, ["admin"]))
    monkeypatch.setattr(app, "rate_limiter", RateLimiter(0, 1))
    monkeypatch.setattr(app, "client_slots", ClientSlots(8))
    scanning = start_scanning(cluster, monkeypatch, scanner_url)
    yield cluster
    scanning.stop()


def upload(cluster, who, data, name="f.txt"):
    r = requests.post(cluster.api + "/objects", params={"name": name}, data=data, headers=auth(who),
                      timeout=TIMEOUT)
    assert r.status_code == 201, r.text
    return r.json()


def metadata(cluster, object_id, who="admin"):
    return requests.get(f"{cluster.api}/objects/{object_id}/metadata", headers=auth(who), timeout=TIMEOUT).json()


def verdict(cluster, object_id, seconds=15):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        scan = metadata(cluster, object_id)["scan"]
        if scan["status"] != "pending":
            return scan
        time.sleep(0.1)
    raise AssertionError(f"{object_id} was not scanned within {seconds} s")


def download(cluster, object_id, who):
    return requests.get(f"{cluster.api}/objects/{object_id}", headers=auth(who), timeout=TIMEOUT)


def share(cluster, object_id, owner, readers):
    r = requests.put(f"{cluster.api}/objects/{object_id}/readers", json={"readers": readers},
                     headers=auth(owner), timeout=TIMEOUT)
    assert r.status_code == 200, r.text


class TestVerdicts:
    def test_the_upload_answers_at_once_with_the_scan_pending(self, store):
        meta = upload(store, "alice", b"hello")
        assert meta["scan"] == {"status": "pending"}

    def test_a_clean_file(self, store):
        meta = upload(store, "alice", b"quarterly numbers\n" * 100000)       # 1.8 MB: two chunks
        scan = verdict(store, meta["object_id"])
        assert scan["status"] == "clean" and scan["findings"] == []
        assert len(scan["rules"]) == 12 and scan["scanned_at"].endswith("Z")
        assert download(store, meta["object_id"], "alice").status_code == 200

    def test_an_infected_file_is_quarantined_for_everyone(self, store):
        meta = upload(store, "alice", b"readme\n" + EICAR, name="eicar.com")
        share(store, meta["object_id"], "alice", ["bob"])
        scan = verdict(store, meta["object_id"])
        assert scan["status"] == "infected"
        assert [f["rule"] for f in scan["findings"]] == ["EICAR_Test_File"]
        for who in ("alice", "bob", "admin"):
            r = download(store, meta["object_id"], who)
            assert r.status_code == 403, who
            assert "quarantined" in r.json()["error"] and "EICAR_Test_File" in r.json()["error"]
        # it is still there, and its owner may delete it
        r = requests.delete(f"{store.api}/objects/{meta['object_id']}", headers=auth("alice"), timeout=TIMEOUT)
        assert r.status_code == 204

    def test_a_file_with_secrets_is_for_its_owner_only(self, store):
        meta = upload(store, "alice", b"aws_access_key_id = " + AWS_KEY_ID + b"\n", name="credentials")
        share(store, meta["object_id"], "alice", ["bob"])
        scan = verdict(store, meta["object_id"])
        assert scan["status"] == "sensitive"
        assert scan["findings"][0]["kind"] == "aws_access_key_id"
        assert AWS_KEY_ID.decode() not in str(scan)
        assert download(store, meta["object_id"], "alice").content.endswith(AWS_KEY_ID + b"\n")
        assert download(store, meta["object_id"], "admin").status_code == 200
        r = download(store, meta["object_id"], "bob")
        assert r.status_code == 403 and "only its owner" in r.json()["error"]

    def test_the_list_shows_each_verdict(self, store):
        meta = upload(store, "alice", EICAR, name="bad.com")
        verdict(store, meta["object_id"])
        listed = requests.get(store.api + "/objects", headers=auth("alice"), timeout=TIMEOUT).json()
        assert {o["object_id"]: o["scan"] for o in listed}[meta["object_id"]] == "infected"

    def test_a_client_cannot_change_the_verdict(self, store):
        meta = upload(store, "alice", EICAR)
        verdict(store, meta["object_id"])
        r = requests.patch(f"{store.api}/objects/{meta['object_id']}/metadata", json={"scan": "clean"},
                           headers=auth("alice"), timeout=TIMEOUT)
        assert r.status_code == 200
        after = metadata(store, meta["object_id"])
        assert after["custom"] == {"scan": "clean"} and after["scan"]["status"] == "infected"
        assert download(store, meta["object_id"], "alice").status_code == 403


class TestWhenTheScannerIsDown:
    def test_uploads_and_downloads_go_on_and_are_scanned_later(self, cluster, monkeypatch, scanner_url):
        down = start_scanning(cluster, monkeypatch, f"http://127.0.0.1:{free_port()}")   # nothing listens
        r = requests.post(cluster.api + "/objects", params={"name": "e.com"}, data=EICAR, timeout=TIMEOUT)
        object_id = r.json()["object_id"]
        time.sleep(1.5)                                             # a few tries, all failing
        assert requests.get(f"{cluster.api}/objects/{object_id}/metadata",
                            timeout=TIMEOUT).json()["scan"] == {"status": "pending"}
        assert requests.get(f"{cluster.api}/objects/{object_id}", timeout=TIMEOUT).content == EICAR
        down.stop()
        back = start_scanning(cluster, monkeypatch, scanner_url)  # the scanner is back
        try:
            deadline = time.monotonic() + 15
            while cluster.distributor.get_object(object_id).scan.get("status") != "infected":
                assert time.monotonic() < deadline, "not scanned after the scanner came back"
                time.sleep(0.1)
            assert requests.get(f"{cluster.api}/objects/{object_id}", timeout=TIMEOUT).status_code == 403
        finally:
            back.stop()

    def test_without_a_scanner_the_scan_is_off(self, cluster):
        r = requests.post(cluster.api + "/objects", params={"name": "a.txt"}, data=b"x", timeout=TIMEOUT)
        assert r.json()["scan"] == {"status": "off"}


class TestScanOne:
    def test_an_object_deleted_meanwhile_is_skipped(self, cluster, scanner_url):
        scanning = Scanning(cluster.distributor, ScannerClient(scanner_url, 30))
        scanning.scan_one("no-such-object")                          # no error

    def test_a_file_too_large_to_scan_is_kept_and_downloadable(self, cluster, monkeypatch, scanner_url):
        from scanner import server
        monkeypatch.setattr(server, "MAX_BYTES", 10)
        r = requests.post(cluster.api + "/objects", params={"name": "big.bin"}, data=b"x" * 100, timeout=TIMEOUT)
        object_id = r.json()["object_id"]
        Scanning(cluster.distributor, ScannerClient(scanner_url, 30)).scan_one(object_id)
        scan = cluster.distributor.get_object(object_id).scan
        assert scan["status"] == "unscannable" and "Too large" in scan["reason"]
        assert requests.get(f"{cluster.api}/objects/{object_id}", timeout=TIMEOUT).status_code == 200

    def test_objects_without_a_verdict_are_found_oldest_first(self, cluster):
        ids = []
        for name in ("a", "b"):
            r = requests.post(cluster.api + "/objects", params={"name": name}, data=b"x", timeout=TIMEOUT)
            ids.append(r.json()["object_id"])
        cluster.distributor.set_scan(ids[0], {"status": "clean"})
        assert cluster.distributor.objects_to_scan() == [ids[1]]


def test_a_database_from_before_scanning_gets_the_column(tmp_path):
    path = str(tmp_path / "metadata.db")
    old = sqlite3.connect(path)
    old.executescript("""
        CREATE TABLE info (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO info VALUES ('version', '1');
        CREATE TABLE objects (object_id TEXT PRIMARY KEY, name TEXT NOT NULL, size INTEGER NOT NULL,
            checksum TEXT NOT NULL, content_type TEXT NOT NULL, created_at TEXT NOT NULL,
            modified_at TEXT NOT NULL, source_path TEXT NOT NULL DEFAULT '', client_id TEXT NOT NULL DEFAULT '',
            custom TEXT NOT NULL DEFAULT '{}', readers TEXT NOT NULL DEFAULT '[]');
        INSERT INTO objects (object_id, name, size, checksum, content_type, created_at, modified_at)
            VALUES ('o1', 'a.txt', 1, 'c', 'text/plain', 't', 't');
    """)
    old.close()
    store = SqliteStore(path)
    try:
        (obj,) = store.load()
        assert obj["scan"] == {}                    # not scanned yet: queued when the controller starts
    finally:
        store.close()
