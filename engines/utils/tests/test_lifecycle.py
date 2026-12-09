#!/usr/bin/python
# -*- coding: utf-8 -*-
"""Skeleton engine lifecycle regression tests.

These tests drive the real Flask routes with the test client, so they exercise
the shared ``PatrowlEngine`` admission/stop/clean/result code and the real
worker threads.  They do not need a network listener or an installed
``PatrowlEnginesUtils`` package.

Run with::

    python -m pytest engines/utils/tests/test_lifecycle.py -q
    # or directly
    python engines/utils/tests/test_lifecycle.py
"""

import importlib.util
import json
import os
import sys
import threading
import time

BASE_DIR = os.path.dirname(os.path.realpath(__file__))
# .../repo/engines/utils/tests -> .../repo
REPO_DIR = os.path.dirname(os.path.dirname(os.path.dirname(BASE_DIR)))
ENGINE_PATH = os.path.join(REPO_DIR, "skeleton", "engine-skeleton.py")

_module = {}


def get_engine_module():
    """Import the skeleton engine module once and reuse it."""
    if "mod" in _module:
        return _module["mod"]
    spec = importlib.util.spec_from_file_location("skeleton_engine_under_test",
                                                  ENGINE_PATH)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["skeleton_engine_under_test"] = mod
    spec.loader.exec_module(mod)
    _module["mod"] = mod
    return mod


def wait(cond, timeout=5.0, interval=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def _start(client, scan_id, value="example.com"):
    payload = {
        "scan_id": scan_id,
        "assets": [{"value": value, "datatype": "fqdn"}],
        "options": {},
    }
    return client.post(
        "/engines/skeleton/startscan",
        data=json.dumps(payload),
        content_type="application/json",
    ).get_json()


def _get(client, url):
    return client.get(url).get_json()


def _status(client, scan_id):
    return _get(client, "/engines/skeleton/status/{}".format(scan_id))


def test_concurrent_admission_is_capped():
    """20 concurrent starts with a cap of 5 accept exactly 5."""
    mod = get_engine_module()
    # Keep the worker busy so the accepted scans stay active.
    original = mod.get_report
    mod.get_report = lambda asset: (time.sleep(2.0), original(asset))[1]
    client = mod.app.test_client()
    _get(client, "/engines/skeleton/clean")

    accepted, refused = [], []
    lock = threading.Lock()
    barrier = threading.Barrier(20)

    def attempt(i):
        barrier.wait()
        res = _start(client, "admit-{}".format(i))
        with lock:
            (accepted if res.get("status") == "accepted" else refused).append(res)

    threads = [threading.Thread(target=attempt, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(accepted) == mod.engine.max_scans
    assert all(r.get("reason") or r.get("details", {}).get("reason")
               for r in refused)
    status = _get(client, "/engines/skeleton/status")
    assert status["nb_scans"] <= mod.engine.max_scans
    mod.get_report = original
    _get(client, "/engines/skeleton/clean")


def test_refused_request_leaves_no_placeholder_and_retry_succeeds():
    """A refused start must not occupy a slot; retrying the same id works."""
    mod = get_engine_module()
    client = mod.app.test_client()
    _get(client, "/engines/skeleton/clean")

    original = mod.get_report
    mod.get_report = lambda asset: (time.sleep(2.0), original(asset))[1]
    for i in range(mod.engine.max_scans):
        assert _start(client, "fill-{}".format(i)).get("status") == "accepted"

    refused = _start(client, "late-1")
    assert refused.get("status") != "accepted"
    assert refused.get("reason")

    # Free a slot, then retry with the *same* rejected id.
    assert _get(client, "/engines/skeleton/stop/fill-0").get("status") == "SUCCESS"
    retried = _start(client, "late-1")
    assert retried.get("status") == "accepted"

    mod.get_report = original
    _get(client, "/engines/skeleton/clean")


def test_stop_is_terminal():
    """A stopped scan never reverts to SCANNING on later status queries."""
    mod = get_engine_module()
    client = mod.app.test_client()
    _get(client, "/engines/skeleton/clean")

    original = mod.get_report
    mod.get_report = lambda asset: (time.sleep(2.0), original(asset))[1]
    assert _start(client, "stop-1").get("status") == "accepted"
    assert wait(lambda: _status(client, "stop-1")["status"] == "SCANNING")

    assert _get(client, "/engines/skeleton/stop/stop-1").get("status") == "SUCCESS"
    for _ in range(5):
        assert _status(client, "stop-1")["status"] == "STOPPED"
        time.sleep(0.05)

    # Slot is released for a new scan.
    status = _get(client, "/engines/skeleton/status")
    assert status["nb_scans"] == 0
    mod.get_report = original
    _get(client, "/engines/skeleton/clean")


def test_results_only_after_finish_and_release_slot():
    """Findings are unavailable while running, available once FINISHED."""
    mod = get_engine_module()
    client = mod.app.test_client()
    _get(client, "/engines/skeleton/clean")

    original = mod.get_report
    mod.get_report = lambda asset: (time.sleep(0.4), ["resolved"])[1]
    assert _start(client, "finish-1").get("status") == "accepted"

    early = _get(client, "/engines/skeleton/getfindings/finish-1")
    assert early.get("status") == "ERROR"

    assert wait(lambda: _status(client, "finish-1")["status"] == "FINISHED")
    done = _get(client, "/engines/skeleton/getfindings/finish-1")
    assert done.get("status") == "success"
    assert done.get("summary", {}).get("nb_issues") == 1

    # Taking results released the slot.
    assert _get(client, "/engines/skeleton/status")["nb_scans"] == 0
    mod.get_report = original
    _get(client, "/engines/skeleton/clean")


def test_unknown_ids_return_structured_errors():
    """Every entry point returns a structured error for unknown scan ids."""
    mod = get_engine_module()
    client = mod.app.test_client()
    for url in [
        "/engines/skeleton/status/unknown",
        "/engines/skeleton/stop/unknown",
        "/engines/skeleton/clean/unknown",
        "/engines/skeleton/getfindings/unknown",
        "/engines/skeleton/getreport/unknown",
    ]:
        payload = _get(client, url)
        assert str(payload.get("status", "")).upper() == "ERROR"
        assert payload.get("reason")


def test_clean_cycles_release_everything():
    """Repeated start/stop/clean cycles end with zero active scans."""
    mod = get_engine_module()
    client = mod.app.test_client()
    _get(client, "/engines/skeleton/clean")
    original = mod.get_report
    mod.get_report = lambda asset: (time.sleep(0.2), original(asset))[1]

    for rnd in range(5):
        ids = ["cycle-{}-{}".format(rnd, i) for i in range(mod.engine.max_scans)]
        for sid in ids:
            _start(client, sid)
        for sid in ids:
            _get(client, "/engines/skeleton/stop/{}".format(sid))
            _get(client, "/engines/skeleton/clean/{}".format(sid))

    assert _get(client, "/engines/skeleton/status")["nb_scans"] == 0
    mod.get_report = original
    _get(client, "/engines/skeleton/clean")


if __name__ == "__main__":
    failures = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print("PASS {}".format(name))
            except AssertionError as exc:
                failures += 1
                print("FAIL {} :: {}".format(name, exc))
    sys.exit(1 if failures else 0)
