#!/usr/bin/python3
# -*- coding: utf-8 -*-
"""Shared PatrOwl engine lifecycle helpers.

This module owns the scan lifecycle for every engine built on top of the
``PatrowlEngine`` class: admission (startscan), status reporting, stopping,
cleaning and result collection.

The lifecycle is intentionally convergent:

* admission and quota accounting are serialized by one re-entrant lock, so the
  number of *active* scans can never exceed ``max_scans`` under concurrency;
* every state transition is guarded, terminal states (``STOPPED``/``FINISHED``)
  can never be revived into ``SCANNING`` by a late thread or a status query;
* an active scan is one that still holds a quota slot: ``STARTED``,
  ``SCANNING`` and ``FINISHED`` until its results have been collected.  A
  stopped scan releases its slot immediately; cleaning removes it entirely;
* every public entry point returns a structured JSON payload, including when
  the engine is not ready or the scan id is unknown.
"""

import datetime
import json
import os
import sys
import threading
import time
import optparse
import urllib

from flask import redirect, send_from_directory, url_for

try:  # Flat import works when engines/utils is on sys.path (legacy layout).
    from PatrowlEngineExceptions import PatrowlEngineExceptions
except ImportError:  # pragma: no cover - package import fallback
    from .PatrowlEngineExceptions import PatrowlEngineExceptions

DEFAULT_APP_HOST = "127.0.0.1"
DEFAULT_APP_PORT = 5000
DEFAULT_APP_DEBUG = False
DEFAULT_APP_MAXSCANS = 25

# Statuses that still hold a quota slot.
ACTIVE_SCAN_STATUSES = frozenset(("STARTED", "SCANNING", "FINISHED"))
# Terminal statuses that can never go back to SCANNING.
TERMINAL_SCAN_STATUSES = frozenset(("STOPPED", "CLEANED"))
READY_STATUSES = frozenset(("READY", "BUSY"))


def _json_serial(obj):
    """
    JSON serializer for objects not serializable by default json code.

    Used for datetime serialization when the results are written in file.
    """
    if isinstance(obj, datetime.datetime) or isinstance(obj, datetime.date):
        return obj.isoformat()
    raise TypeError("Type not serializable")


def _thread_is_alive(thread):
    """Return True when the (possibly legacy) thread object is still running."""
    for attr in ("is_alive", "isAlive"):
        try:
            method = getattr(thread, attr)
        except AttributeError:
            continue
        try:
            return bool(method())
        except Exception:  # pragma: no cover - defensive
            return False
    return False


def _json(payload):
    """Return a JSON-serialisable payload.

    Returning a plain dict keeps every lifecycle helper callable outside a
    Flask request context (unit tests, direct calls) while Flask still serialises
    dicts returned from views.
    """
    return payload


class PatrowlEngine:
    def __init__(
        self, app, base_dir, name, max_scans=DEFAULT_APP_MAXSCANS, version=None
    ):
        self.app = app
        self.base_dir = str(base_dir)
        self.name = name
        self.version = version if version is not None else 0
        self.description = ""
        self.allowed_asset_types = []
        self.options = {}
        self.scans = {}
        self.scanner = {}
        self.max_scans = int(max_scans)
        self.status = "INIT"
        # One lock serializes admission, transitions, quota accounting and
        # iteration over ``self.scans``.  Re-entrant so helpers can call each
        # other without deadlocking.
        self._lock = threading.RLock()

    def __str__(self):
        return "%s - %s" % (self.name, self.version)

    def __to_dict(self):
        with self._lock:
            active = self._active_scan_count_locked()
            return {
                "name": self.name,
                "description": self.description,
                "version": self.version,
                "status": self.status,
                "allowed_asset_types": self.allowed_asset_types,
                "max_scans": self.max_scans,
                "nb_scans": active,
            }

    # ------------------------------------------------------------------
    # Lifecycle internals (all called while holding ``self._lock``)
    # ------------------------------------------------------------------
    @staticmethod
    def _scan_is_active(scan):
        return (
            scan.get("status") in ACTIVE_SCAN_STATUSES
            and not scan.get("_released", False)
        )

    def _active_scan_count_locked(self):
        return sum(1 for scan in self.scans.values() if self._scan_is_active(scan))

    def _scanner_state_locked(self):
        """Return READY/BUSY when the scanner can accept work, ERROR otherwise."""
        scanner = self.scanner if isinstance(self.scanner, dict) else {}
        scanner_status = scanner.get("status")
        if scanner_status in ("ERROR", "INIT", "NOT_READY"):
            return "ERROR"
        if scanner_status in READY_STATUSES:
            return "READY"
        if self.status in READY_STATUSES:
            return "READY"
        if self.status == "ERROR":
            return "ERROR"
        # "INIT" (no configuration loaded yet) means the engine is not ready.
        return "ERROR"

    def _scanner_not_ready_locked(self):
        return self._scanner_state_locked() != "READY"

    def scanner_ready(self):
        """True when the engine has a usable configuration."""
        with self._lock:
            return not self._scanner_not_ready_locked()

    def _sync_scanner_status_locked(self, engine_status):
        """Keep the legacy ``engine.scanner['status']`` mirror in sync."""
        if not isinstance(self.scanner, dict):
            return
        if self.scanner.get("status") in READY_STATUSES:
            self.scanner["status"] = "BUSY" if engine_status == "BUSY" else "READY"

    def _refresh_scan_locked(self, scan):
        """Recompute a scan status from its worker threads, terminal-safe.

        A scan in a terminal state is never modified: this is the guard that
        fixes "stop then the status query turns it back into SCANNING".
        """
        status = scan.get("status")
        if status in TERMINAL_SCAN_STATUSES:
            return status

        threads = scan.get("threads") or []
        started = scan.get("_started", False) or bool(threads)
        pending = scan.get("_pending", 0)

        if not started and pending <= 0:
            # Admitted, but no worker attached yet: keep it as-is.
            return status

        any_alive = False
        for thread in list(threads):
            if _thread_is_alive(thread):
                any_alive = True
                break

        if pending > 0 or any_alive:
            if status in ("STARTED", "SCANNING"):
                scan["status"] = "SCANNING"
            return scan["status"]

        # All workers have exited.  A terminal status is preserved, otherwise
        # the scan reached its natural end.
        if status in ("STARTED", "SCANNING"):
            scan["status"] = "FINISHED"
            if scan.get("finished_at") is None:
                scan["finished_at"] = int(time.time() * 1000)
        return scan["status"]

    def _complete_scan_locked(self, scan_id, thread):
        scan = self.scans.get(scan_id)
        if scan is None or scan.get("status") in TERMINAL_SCAN_STATUSES:
            return
        if thread is not None:
            try:
                scan["threads"].remove(thread)
            except ValueError:
                pass
        scan["_pending"] = max(0, scan.get("_pending", 0) - 1)
        if scan["_pending"] > 0:
            return
        remaining = [t for t in (scan.get("threads") or []) if _thread_is_alive(t)]
        if remaining:
            return
        if scan.get("status") in ("STARTED", "SCANNING"):
            scan["status"] = "FINISHED"
            if scan.get("finished_at") is None:
                scan["finished_at"] = int(time.time() * 1000)

    # ------------------------------------------------------------------
    # Public lifecycle API
    # ------------------------------------------------------------------
    def admit_scan(self, scan_id, assets, options, findings=None):
        """Atomically reserve a quota slot for ``scan_id``.

        Returns ``(True, scan)`` when admitted, ``(False, payload)`` otherwise.
        A refused request never leaves a placeholder behind.
        """
        scan_id = str(scan_id)
        with self._lock:
            if self._scanner_not_ready_locked():
                return (
                    False,
                    {
                        "status": "error",
                        "reason": "Scan refused: scanner not ready (status={})".format(
                            self._scanner_state_locked()
                        ),
                    },
                )
            if scan_id in self.scans:
                return (
                    False,
                    {
                        "status": "error",
                        "reason": "Scan refused: scan '{}' already launched".format(
                            scan_id
                        ),
                    },
                )
            if self._active_scan_count_locked() >= self.max_scans:
                return (
                    False,
                    {
                        "status": "error",
                        "reason": (
                            "Scan refused: max concurrent active scans "
                            "reached ({})".format(self.max_scans)
                        ),
                    },
                )

            scan = {
                "assets": assets,
                "threads": [],
                "options": options,
                "scan_id": scan_id,
                "status": "STARTED",
                "started_at": int(time.time() * 1000),
                "finished_at": None,
                "findings": {} if findings is None else findings,
                "_cancel": threading.Event(),
                "_pending": 0,
                "_started": False,
                "_released": False,
            }
            self.scans[scan_id] = scan
            return True, scan

    def spawn_scan_thread(self, scan_id, target, args=(), kwargs=None, daemon=True):
        """Attach and start a worker thread for an already admitted scan."""
        scan_id = str(scan_id)
        kwargs = kwargs or {}
        with self._lock:
            scan = self.scans.get(scan_id)
            if scan is None or scan.get("status") in TERMINAL_SCAN_STATUSES:
                return None
            scan["_started"] = True
            scan["_pending"] = scan.get("_pending", 0) + 1
            holder = {}

            def runner():
                try:
                    target(*args, **kwargs)
                except Exception:  # pragma: no cover - worker errors are logged
                    sys.stderr.write(
                        "scan worker for '{}' raised:\n".format(scan_id)
                    )
                    import traceback

                    traceback.print_exc()
                finally:
                    self._complete_scan_locked(scan_id, holder.get("thread"))

            thread = threading.Thread(target=runner, daemon=daemon)
            holder["thread"] = thread
            scan["threads"].append(thread)
            thread.start()
            return thread

    def is_scan_cancelled(self, scan_id):
        """Cooperative cancellation flag, True for stopped/cleaned scans."""
        with self._lock:
            scan = self.scans.get(str(scan_id))
            if scan is None:
                return True
            if scan.get("status") in TERMINAL_SCAN_STATUSES:
                return True
            event = scan.get("_cancel")
            return bool(event is not None and event.is_set())

    def getstatus_scan(self, scan_id):
        with self._lock:
            scan = self.scans.get(str(scan_id))
            if scan is None:
                return _json(
                    {
                        "status": "ERROR",
                        "page": "status",
                        "scan_id": str(scan_id),
                        "reason": "scan_id '{}' not found".format(scan_id),
                    }
                )
            status = self._refresh_scan_locked(scan)
            return _json(
                {
                    "status": status,
                    "page": "status",
                    "scan_id": str(scan_id),
                    "started_at": scan.get("started_at"),
                    "finished_at": scan.get("finished_at"),
                }
            )

    def status_scan(self, scan_id):
        """Plain-dict variant used by engines that inspect the status value."""
        with self._lock:
            scan = self.scans.get(str(scan_id))
            if scan is None:
                return {
                    "status": "ERROR",
                    "scan_id": str(scan_id),
                    "reason": "scan_id '{}' not found".format(scan_id),
                }
            return {
                "status": self._refresh_scan_locked(scan),
                "scan_id": str(scan_id),
                "started_at": scan.get("started_at"),
                "finished_at": scan.get("finished_at"),
            }

    def getstatus(self):
        res = {"page": "status"}
        with self._lock:
            # Status refreshes are done under the lock so a status query can
            # never race a stop/clean into a "back to SCANNING" write.
            scans = []
            active = 0
            for scan_id in list(self.scans.keys()):
                scan = self.scans[scan_id]
                status = self._refresh_scan_locked(scan)
                if self._scan_is_active(scan):
                    active += 1
                    scans.append(
                        {
                            scan_id: {
                                "status": status,
                                "started_at": scan.get("started_at"),
                                "assets": scan.get("assets"),
                            }
                        }
                    )

            scanner_state = self._scanner_state_locked()
            if scanner_state == "ERROR":
                engine_status = "ERROR"
                reason = "scanner not ready"
                self.status = "ERROR"
            else:
                engine_status = "BUSY" if active >= self.max_scans else "READY"
                reason = None
                self.status = engine_status
                self._sync_scanner_status_locked(engine_status)

            res.update({"nb_scans": active, "status": engine_status, "scans": scans})
            if reason:
                res["reason"] = reason
        return _json(res)

    def get_status(self):
        """Alias used by some engine implementations."""
        return self.getstatus()

    def _engine_is_busy(self):
        with self._lock:
            return self._active_scan_count_locked() >= self.max_scans

    def stop_scan(self, scan_id=None):
        """Stop one scan (or every scan when ``scan_id`` is None).

        A running scan becomes ``STOPPED`` and releases its slot immediately.
        A naturally finished scan keeps its ``FINISHED`` status for result
        retrieval but is marked released so it no longer holds a slot.
        Repeating the call is idempotent, and a stopped scan can never be
        revived to ``SCANNING`` afterwards.
        """
        if scan_id is None:
            return self._stop_all_scans()

        scan_id = str(scan_id)
        with self._lock:
            scan = self.scans.get(scan_id)
            if scan is None:
                return _json(
                    {
                        "status": "ERROR",
                        "page": "stop",
                        "scan_id": scan_id,
                        "reason": "scan_id '{}' not found".format(scan_id),
                    }
                )

            status = self._refresh_scan_locked(scan)
            if status == "STOPPED":
                # Idempotent stop: same deterministic answer every time.
                return _json(
                    {"status": "SUCCESS", "page": "stop", "scan_id": scan_id,
                     "details": {"status": "STOPPED"}}
                )
            if status == "CLEANED":
                return _json(
                    {
                        "status": "ERROR",
                        "page": "stop",
                        "scan_id": scan_id,
                        "reason": "scan '{}' is not running (status=CLEANED)".format(
                            scan_id
                        ),
                    }
                )

            if status == "FINISHED":
                # Already ended naturally: keep the finished status (results
                # stay retrievable) but release the quota slot.
                scan["_released"] = True
                if scan.get("finished_at") is None:
                    scan["finished_at"] = int(time.time() * 1000)
                return _json(
                    {"status": "SUCCESS", "page": "stop", "scan_id": scan_id,
                     "details": {"status": "FINISHED", "released": True}}
                )

            # STARTED / SCANNING -> terminal STOPPED.
            scan["status"] = "STOPPED"
            scan["_released"] = True
            scan["finished_at"] = int(time.time() * 1000)
            event = scan.get("_cancel")
            if event is not None:
                event.set()
            return _json(
                {"status": "SUCCESS", "page": "stop", "scan_id": scan_id,
                 "details": {"status": "STOPPED"}}
            )

    def _stop_all_scans(self):
        res = {"page": "stopscans", "status": "SUCCESS"}
        stopped = []
        with self._lock:
            for scan_id, scan in list(self.scans.items()):
                status = self._refresh_scan_locked(scan)
                if status in TERMINAL_SCAN_STATUSES:
                    continue
                if status == "FINISHED":
                    scan["_released"] = True
                    stopped.append(scan_id)
                    continue
                scan["status"] = "STOPPED"
                scan["_released"] = True
                scan["finished_at"] = int(time.time() * 1000)
                event = scan.get("_cancel")
                if event is not None:
                    event.set()
                stopped.append(scan_id)
            res.update({"stopped": stopped, "nb_scans": self._active_scan_count_locked()})
        return _json(res)

    def stop(self):
        return self._stop_all_scans()

    def clean_scan(self, scan_id):
        """Remove a scan and release its slot.  Idempotence is per scan id."""
        scan_id = str(scan_id)
        with self._lock:
            scan = self.scans.get(scan_id)
            if scan is None:
                return _json(
                    {
                        "status": "ERROR",
                        "page": "clean_scan",
                        "scan_id": scan_id,
                        "reason": "scan_id '{}' not found".format(scan_id),
                    }
                )
            scan["status"] = "CLEANED"
            scan["_released"] = True
            event = scan.get("_cancel")
            if event is not None:
                event.set()
            self.scans.pop(scan_id, None)
            return _json({"status": "removed", "page": "clean_scan", "scan_id": scan_id})

    def clean(self):
        res = {"page": "clean", "status": "SUCCESS"}
        with self._lock:
            for scan in self.scans.values():
                scan["status"] = "CLEANED"
                scan["_released"] = True
                event = scan.get("_cancel")
                if event is not None:
                    event.set()
            self.scans.clear()
            self._loadconfig()
            res.update({"nb_scans": 0})
        return _json(res)

    def init_scan(self, params):
        """Legacy admission entry point (no worker is spawned here)."""
        res = {"page": "startscan", "status": "INIT"}

        try:
            data = json.loads(params)
        except Exception:
            res.update({"status": "error", "reason": "arg error, invalid JSON payload"})
            return res
        if not isinstance(data, dict):
            res.update({"status": "error", "reason": "arg error, invalid JSON payload"})
            return res

        if "scan_id" not in data or "assets" not in data:
            res.update(
                {
                    "status": "error",
                    "reason": "arg error, something is missing ('assets' or 'scan_id')",
                }
            )
            return res

        scan_id = str(data["scan_id"])
        accepted, payload = self.admit_scan(
            scan_id, data["assets"], data.get("options") or {}
        )
        if not accepted:
            res.update(payload)
            res["details"] = {"scan_id": scan_id}
            return res

        res.update({"status": "INIT", "details": {"scan_id": scan_id}})
        return res

    def _parse_results(self, scan_id):
        with self._lock:
            scan = self.scans.get(str(scan_id))
            if scan is None:
                return [], {}, "scan_id '{}' not found".format(scan_id)

            issues = []
            summary = {}
            nb_vulns = {"info": 0, "low": 0, "medium": 0, "high": 0}
            findings = scan.get("findings") or []
            for issue in findings:
                try:
                    issues.append(issue._PatrowlEngineFinding__to_dict())
                except AttributeError:
                    issues.append(issue)
                severity = getattr(issue, "severity", "info")
                nb_vulns[severity] = nb_vulns.get(severity, 0) + 1

            summary = {
                "nb_issues": len(issues),
                "nb_info": nb_vulns["info"],
                "nb_low": nb_vulns["low"],
                "nb_medium": nb_vulns["medium"],
                "nb_high": nb_vulns["high"],
                "engine_name": self.name,
                "engine_version": self.version,
            }
            return issues, summary, None

    def fetch_scan_results(self, scan_id, parser=None):
        """Collect results from a FINISHED scan, persist them and free the slot.

        Returns ``(True, payload)`` on success, ``(False, payload)`` with a
        structured error otherwise.  The scan is removed from the active list
        atomically, so concurrent readers see a single terminal transition.
        """
        scan_id = str(scan_id)
        with self._lock:
            scan = self.scans.get(scan_id)
            if scan is None:
                return (
                    False,
                    {
                        "status": "ERROR",
                        "page": "getfindings",
                        "scan_id": scan_id,
                        "reason": "scan_id '{}' not found".format(scan_id),
                    },
                )

            status = self._refresh_scan_locked(scan)
            if status != "FINISHED":
                return (
                    False,
                    {
                        "status": "ERROR",
                        "page": "getfindings",
                        "scan_id": scan_id,
                        "reason": "scan_id '{}' not finished (status={})".format(
                            scan_id, status
                        ),
                    },
                )

            try:
                if parser is None:
                    issues, summary, error = self._parse_results(scan_id)
                else:
                    issues, summary, error = parser(scan_id)
            except Exception as exc:  # never leak an uncaught exception
                return (
                    False,
                    {
                        "status": "ERROR",
                        "page": "getfindings",
                        "scan_id": scan_id,
                        "reason": "result parsing failed: {}".format(exc),
                    },
                )
            if error:
                return (
                    False,
                    {
                        "status": "ERROR",
                        "page": "getfindings",
                        "scan_id": scan_id,
                        "reason": error,
                    },
                )

            if scan.get("finished_at") is None:
                scan["finished_at"] = int(time.time() * 1000)
            scan_meta = {
                "scan_id": scan_id,
                "assets": scan.get("assets"),
                "options": scan.get("options"),
                "status": status,
                "started_at": scan.get("started_at"),
                "finished_at": scan.get("finished_at"),
            }

            results_dir = os.path.join(self.base_dir, "results")
            try:
                if not os.path.exists(results_dir):
                    os.makedirs(results_dir)
                report_path = os.path.join(
                    results_dir, "{}_{}.json".format(self.name, scan_id)
                )
                with open(report_path, "w") as report_file:
                    json.dump(
                        {"scan": scan_meta, "summary": summary, "issues": issues},
                        report_file,
                        default=_json_serial,
                    )
            except Exception as exc:  # pragma: no cover - defensive
                return (
                    False,
                    {
                        "status": "ERROR",
                        "page": "getfindings",
                        "scan_id": scan_id,
                        "reason": "cannot persist results: {}".format(exc),
                    },
                )

            # Results taken: free the slot and drop the active entry.
            self.scans.pop(scan_id, None)
            return (
                True,
                {
                    "status": "success",
                    "page": "getfindings",
                    "scan_id": scan_id,
                    "scan": scan_meta,
                    "summary": summary,
                    "issues": issues,
                },
            )

    def getfindings(self, scan_id):
        ok, payload = self.fetch_scan_results(scan_id)
        return _json(payload)

    def getreport(self, scan_id):
        scan_id = str(scan_id)
        filepath = os.path.join(
            self.base_dir, "results", "{}_{}.json".format(self.name, scan_id)
        )
        if not os.path.exists(filepath):
            return _json(
                {
                    "status": "ERROR",
                    "page": "getreport",
                    "scan_id": scan_id,
                    "reason": "report file for scan_id '{}' not found".format(scan_id),
                }
            )
        return send_from_directory(
            os.path.join(self.base_dir, "results"),
            "{}_{}.json".format(self.name, scan_id),
        )

    def liveness(self):
        return _json({"page": "liveness", "status": "SUCCESS"})

    def readiness(self):
        with self._lock:
            state = self._scanner_state_locked()
        if state == "ERROR":
            return _json({"page": "readiness", "status": "ERROR", "reason": "scanner not ready"})
        return _json({"page": "readiness", "status": "READY"})

    def test(self):
        res = "<h2>Test Page (DEBUG):</h2>"
        for rule in self.app.url_map.iter_rules():
            options = {}
            for arg in rule.arguments:
                options[arg] = "[{0}]".format(arg)

            methods = ",".join(rule.methods)
            url = url_for(rule.endpoint, **options)
            res += urllib.request.url2pathname(
                "{0:50s} {1:20s} <a href='{2}'>{2}</a><br/>".format(
                    rule.endpoint, methods, url
                )
            )
        return res

    def info(self):
        self.getstatus()
        return _json({"page": "info", "engine_config": self.__to_dict()})

    def _loadconfig(self):
        conf_file = os.path.join(self.base_dir, self.name + ".json")
        if os.path.exists(conf_file):
            with open(conf_file) as conf_handle:
                engine_config = json.load(conf_handle)
            self.version = engine_config.get("version", self.version)
            self.description = engine_config.get("description", "")
            self.options = engine_config.get("options", {})
            self.allowed_asset_types = engine_config.get("allowed_asset_types", [])
            self.status = "READY"
            if isinstance(self.scanner, dict) and self.scanner.get("status") in READY_STATUSES:
                self.scanner["status"] = "READY"
        else:
            self.status = "ERROR"
            return {"status": "ERROR", "reason": "config file not found"}

    def reloadconfig(self):
        res = {"page": "reloadconfig"}
        with self._lock:
            state = self._loadconfig()
            if state:
                res.update(state)
            res.update({"config": {"status": self.status}})
        return _json(res)

    def had_options(self, options):
        opts = []
        if isinstance(options, str):
            opts.append(options)
        elif isinstance(options, list):
            opts = options

        for o in opts:
            if o not in self.options or self.options[o] is None:
                return False

        return True

    def run_app(
        self,
        app_debug=DEFAULT_APP_DEBUG,
        app_host=DEFAULT_APP_HOST,
        app_port=DEFAULT_APP_PORT,
    ):
        if not os.path.exists(self.base_dir + "/results"):
            os.makedirs(self.base_dir + "/results")

        self._loadconfig()
        parser = optparse.OptionParser()
        parser.add_option(
            "-H",
            "--host",
            help="Hostname of the Patrowl Engine [default %s]" % DEFAULT_APP_HOST,
            default=app_host,
        )
        parser.add_option(
            "-P",
            "--port",
            help="Port for the Patrowl Engine [default %s]" % DEFAULT_APP_PORT,
            default=app_port,
        )
        parser.add_option(
            "-d", "--debug", action="store_true", dest="debug",
            help=optparse.SUPPRESS_HELP,
        )
        options, _ = parser.parse_args()
        self.app.run(
            debug=options.debug,
            host=options.host,
            port=int(options.port),
            threaded=True,
        )

    def page_not_found(self):
        return _json({"page": "not found"})

    def default(self):
        return redirect(url_for("index"))

    def index(self):
        return _json({"page": "index"})


class PatrowlEngineFinding:
    def __init__(
        self,
        issue_id,
        type,
        title,
        description,
        solution,
        severity,
        confidence,
        raw,
        target_addrs,
        target_proto="",
        meta_links=[],
        meta_tags=[],
        meta_vuln_refs=[],
        meta_risk=[],
        timestamp=None,
    ):
        self.issue_id = issue_id
        self.type = type
        self.title = title
        self.description = description
        self.solution = solution
        self.severity = severity
        self.confidence = confidence
        self.raw = raw
        self.target_addrs = target_addrs
        self.target_proto = target_proto
        self.meta_links = meta_links
        self.meta_tags = meta_tags
        self.meta_vuln_refs = meta_vuln_refs
        self.meta_risk = meta_risk
        if timestamp:
            self.timestamp = timestamp
        else:
            self.timestamp = int(time.time() * 1000)

    def __to_dict(self):
        return {
            "issue_id": self.issue_id,
            "type": self.type,
            "title": self.title,
            "description": self.description,
            "solution": self.solution,
            "severity": self.severity,
            "confidence": self.confidence,
            "target": {"addr": self.target_addrs, "protocol": self.target_proto},
            "metadata": {
                "tags": self.meta_tags,
                "links": self.meta_links,
                "vuln_refs": self.meta_vuln_refs,
                "meta_risk": self.meta_risk,
            },
            "raw": self.raw,
            "timestamp": self.timestamp,
        }


class PatrowlEngineScan:
    def __init__(self, assets, options, scan_id):
        self.assets = assets
        self.options = options
        self.scan_id = scan_id
        self.threads = []
        self.status = "STARTED"
        self.started_at = int(time.time() * 1000)
        self.findings = []

    def __to_dict(self):
        return {
            "assets": self.assets,
            "options": self.options,
            "scan_id": self.scan_id,
            "status": self.status,
        }

    def add_issue(self, issue):
        self.findings.append(issue)

    def had_options(self, options):
        opts = []
        if isinstance(options, str):
            opts.append(options)
        elif isinstance(options, list):
            opts = options

        for o in opts:
            if o not in self.options or self.options[o] is None:
                return False

        return True
