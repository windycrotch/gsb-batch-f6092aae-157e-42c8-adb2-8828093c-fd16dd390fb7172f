# -*- coding: utf-8 -*-
"""Skeleton PatrOwl engine application.

The scan lifecycle (admission, status, stop, clean, result collection) is
delegated to the shared :class:`PatrowlEngine` implementation so that the
concurrency, quota and terminal-state guarantees are enforced in one place.
"""

import json
import os
import sys
import time

from flask import Flask, jsonify, request

APP_BASE_DIR = os.path.dirname(os.path.realpath(__file__))

# The shared framework lives in ``engines/utils`` inside this repository and is
# also published as ``PatrowlEnginesUtils``.  Prefer the vendored copy so the
# engine always runs the implementation that ships with this checkout; fall
# back to the installed package for the standalone (Docker) layout.
_UTILS_DIR = os.path.join(APP_BASE_DIR, "..", "engines", "utils")
if os.path.isdir(_UTILS_DIR):
    if _UTILS_DIR not in sys.path:
        sys.path.insert(0, _UTILS_DIR)
    from PatrowlEngine import _json_serial  # noqa: F401
    from PatrowlEngine import PatrowlEngine
    from PatrowlEngineExceptions import PatrowlEngineExceptions
else:  # pragma: no cover - standalone package deployment
    from PatrowlEnginesUtils.PatrowlEngine import _json_serial  # noqa: F401
    from PatrowlEnginesUtils.PatrowlEngine import PatrowlEngine
    from PatrowlEnginesUtils.PatrowlEngineExceptions import PatrowlEngineExceptions

app = Flask(__name__)
APP_DEBUG = False
APP_HOST = "0.0.0.0"
APP_PORT = 5016
APP_MAXSCANS = int(os.environ.get("APP_MAXSCANS", 5))
APP_ENGINE_NAME = "skeleton"

engine = PatrowlEngine(
    app=app, base_dir=APP_BASE_DIR, name=APP_ENGINE_NAME, max_scans=APP_MAXSCANS
)

this = sys.modules[__name__]
this.keys = []


@app.errorhandler(404)
def page_not_found(e):
    """Page not found."""
    return engine.page_not_found()


@app.errorhandler(PatrowlEngineExceptions)
def handle_invalid_usage(error):
    """Invalid request usage."""
    response = jsonify(error.to_dict())
    response.status_code = 404
    return response


@app.route("/")
def default():
    """Route by default."""
    return engine.default()


@app.route("/engines/skeleton/")
def index():
    """Return index page."""
    return engine.index()


@app.route("/engines/skeleton/liveness")
def liveness():
    """Return liveness page."""
    return engine.liveness()


@app.route("/engines/skeleton/readiness")
def readiness():
    """Return readiness page."""
    return engine.readiness()


@app.route("/engines/skeleton/test")
def test():
    """Return test page."""
    return engine.test()


@app.route("/engines/skeleton/info")
def info():
    """Get info on running engine."""
    return engine.info()


@app.route("/engines/skeleton/clean")
def clean():
    """Clean all scans."""
    return engine.clean()


@app.route("/engines/skeleton/clean/<scan_id>")
def clean_scan(scan_id):
    """Clean scan identified by id."""
    return engine.clean_scan(scan_id)


@app.route("/engines/skeleton/status")
def status():
    """Get status on engine and all scans."""
    return engine.getstatus()


@app.route("/engines/skeleton/status/<scan_id>")
def status_scan(scan_id):
    """Get status on scan identified by id."""
    return engine.getstatus_scan(scan_id)


@app.route("/engines/skeleton/stopscans")
def stop():
    """Stop all scans."""
    return engine.stop()


@app.route("/engines/skeleton/stop/<scan_id>")
def stop_scan(scan_id):
    """Stop scan identified by id."""
    return engine.stop_scan(scan_id)


@app.route("/engines/skeleton/getreport/<scan_id>")
def getreport(scan_id):
    """Get report on finished scans."""
    return engine.getreport(scan_id)


def _loadconfig():
    conf_file = APP_BASE_DIR + "/skeleton.json"
    if os.path.exists(conf_file):
        with open(conf_file) as json_data:
            engine.scanner = json.load(json_data)
        engine.scanner["status"] = "READY"

        engine.version = engine.scanner.get("version", engine.version)
        engine.description = engine.scanner.get("description", "")
        engine.options = engine.scanner.get("options", {})
        engine.allowed_asset_types = engine.scanner.get("allowed_asset_types", [])

        version_filename = APP_BASE_DIR + "/VERSION"
        if os.path.exists(version_filename):
            with open(version_filename, "r") as version_file:
                engine.version = version_file.read().rstrip("\n")

        engine.status = "READY"
        return {"status": "READY"}

    print("Error: config file '{}' not found".format(conf_file))
    engine.scanner = {"status": "ERROR"}
    engine.status = "ERROR"
    return {"status": "ERROR", "reason": "config file not found"}


@app.route("/engines/skeleton/reloadconfig", methods=["GET"])
def reloadconfig():
    res = {"page": "reloadconfig"}
    _loadconfig()
    res.update({"config": engine.scanner})
    return jsonify(res)


@app.route("/engines/skeleton/startscan", methods=["POST"])
def start_scan():
    res = {"page": "startscan"}

    # Refuse early (and unambiguously) when the engine has no usable config,
    # instead of failing later on asset validation or admitting a scan.
    if not engine.scanner_ready():
        res.update(
            {
                "status": "refused",
                "details": {
                    "reason": "scanner not ready",
                    "status": engine.scanner.get("status", engine.status),
                },
            }
        )
        return jsonify(res)

    try:
        data = json.loads(request.data)
    except (TypeError, ValueError):
        res.update({"status": "error", "reason": "arg error, invalid JSON payload"})
        return jsonify(res)

    if "assets" not in data.keys() or "scan_id" not in data.keys():
        res.update(
            {
                "status": "refused",
                "details": {"reason": "arg error, something is missing ('assets' ?)"},
            }
        )
        return jsonify(res)

    assets = []
    for asset in data["assets"]:
        # Value
        if "value" not in asset.keys() or not asset["value"]:
            res.update(
                {
                    "status": "error",
                    "reason": "arg error, something is missing ('asset.value')",
                }
            )
            return jsonify(res)

        # Supported datatypes
        if asset["datatype"] not in engine.scanner.get("allowed_asset_types", []):
            res.update(
                {
                    "status": "error",
                    "reason": "arg error, bad value for '{}' datatype (not supported)".format(
                        asset["value"]
                    ),
                }
            )
            return jsonify(res)

        if asset["datatype"] == "url":
            from urllib.parse import urlparse

            parsed_uri = urlparse(asset["value"])
            asset["value"] = parsed_uri.netloc

        assets.append(asset["value"])

    scan_id = str(data["scan_id"])
    options = data.get("options", {})

    # Atomic admission: enforces the quota and leaves no placeholder behind
    # when the request is refused.
    accepted, payload = engine.admit_scan(scan_id, assets, options, findings={})
    if not accepted:
        res.update(payload)
        res.setdefault("details", {"scan_id": scan_id})
        return jsonify(res)

    engine.spawn_scan_thread(scan_id, _scan_urls, args=(scan_id,))

    res.update({"status": "accepted", "details": {"scan_id": scan_id}})
    return jsonify(res)


def _scan_urls(scan_id):
    scan = engine.scans.get(scan_id)
    if scan is None or engine.is_scan_cancelled(scan_id):
        return False

    for asset in list(scan["assets"]):
        # Stop/clean may remove the scan mid-flight; leave the results alone.
        scan = engine.scans.get(scan_id)
        if scan is None or engine.is_scan_cancelled(scan_id):
            return False
        findings = scan["findings"]
        if asset not in findings:
            findings[asset] = {}
        try:
            findings[asset]["issues"] = get_report(asset)
        except Exception as e:
            print("_scan_urls: API Connexion error (quota?)")
            print(e)
            return False

    return True


def get_report(asset):
    """Get Skeleton report."""
    result_code = os.system("host {} >/dev/null 2>&1".format(asset))
    issues = []
    if result_code != 0:
        issues.append("Host error, cannot resolve.")
    return issues


def _parse_results(scan_id):
    issues = []
    nb_vulns = {"info": 0, "low": 0, "medium": 0, "high": 0}
    timestamp = int(time.time() * 1000)

    scan = engine.scans.get(scan_id)
    if scan is None:
        return [], {}, "scan_id '{}' not found".format(scan_id)

    for asset in scan["findings"]:
        asset_findings = scan["findings"][asset]
        if asset_findings.get("issues"):
            description = "On the host {} appear in {} identified in blacklist engines or online reputation tools :\n".format(
                asset, len(asset_findings["issues"])
            )
            for eng in asset_findings["issues"]:
                description = description + eng + "\n"
            description = (
                description
                + "For more detail go 'http://www.skeleton.com/scan/"
                + asset
                + "/'"
            )
            nb_vulns["high"] += 1
            issues.append(
                {
                    "issue_id": len(issues) + 1,
                    "severity": "high",
                    "confidence": "certain",
                    "target": {"addr": [asset], "protocol": "http"},
                    "title": "'{}' identified in skeleton".format(asset),
                    "solution": "n/a",
                    "metadata": {"tags": ["http"]},
                    "type": "skeleton_report",
                    "timestamp": timestamp,
                    "description": description,
                }
            )
        else:
            nb_vulns["info"] += 1
            issues.append(
                {
                    "issue_id": len(issues) + 1,
                    "severity": "info",
                    "confidence": "certain",
                    "target": {"addr": [asset], "protocol": "http"},
                    "title": "'{}' have not been identified in skeleton".format(asset),
                    "solution": "n/a",
                    "metadata": {"tags": ["http"]},
                    "type": "skeleton_report",
                    "timestamp": timestamp,
                    "description": "{} have not identified in blacklist engines or online reputation tools".format(
                        asset
                    ),
                }
            )

    summary = {
        "nb_issues": len(issues),
        "nb_info": nb_vulns["info"],
        "nb_low": nb_vulns["low"],
        "nb_medium": nb_vulns["medium"],
        "nb_high": nb_vulns["high"],
        "engine_name": "skeleton",
        "engine_version": engine.version,
    }

    return issues, summary, None


@app.route("/engines/skeleton/getfindings/<scan_id>", methods=["GET"])
def getfindings(scan_id):
    """Collect results once, persist them and release the quota slot."""
    ok, payload = engine.fetch_scan_results(scan_id, parser=_parse_results)
    return jsonify(payload)


def _initialize():
    """Create the results directory and load configuration exactly once."""
    if not os.path.exists(APP_BASE_DIR + "/results"):
        os.makedirs(APP_BASE_DIR + "/results")
    if engine.status in ("INIT", "ERROR"):
        _loadconfig()


_initialized = {"done": False}


@app.before_request
def _before_request_initialize():
    if not _initialized["done"]:
        _initialize()
        _initialized["done"] = True


# Initialise eagerly as well so that importing the module yields a ready
# engine (also covers Flask versions without ``before_first_request``).
_initialize()
_initialized["done"] = True


if __name__ == "__main__":
    engine.run_app(app_debug=APP_DEBUG, app_host=APP_HOST, app_port=APP_PORT)
