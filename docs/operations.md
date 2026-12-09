# Operations

This document covers how to run CBOM-Lens in practice: logging, outputs, uploads, and operational tips.

For configuration details, see the [Configuration guide](configuration.md) and the [Configuration reference](config.md).

---

## 1. Running the CLI

The main entrypoint is the `run` command:

```sh
./cbom-lens run --config cbom-lens.yaml
```

Key points:

- `--config` points to the YAML configuration file.
- The `service.mode` in the configuration determines whether CBOM-Lens runs once (`manual`) or stays running (`timer`, `discovery`).
- The internal `_scan` subcommand is used by the supervisor and is not normally invoked directly by users.

---

## 2. Logging

Logging is controlled by the `service` section:

```yaml
service:
  verbose: false
  log: stderr
```

- `verbose: true` increases log detail (useful while debugging).
- `log` controls where logs go:
  - `stderr` – default, human- and machine-readable JSON logs on standard error.
  - File path – write logs to a file.

Log entries include timestamps, log level, message, and command context, for example:

```text
{"time":"2025-10-10T14:14:05.410539638+02:00","level":"INFO","msg":"bom saved","path":"cbom-lens-2025-10-10-02:14:05.json","cbom-lens":{"cmd":"run","pid":2488398}}
```

---

## 3. Output management

### 3.1 Standard output

By default, CBOM-Lens prints the generated CBOM to **stdout**.

This is useful when integrating with other tools via pipelines or capturing the output in CI.

### 3.2 Saving to files

To save CBOMs to files, set `service.dir`:

```yaml
service:
  mode: manual
  dir: .
```

- CBOM-Lens will write CBOMs as `cbom-lens-<timestamp>.json` into the specified directory.
- The timestamp includes date and time, making filenames unique and sortable.

### 3.3 Uploading to a CBOM-Repository

To automatically upload CBOMs to a CBOM-Repository, configure:

```yaml
service:
  mode: manual
  repository:
    base_url: "http://localhost:8080"
```

- CBOM-Lens will POST CBOMs to the repository.
- Errors during upload are logged.

### 3.4 Combining file output and uploads

You may configure both `dir` and `repository`:

```yaml
service:
  mode: manual
  dir: .
  repository:
    base_url: "http://localhost:8080"
```

CBOM-Lens will:

1. Save the CBOM to the specified directory.
2. Attempt to upload the same CBOM to the repository.

Failures in one path are logged but do not prevent the other from being attempted.

---

## 4. Long-running scans and timeouts

Some scans may take a long time, for example when scanning many images or performing large nmap sweeps.

- CBOM-Lens may log a warning like:

  ```text
  {"level":"WARN","msg":"command has no timeout", ...}
  ```

  indicating that an underlying command (such as nmap) is not time-limited.

Operational tips:

- Prefer narrower scopes (specific directories, images, or port ranges) for regular scans.
- Adjust external orchestrators (e.g., CI, systemd, Kubernetes) to enforce global timeouts when necessary.

---

## 5. Discovery lifecycle, restart recovery, and shutdown

In `discovery` mode at most one discovery can run at a time. Each discovery's
state is persisted in the SQLite state file (`service.server.state_file`) and
is always in exactly one of three states: `inProgress`, `completed`, or
`failed`.

- **Accepted** – the discover endpoint persists the discovery as in progress
  and takes the single execution slot. Concurrent triggers do not queue: the
  first request starts the scan, every other request is rejected immediately
  with a "previous discovery still in progress" error.
- **Completed** – the scan succeeded and the CBOM was uploaded; the repository
  upload credential and the resolvable repository URI are stored with the
  discovery and returned by the status query.
- **Failed** – either the scan subprocess failed or the upload failed. The
  failure reason is stored and returned by the status query, and the execution
  slot is released so the next trigger is accepted.

**Restart recovery.** A discovery still recorded as in progress when the
process starts can only belong to a previous process that exited before
recording its outcome. On startup CBOM-Lens marks every such discovery failed
with an interruption reason and frees the execution slot. Discoveries that
already reached a terminal state are never modified — a completed result can
never be rewritten as failed.

**Shutdown.** On `SIGINT`/`SIGTERM` CBOM-Lens stops accepting new requests and
gives an in-flight discovery a 5-second grace period to finish and persist its
real outcome. If it does not finish in time, the discovery is marked failed
with the same interruption reason, the slot is released, and its state is
flushed before the process exits. No discovery can remain stuck in progress.

---

## 6. Deployment scenarios

Common deployment patterns:

- **Local manual runs** – run CBOM-Lens locally against a directory or a small set of images; collect CBOMs manually or via scripts.
- **CI integration** – run in `manual` mode, scanning source trees or build artifacts and publishing CBOMs as build artifacts or to a repository.
- **Scheduled host scans** – run in `timer` mode on servers or scanners to periodically scan files, containers, or ports.
- **Managed discovery** – run in `discovery` mode as part of an ILM deployment; see [ILM & CBOM-Repository integration](integration-ilm.md).

---

## 7. Troubleshooting

- **No CBOM output** – ensure `filesystem.enabled`, `containers.enabled`, or `ports.enabled` are set correctly and the target paths/engines are reachable.
- **Permission errors** – run CBOM-Lens with sufficient privileges to read files, talk to container engines, or perform network scans.
- **nmap not found** – install nmap and ensure it is on `PATH`, or set `ports.binary` to an absolute path (see [Configuration reference](config.md)).
- **Repository upload failures** – verify `service.repository.base_url`, network connectivity, and repository logs. The discovery is recorded as failed with the upload error as its reason, and the next discovery trigger is accepted.
- **Discovery stuck after a crash** – restart CBOM-Lens: startup recovery marks the interrupted discovery failed and releases the execution slot automatically; no manual state-file edit is needed.

If issues persist, increase verbosity (`service.verbose: true`) and inspect logs for detailed error messages.

---

## 8. Next steps

- Learn about scan modes and schedules: see [Scanning modes & scheduling](scanning-modes.md).
- Configure repository and ILM integration: see [ILM & CBOM-Repository integration](integration-ilm.md).
- See test and CI guidance: see [Testing & CI](testing-ci.md).
