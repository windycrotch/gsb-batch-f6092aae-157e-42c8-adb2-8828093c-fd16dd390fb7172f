<h3 align="center">
  trok
</h3>
<p align="center">
  Accessing your local service should be simple
</p>
<p align="center">
  <a href="https://wakatime.com/badge/user/012e8da9-99fe-4600-891b-bd9d8dce73d9/project/52396aaa-6648-4ee3-a470-7f02ce8d30b9"><img src="https://wakatime.com/badge/user/012e8da9-99fe-4600-891b-bd9d8dce73d9/project/52396aaa-6648-4ee3-a470-7f02ce8d30b9.svg" alt="wakatime"></a>
  <a href="https://builtwithnix.org" target="_blank"><img alt="home" src="https://img.shields.io/static/v1?logo=nixos&logoColor=white&label=&message=Built%20with%20Nix&color=41439a"></a>
  <img alt="GitHub repo size" src="https://img.shields.io/github/repo-size/tuxdotrs/nix-config">
  <img alt="GitHub commit activity" src="https://img.shields.io/github/commit-activity/m/tuxdotrs/trok">
</p>

## Table of Contents

- [Features](#features)
- [Installation](#installation)
- [Usage](#usage)
- [Selfhost](#selfhost)

## Features

- [x] TCP Tunneling
- [ ] UDP Tunneling (planned)
- [x] HTTP Tunneling
- [ ] HTTPS Tunneling (planned)

## Installation

```sh
curl -fsSL https://trok.cloud/install.sh | sh
```

#### Nix

```nix
# If you want to quickly test trok
nix run github:tuxdotrs/trok
```

#### Flake

```nix
# Add to your flake inputs
trok = {
  url = "github:tuxdotrs/trok";
  inputs.nixpkgs.follows = "nixpkgs";
};

# Add this in your nixos config
environment.systemPackages = [ inputs.trok.packages.${system}.default ];
```

## Usage

Start a TCP tunnel:

```sh
trok tcp PORT_NUMBER
```

Example:

```sh
trok tcp 3000
```

Selfhosted Server:

```sh
trok tcp 3000 -s SERVER_URL
```

This will expose your local service running on port `3000` to a public endpoint via the `trok` server.

## Selfhost

You can host your own `trok` server with NixOS:

```nix
# Add to your flake inputs
trok = {
  url = "github:tuxdotrs/trok";
  inputs.nixpkgs.follows = "nixpkgs";
};

# Add this in your nixos config
{inputs, ...}: {
  imports = [
    inputs.trok.nixosModules.default
  ];

  services.trok = {
    enable = true;
    host = "0.0.0.0";
    port = 1337;
    openFirewall = true;
    user = "trok";
    group = "trok";
  };
}
```

Once deployed, your `trok` server will be ready to handle tunneling requests from clients.

## Session lifecycle

Every public connection moves through an explicit, observable state machine:

1. **registered (pending)** — a visitor connects to a client's public port and the
   session is stored in the server registry under the owning control connection;
   the client is pushed a `CNCT <id>` and answers with a fresh `ACPT <id>` on a
   separate connection.
2. **claimed (active)** — the first successful `ACPT` atomically transitions the
   session to active. A session id can be claimed exactly once; duplicate, late or
   unknown claims are rejected and their connection closed.
3. **forwarding** — bytes are pumped both directions. As soon as either direction
   ends (EOF/reset), both legs are closed so no socket or goroutine is left behind.
4. **closed** — the session is removed from the registry and all of its sockets are
   closed exactly once.

Lifecycle bounds are configurable on `trok server`:

| Flag | Env | Default | Meaning |
| --- | --- | --- | --- |
| `--pending-timeout` | `TROK_PENDING_TIMEOUT` | `5s` | Max time a visitor may wait unclaimed; the server closes it afterwards |
| `--drain-timeout` | `TROK_DRAIN_TIMEOUT` | `2s` | Grace window for active sessions to finish after a shutdown signal |
| `--exit-budget` | `TROK_EXIT_BUDGET` | `3s` | Hard cap from signal receipt to process exit (watchdog force-exits) |
| `--web-addr` | `TROK_WEB_ADDR` | `:1338` | Embedded web UI address; `off` disables it |

Disconnect and shutdown semantics:

- When a client's control connection drops, **all of that client's still-unclaimed
  public connections are closed immediately**; its public listener stops accepting
  and other clients' endpoints and forwarding sessions are unaffected.
- On `SIGINT`/`SIGTERM` (and Windows Ctrl+C / Ctrl+Break), the server stops
  accepting new control and public connections at once, releases pending sessions,
  lets already-forwarding sessions finish within `--drain-timeout`, then force-closes
  whatever remains and exits within `--exit-budget` (3s by default). Existing client
  control connections stay open through the drain so in-flight transfers are not
  cut short.

### Verification

```sh
go build ./... && go vet ./...
go test -race -count=5 ./internal/...
go test -run TestTunnelRoundTrip -count=10 ./internal/server/   # 200 round trips, P95
go test -run TestShutdownDrain  -count=5  ./internal/server/   # drain / force-close
```

The `internal/server` test suite additionally covers pending-timeout reaping,
single-claim races, owner isolation on client disconnect, 50 concurrent sessions,
both-direction close propagation and the shutdown drain/force paths over real
loopback TCP listeners and the real client package.
