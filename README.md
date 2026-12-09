# trauth

<img align="right" src="./images/logo.png" height="300" alt="beacon-pip-frame-proxy">

🔑 A simple, cookie based Traefik middleware [plugin](https://plugins.traefik.io/plugins) for HTTP Basic or mTLS Single Sign-on

`trauth` can either read [htpasswd](https://httpd.apache.org/docs/2.4/programs/htpasswd.html) formatted data as a credentials database, prompting via HTTP basic auth or validate client TLS certificates against a pre-configured CA. Once authenticated, a (configurable) cookie will be set such that any other services sharing that domain will also be authenticated.

**Note:** This plugin changed significantly in the version 1.4.x release from a ForwardAuth server to a middleware plugin. If you are interested in the ForwardAuth server then checkout the [old branch](https://github.com/leonjza/trauth/tree/old).

## usage

As this is a middleware plugin, you need to do two things to use it. Install the plugin and then configure the middleware.

### installation

A static configuration is needed. Either add it to your existing `traefik.yml` like this:

```yml
experimental:
  plugins:
    trauth:
      moduleName: github.com/leonjza/trauth
      version: v1.6.5 # or whatever the latest version is
```

Or, add it as labels to your `docker-compose.yml` (or similar).

```text
services:
  traefik:
    image: traefik
    command:
      - --experimental.plugins.trauth.moduleName=github.com/leonjza/trauth
      - --experimental.plugins.trauth.version=v1.6.5
```

### authentication types

It is possible to use both mTLS and HTTP Basic Authentication at the same time. In that case, trauth will prefer mTLS over basic authentication, but if a connection came it that does not have a client certificate (or isn't TLS to begin with), it will fall back to Basic Authentication.

If none of the authentication methods are configured, it will not be possible to authenticate, meaning a webservice protected with trauth will only response with HTTP 401's.

For configuration examples refer to the docker-compose.yml files in this repo. For more information about the available configuration options see the [#configuration](#configuration) section below.

#### mtls

In the case of mTLS, a client's peer certificate will be validated against a configured Certificate Authority (CA). Configuring mTLS authentication requires two things:

- A CA needs to be configured as a path to a PEM encoded file using the `capath` configuration value.
- The relevant Traefik [TLS options](https://doc.traefik.io/traefik/https/tls/#client-authentication-mtls) need to be set on the relevant service router.

Regardless if you use docker labels or a dynamic configuration, you need to specify the relevant TLS options as a seperate file. An example can be seen in the [tls.yml](./tls.yml) file.

With mTLS configured, provision the client certificate as needed. An example `curl` request that includes a client certificate to authenticate to a `trauth` protected service, accepting a cookie to include in a redirection would be:

```bash
curl -kvL -b cookies.txt --cert ca/user1/user1.pem https://whoami-3.dev.local/
```

#### basic auth

In the case of HTTP Basic Authentication, trauth needs to have an `httpasswd` formatted user database configured. That can be done using either the `users` option to specify them inline, or via `usersfile` to set a path containing the user database.

An example `curl` request that includes the credentials to authenticate to an HTTP Basic Authentication protected service would be:

```bash
curl -kvL -b cookies.txt --user admin:password http://whoami-2.dev.local/
```

### configuration

As this plugin is middleware, you need to both attach the middleware to an appropriate `http.router`, as well as configure the middleware itself. Configuration will depend on how you use Traefik, but here are some examples.

The available configuration options are as follows:

| Option | Required | Default Value | Notes |
|--------|----------|---------------|-------|
| `domain` | True | | The domain name the authentication cookie will be scoped to. |
| `realm` | False | `Restricted` | A message to display when prompting for credentials. Note, not all browsers show this to users anymore.  |
| `logunauthenticated` | False | `false` | Log unauthenticated requests. |
| `capath` | False |  | A path to a PEM encoded Certificate Authority to validate client provided certificates against. |
| `cookiename` | False | `trauth` | The name of the cookie to use for authentication.  |
| `cookiepath` | False | `/` | The path of the cookie to use for authentication. |
| `cookiekey` | False | generated | The authentication key used to check cookie authenticity. **Note** See [cookiekey](#cookiekey) section below |
| `cookiesecure` | False | `false` | Use the `secure` flag when setting the authentication cookie. |
| `cookiehttponly` | False | `false` | Use the `httponly` flag when setting the authentication cookie. |
| `users` | False | | A htpasswd formatted list of users to accept authentication for. If `usersfile` is not set, then this value must be set. |
| `usersfile` | False | | A path to a htpasswd formatted file with a list of users to accept authentication for. If `users` is not set, then this value must be set. |
| `rules` | False | | A rules object that defines hostnames and paths where authentication requirements are skipped |
| `idletimeout` | False | `1h` | Inactivity window as a [Go duration](https://pkg.go.dev/time#ParseDuration) (e.g. `15m`, `1h30m`). A session unused for longer than this is invalidated. Every accepted request slides the window. `0` disables the idle limit. |
| `absolutetimeout` | False | `24h` | Hard maximum session lifetime as a Go duration, regardless of activity. Reached even for continuously active sessions, forcing re-authentication. `0` disables the absolute limit. |
| `authheader` | False | `X-Trauth-Auth` | Response header carrying the allow-decision marker. Values are `rule` (auth bypassed by a rule), `session` (valid session), `basic` and `mtls` (freshly minted session). An absent header means the request was challenged. |
| `watchinterval` | False | `5s` | Poll interval for runtime replacement of `usersfile` / `capath`. `0` disables polling; replacements can still be applied via the plugin reload hook. |
| `draintimeout` | False | `5s` | Maximum time the shutdown handler waits for in-flight requests to finish before giving up. |

#### session lifetimes

A session is no longer a fixed one-year cookie. Two independent limits now apply
to every session and are enforced entirely from timestamps embedded in the
signed cookie (no server side session store is needed):

- **Idle timeout** (`idletimeout`): if no request carrying the session arrives
  within the configured window, the next request is treated as unauthenticated.
  Each *accepted* request refreshes the idle timestamp, so an actively used
  session stays alive.
- **Absolute timeout** (`absolutetimeout`): the hard ceiling measured from the
  moment the session was first issued. Refreshing the idle timer never changes
  the issuance timestamp, so the absolute deadline cannot be extended by being
  active.

When either limit is reached (or the session is otherwise invalid), the cookie
is expired on the response and the request receives the original behaviour: a
`401` together with the HTTP Basic `WWW-Authenticate` challenge (or an mTLS
re-evaluation when a client certificate is presented). The old identity is never
silently reused.

The response header configured by `authheader` lets operations distinguish how
a request was allowed without parsing logs:

| Header value | Meaning |
|--------------|---------|
| `rule` | A [rule](#rules) matched, so authentication was bypassed. |
| `session` | A valid, non-expired session cookie authorised the request. |
| `basic` | HTTP Basic credentials just authenticated and a session was minted. |
| `mtls` | A client certificate just authenticated and a session was minted. |
| *(absent)* | The request was not allowed and was challenged with `401`. |

#### runtime credential replacement

The htpasswd database and the CA pool are held in immutable snapshots. When
`usersfile` or `capath` is replaced on disk, the next `watchinterval` tick (or a
plugin reload) builds a fresh snapshot and atomically swaps it in. Each snapshot
carries an **epoch** that is also embedded in every session it mints; when a
credential source changes the epoch advances, immediately invalidating every
session created under the previous database or CA. New requests are therefore
always judged against the current configuration:

- a changed password means the old password fails Basic auth and the old cookie
  is rejected;
- a user removed from the database can no longer use an existing cookie;
- a replaced CA means client certificates from the old CA fail verification and
  previously minted sessions are invalidated.

If a replacement cannot be parsed, the previous snapshot remains authoritative
and the reload error is logged, so a bad file can never lock every user out or
leave a partially built certificate pool in service. Session validation never
re-reads the user database or rebuilds the certificate pool per request — those
objects are read once per snapshot and reused.

#### graceful shutdown

On plugin teardown (or an operating-system stop signal wired to the plugin
context), the middleware stops admitting new requests into the authentication
flow and answers them with `503 Service Unavailable` plus a `Retry-After`
header. Requests already in flight are allowed to finish. The drain waits up to
`draintimeout` (default 5s); requests still outstanding past that point are
abandoned by the waiter without panicking, and the shutdown function is safe to
call more than once. A panic inside the request flow is recovered into a `500`
so it can never take the host process down.

#### cookiekey

By default, trauth will generate a new, random value for `cookiekey` if one is not explicitly set, or is set to a value that is not 32 ascii characters long. In many cases, this is ok, however, special consideration should be given to cases where this plugin is used in multiple places. By setting a static `cookiekey`, you garuantee that cookies across instances of the plugin can read the values within. If each instance of the plugin (where multiple instances will spawn if there are multiple unique definititions of the middleware) generated their own key, none will accept the cookie value set by another.

For an example, have a look a the [docker-compose.yml](docker-compose.yml) file in this repository.

#### rules

Rules are optional and useful if you have situations where trauth should not block and require a valid authentication session. Rules define conditions for when authentication is not required. For example, based on a request to a specific path, or a request coming from a specific source IP network range.

In the case of path exclusions, this could be used for web services that should be authenticated by default, but some parts of the service should be available without authentication (or at least, not blocked by this middleware as it may have its own authentication you want to use instead). For example, say a web application exposes an API, and you want to have that API (or parts of it), available externally.

In the case of IP network range exclusions, this could be used if a trusted network may use a web service without extra authentication, but everyone else should provide an identity first.

Rules have two configuration options. A domain, and the relevant excludes (paths or IP networks). For some examples, have a look a the [docker-compose.dev.yml](docker-compose.dev.yml) file in this repository.

#### configuration examples

As dynamic configuration:

```yml
http:
  routers:
    myservice:
      middlewares:
        - sso
    
  middlewares:
    sso:
      plugin:
        trauth:
          domain: mydomain.local
          cookiename: sso-cookie
          users: admin:$$2y$$05$$fVvJElbTaB/Cw9FevNc2keGo6sMRhY2e55..U.6zOsca3rQuuAU1e
          # for mTLS (/ca/ca.pem needs to be readable to the traefik service in case of docker)
          capath: /ca/ca.pem
          rules:
          - domain: service.mydomain.local
            path:
            - ^/api/v1/.*$
            - ^/api/v2/.*$
          - domain: admin.mydomain.local
            ipnet:
            - 10.0.0.0/24
```

As labels:

```text
traefik.http.routers.myservice.middlewares: sso
traefik.http.middlewares.sso.plugin.trauth.domain: mydomain.local
traefik.http.middlewares.sso.plugin.trauth.cookiename: sso-cookie
traefik.http.middlewares.sso.plugin.trauth.capath: /ca/ca.pem
# optional rules
traefik.http.middlewares.sso.plugin.trauth.rules[0].domain: service.mydomain.local
traefik.http.middlewares.sso.plugin.trauth.rules[0].excludes[0].path: ^/api/v1/.*$
traefik.http.middlewares.sso.plugin.trauth.rules[0].excludes[1].path: ^/api/v2/.*$
traefik.http.middlewares.sso.plugin.trauth.rules[1].domain: admin.mydomain.local
traefik.http.middlewares.sso.plugin.trauth.rules[1].excludes[0].path: 10.0.0.0/24
# *note* the double $$ here to escape a single $
traefik.http.middlewares.sso.plugin.trauth.users: admin:$$2y$$05$$fVvJElbTaB/Cw9FevNc2keGo6sMRhY2e55..U.6zOsca3rQuuAU1e
```

## verifying the behaviour

Everything is repeatable locally with the Go toolchain (the repository vendors
its dependencies, so no network access is required).

### unit and concurrency tests

```bash
# full suite, including the 200-concurrency latency SLA test
go test -count=1 ./...

# fast loop without the SLA test
go test -short ./...

# race detector over the concurrency and reload tests
go test -race -short ./...
```

The suite covers idle/absolute expiry, refresh that never extends the absolute
deadline, tampered and stale-epoch cookies, password change and user removal,
CA replacement and mTLS re-evaluation, rule-vs-session markers, concurrent
refresh without torn verdicts, panic recovery, and the 5s drain semantics. The
SLA test drives 200 concurrent workers against a pre-established session and
reports mean/median/p95/p99 plus throughput; on a typical machine the
authenticated hot path serves at ~50-100k req/s with a sub-millisecond median.

### standalone scenario harness

`cmd/trauth-verify` boots the real plugin in-process and walks through each
operational scenario end to end, printing every assertion. It needs no Docker
or external services:

```bash
# run every scenario (expiry, password change, rule marker, mTLS, drain)
go run ./cmd/trauth-verify

# or a single scenario
go run ./cmd/trauth-verify -scenario expiry
go run ./cmd/trauth-verify -scenario password
go run ./cmd/trauth-verify -scenario rule
go run ./cmd/trauth-verify -scenario mtls
go run ./cmd/trauth-verify -scenario drain
```

### constructing each scenario by hand

The same scenarios can be exercised against a live deployment with `curl`. The
examples assume a middleware configured with a `usersfile`, `idletimeout: 2m`
and `absolutetimeout: 5m`.

```bash
# 1. unauthenticated request: 401 + WWW-Authenticate, no decision header
curl -si http://whoami.dev.local/

# 2. authenticate; capture the session cookie (note the 302 and auth header)
curl -si -c cookies.txt --user admin:password http://whoami.dev.local/

# 3. reuse the session: 200 with X-Trauth-Auth: session
curl -si -b cookies.txt http://whoami.dev.local/

# 4. idle expiry: wait longer than idletimeout without sending a request,
#    then reuse the cookie -> 401 challenge again
sleep 130 && curl -si -b cookies.txt http://whoami.dev.local/

# 5. absolute expiry: keep the session active (repeat within the idle window)
#    until absolutetimeout passes -> 401 despite constant activity
for i in $(seq 1 12); do curl -s -b cookies.txt http://whoami.dev.local/ >/dev/null; sleep 30; done
curl -si -b cookies.txt http://whoami.dev.local/

# 6. rule hit: a path matched by a rule is allowed without a cookie and
#    carries X-Trauth-Auth: rule instead of session
curl -si http://whoami.dev.local/healthz
```

Password change / user removal:

```bash
# rotate the password (or delete the line) in the configured usersfile,
# then wait for watchinterval or trigger a plugin reload. Existing cookies
# are rejected (401), the old password fails, the new one authenticates:
htpasswd -B /path/to/htpass admin
curl -si -b cookies.txt http://whoami.dev.local/            # 401, stale epoch
curl -si --user admin:oldpassword http://whoami.dev.local/  # 401
curl -si -c new.txt --user admin:newpassword http://whoami.dev.local/ # 302
```

CA replacement (mTLS): replace the PEM referenced by `capath`, wait for the
watch interval or reload, then present a client certificate signed by the old
CA — it fails verification and previously minted cookies are rejected; a
certificate signed by the new CA authenticates and mints a fresh session.

Shutdown / drain: send a long-running request, send the plugin/process the stop
signal while it is in flight, and observe that the in-flight request completes
normally while newly arriving requests receive `503` with `Retry-After`, all
within the configured `draintimeout`. The `drain` scenario in
`cmd/trauth-verify` automates exactly this.

## development

An example `docker-compose.dev.yml` is included to show how to get this plugin up and running. No binary releases are nessesary as the stack is configured to mount this source repository in the appropriate location.

## adding users

trauth uses a basic Apache htpasswd file format. For detailed usage of `htpasswd`, please see [this](https://httpd.apache.org/docs/2.4/programs/htpasswd.html) guide.

Users can be specified using either ther `users` or `usersfile` configuration options. In both cases, the same format is needed. For the `users` option, the content of a well formatted htpasswd file can be pasted as the value of the key. For `usersfile`, the location of a file generated using the steps that follow need to be set.

To add a new user in a new `htpass` file, using the Bcrypt hashing algorithm, run:

```bash
htpasswd -Bc htpass username1
```

To add a new user to an existing `htpass` file, run:

```bash
htpasswd -B htpass username2
```
