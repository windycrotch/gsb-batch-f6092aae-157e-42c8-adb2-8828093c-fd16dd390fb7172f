# sonic-exporter

Prometheus exporter for [SONiC](https://github.com/sonic-net/SONiC) NOS.

Currently supported collectors, all enabled by default:

| Collector | Flag | Description |
| --- | --- | --- |
| [Interface](internal/collector/interface_collector.go) | `--collector.interface` | Metrics about interface operation and performance. |
| [HW](internal/collector/hw_collector.go) | `--collector.hw` | Metrics about PSU and Fan operation. |
| [CRM](internal/collector/crm_collector.go) | `--collector.crm` | Critical Resource Monitoring metrics. |
| [Queue](internal/collector/queue_collector.go) | `--collector.queue` | Metrics about queues. |

# Usage

1. Run binary 
```bash
$ ./sonic-exporter
```

2. You can verify that exporter is running by cURLing the `/metrics` endpoint. 
```bash
$ curl localhost:9101/metrics
```

# Configuration

## Collectors

Every collector is enabled by default. To disable one, pass its flag with the
`--no-` prefix:

```bash
$ ./sonic-exporter --no-collector.queue --no-collector.crm
```

Run `./sonic-exporter --help` for the full list of flags.

## Environment variables

- `REDIS_ADDRESS` - redis connection string, if using unix socket set `REDIS_NETWORK` to `unix`. Default: `localhost:6379`.
- `REDIS_PASSWORD` - password used when connecting to redis.
- `REDIS_NETWORK` - redis network type, either tcp or unix. Default: `tcp`.
- `SONIC_EXPORTER_CACHE_TTL` - how long each collector reuses its last successful Redis read. Default: `15s`.
- `SONIC_EXPORTER_SCRAPE_TIMEOUT` - upper bound for a collector's Redis reads, so an unreachable Redis fails fast instead of stalling a scrape. Default: `1.5s`.

## Reliability behaviour

- Each of the four collectors reads Redis independently. A failure in one
  collector only sets its own `sonic_<collector>_collector_success` to `0`; the
  other collectors keep exposing their metrics.
- A failed collector never serves data cached before the failure. The next
  scrape goes back to Redis immediately, so a short Redis outage is recovered
  from as soon as Redis is reachable again - without waiting for the cache TTL.
- Within the cache TTL repeated scrapes do not touch Redis. Concurrent scrapes
  of the same collector share a single real read.
- Redis keys are read with pipelined `HGETALL` batches and `SCAN` instead of
  `KEYS`, which keeps a scrape at the 200-port / 10-queue-per-port scale well
  under one second.

# Development

1. Development environment is based on docker-compose. To start it run:
```bash
$ docker-compose up --build -d
```

2. To verify that development environment is ready try cURLing the `/metrics` endpoint, you should see exported metrics.:
```bash
$ curl localhost:9101/metrics
```

3. After making code changes rebuild docker container:
```bash
$ docker-compose down
$ docker-compose up --build -d
```

In case you need to add additional keys to redis database don't forget to run `SAVE` in redis after doing so:
```bash
$ redis-cli
$ 127.0.0.1:6379> SAVE
```

## Test

Currently, tests are using mockredis database which is populated from [fixture files](fixtures/test/).
To run tests manually simply execute:
```bash
$ go test -v ./... 
```
