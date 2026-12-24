<div align="center">

<img src="assets/mark.svg" width="112" alt="The Pulse mark: a white signal line on a teal tile">

<h1 align="center">Pulse</h1>

**A single node event broker with a durable, replayable log.**<br>
Written in Go, with checksummed records, ordered replay, gRPC, a CLI and a Go client, and no cluster to run.

[![CI](https://img.shields.io/github/actions/workflow/status/Yasser-Ameur/pulse/ci.yml?branch=master&label=CI&style=flat-square)](https://github.com/Yasser-Ameur/pulse/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/Yasser-Ameur/pulse?label=release&style=flat-square&color=0e8a94)](https://github.com/Yasser-Ameur/pulse/releases)
[![License](https://img.shields.io/badge/license-Apache%202.0-555555?style=flat-square)](LICENSE)

[Try it](#try-it) · [Features](#features) · [How it works](#how-it-works) · [Guarantees](#guarantees) · [Benchmark](#benchmark) · [Status](#status)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/hero-dark.webp 1x, assets/hero-dark@2x.webp 2x">
  <source media="(prefers-color-scheme: light)" srcset="assets/hero-light.webp 1x, assets/hero-light@2x.webp 2x">
  <img alt="Two terminals: a publisher sends three shipment events, and a consumer receives them in offset order 0, 1, 2" src="assets/hero-dark.webp" width="960">
</picture>

<sub>Commands and output from the session recorded by <a href="assets/demo.tape">demo.tape</a>, split into two windows with long lines wrapped.</sub>

</div>

## Try it

You need Docker and git. The commands are bash; on Windows use Git Bash and run `export MSYS_NO_PATHCONV=1` first.

**1. Start a broker**

```bash
docker run -d --name pulse \
  -p 127.0.0.1:9090:9090 -p 127.0.0.1:9091:9091 \
  -v pulse-data:/data ghcr.io/yasser-ameur/pulse:latest
curl http://127.0.0.1:9091/healthz    # 200
```

Authentication is off in this image until you set `PULSE_AUTH_TOKENS`, so both ports are bound to your own machine only.

**2. Publish a record and read it back**

This builds the CLI inside a Go container that shares the broker's network.

```bash
git clone https://github.com/Yasser-Ameur/pulse.git && cd pulse
docker run --rm -v "$(pwd):/src" -w /src \
  -e GOFLAGS=-mod=mod --network container:pulse \
  golang:1.26 bash -c '
    go build -buildvcs=false -o /tmp/pulse-cli ./cmd/pulse-cli
    /tmp/pulse-cli --addr 127.0.0.1:9090 topics create shipment-events
    /tmp/pulse-cli --addr 127.0.0.1:9090 publish shipment-events \
      --key order-4471 --message "{\"status\":\"packed\"}"
    /tmp/pulse-cli --addr 127.0.0.1:9090 subscribe shipment-events \
      --consumer fulfillment-worker
  '
```

The CLI prints this (from a [recorded run](docs/readme-trace.md) of the same three commands):

```
created topic shipment-events (1 partitions)
published offset 0
0	2026-09-02T15:03:25Z	{"status":"packed"}
```

Prefer a binary? Each [release](https://github.com/Yasser-Ameur/pulse/releases) carries `pulse-server` and `pulse-cli` for Linux (amd64, arm64), macOS (arm64) and Windows (amd64).

<details>
<summary><b>Watch the recorded session</b></summary>

<br>

<img alt="Terminal recording: the broker starts, the shipment-events topic is created, a consumer follows it, and three published records arrive" src="assets/demo.gif" width="900">

</details>

## Features

| You get | What it does |
|---|---|
| **A durable log** | Append only segments with sparse indexes and CRC-32C checked batches. After a crash, recovery cuts a torn tail at the last valid batch. |
| **Replay and cursors** | Read a partition from any offset still on disk, or give a consumer a name and resume from the cursor it acknowledged. |
| **Partitions** | 1 to 256 per topic, each with its own order and cursor. The caller picks the partition, and `client.PartitionForKey` routes by key. |
| **Retention and compaction** | Delete old data by age or size, or keep the newest record per key with tombstones. Both work on sealed segments only (512 MiB each by default), and offsets are never renumbered. |
| **Go client** | `pkg/client` retries publishes on `Unavailable` with jittered backoff, and resumes a broken subscription when it is following. |
| **TLS and tokens** | Server TLS, client certificate checks and bearer tokens. All three are off by default. |
| **Operations** | `/healthz`, `/readyz`, `/varz` and `/metrics` on a separate listener, and a shutdown that drains followers before it stops. |

## How it works

```mermaid
flowchart TB
    cli["pulse-cli and Go client"] -->|gRPC| api["gRPC handlers"]
    api --> svc["Publish, subscribe and topic services"]
    svc --> log[("Segment log<br/>one per partition")]
    svc --> meta[("Pebble<br/>topics and cursors")]
    mon["Monitor listener<br/>health and metrics"] -.- svc
```

One process holds everything on one disk. [Architecture](docs/Architecture.md) describes the layers, [Storage](docs/Storage.md) the log format and recovery.

<details>
<summary><b>Use it from Go</b></summary>

<br>

```bash
go get github.com/Yasser-Ameur/pulse/pkg/client
```

```go
c, err := client.Dial("127.0.0.1:9090")
if err != nil {
    log.Fatal(err)
}
defer c.Close()

ctx := context.Background()
if _, err := c.Publish(ctx, "shipment-events", 0, client.Message{
    Payload: []byte(`{"status":"packed"}`),
}); err != nil {
    log.Fatal(err)
}

err = c.Subscribe(ctx, "shipment-events", 0, client.SubscribeOptions{Consumer: "fulfillment-worker"},
    func(r client.Record) error {
        fmt.Println(r.Offset, string(r.Message.Payload))
        return nil
    })
```

A full program that also acknowledges its cursor is in [`examples/quickstart`](examples/quickstart/main.go).

</details>

<details>
<summary><b>CLI commands and Docker Compose</b></summary>

<br>

| Command | What it does |
|---|---|
| `pulse-cli topics create NAME --partitions N` | Creates a topic. |
| `pulse-cli topics list`, `topics delete NAME` | Lists topics, or deletes one with its data. |
| `pulse-cli publish TOPIC --key K --message M` | Publishes one record, routed by key when no `--partition` is given. |
| `pulse-cli subscribe TOPIC --consumer ID` | Reads from the consumer's stored cursor, or the start, to the end of the log. Add `--follow` to keep receiving. |
| `pulse-cli ack TOPIC --consumer ID --offset N` | Stores the next offset this consumer wants. |
| `pulse-cli info` | Shows broker information. |

`docker compose -f examples/docker-compose.yaml up` starts a broker with a Prometheus that scrapes it. Remove the Try it container first (`docker rm -f pulse`), since both use the same ports. The Compose file publishes ports 9090, 9091 and 9092 on every interface without authentication, so run it only on a network you trust.

</details>

## Guarantees

Delivery is **at least once**, order is **total within a partition**, and nothing is deduplicated, so **consumers must be idempotent**.

- A cursor is the next offset to consume: after processing offset `N`, acknowledge `N+1`.
- With `sync-mode: every-write` (the default) a publish is acknowledged after fsync. With `interval` it is acknowledged before, and a machine crash can lose up to `sync-interval`.
- The log has no high watermark, so a record can reach a consumer before it is durable.
- There is no exactly once delivery, replication, clustering, consumer group or per topic permission.

[Guarantees](docs/Guarantees.md) states each one precisely and names the code behind it.

## Benchmark

**Pulse published slower than NATS JetStream at all three concurrency levels in this run.**

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-dark.png">
  <source media="(prefers-color-scheme: light)" srcset="assets/bench-light.png">
  <img alt="Bar chart of publish throughput: Pulse 243, 235 and 282 messages per second, JetStream 266, 291 and 356, at concurrency 1, 8 and 32" src="assets/bench-dark.png" width="600">
</picture>

| | concurrency 1 | concurrency 8 | concurrency 32 |
|---|---|---|---|
| Pulse, messages per second | 243 | 235 | 282 |
| JetStream, messages per second | 266 | 291 | 356 |
| Pulse, p99 latency | 15 ms | 119 ms | 165 ms |
| JetStream, p99 latency | 15 ms | 63 ms | 128 ms |

Conditions: one run on 2026-09-02, both brokers on the same machine under Docker Desktop on Windows, data on the container filesystem, about 3000 publishes per point, 256 byte payloads, fsync on every write on both sides. Treat it as one sample, not a capacity figure: a smaller [smoke run](bench/README.md#sample-run) with other settings had Pulse ahead. The [raw results](assets/bench-publish.json) and the [full command](docs/readme-trace.md) are in the repo.

## Status

| Tested in CI | Not covered |
|---|---|
| Unit and integration tests, also under the race detector | A soak test or long running load |
| A coverage floor of 65 percent | Power loss on real hardware: the crash tests simulate torn files |
| Crash recovery and compaction tests in [`tests/integration`](tests/integration) | Anything beyond one node: there is no replication |
| Formatting, lint, vulnerability scan, bench harness build and binaries | Public API stability, which is not promised yet |

The public image is rebuilt on every push to `master`. [Roadmap](docs/Roadmap.md) lists what comes next.

## Documentation

[Configuration](docs/Configuration.md) · [Operations](docs/Operations.md) · [Client](docs/Client.md) · [Protocol](docs/Protocol.md) · [Concurrency](docs/Concurrency.md) · [Repository layout](docs/Repository.md) · [Changelog](CHANGELOG.md)

## Contributing

[`CONTRIBUTING.md`](CONTRIBUTING.md) has the gate to run before a pull request. The `Makefile` works offline by default, so pass the settings CI uses. From the clone:

```bash
docker run --rm -v "$(pwd):/src" -w /src golang:1.26 \
  make fmt-check vet test-race coverage-check \
  GOPROXY=https://proxy.golang.org,direct GOSUMDB=sum.golang.org CGO=1
docker run --rm -v "$(pwd):/src" -w /src golangci/golangci-lint:v2.12.2 golangci-lint run
```

Security reports go through [`SECURITY.md`](SECURITY.md).

## License

[Apache 2.0](LICENSE).
