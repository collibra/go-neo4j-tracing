# Neo4J Tracing

[//]: # (![Version]&#40;https://img.shields.io/github/v/tag/raito-io/neo4j-tracing?sort=semver&label=version&color=651FFF&#41;)

[//]: # ([![Build]&#40;https://img.shields.io/github/actions/workflow/status/raito-io/go-dynamo-utils/build.yml?branch=main&#41;]&#40;https://github.com/raito-io/go-dynamo-utils/actions/workflows/build.yml&#41;)

[//]: # ([![Contribute]&#40;https://img.shields.io/badge/Contribute-🙌-green.svg&#41;]&#40;/CONTRIBUTING.md&#41;)

[//]: # ([![Go version]&#40;https://img.shields.io/github/go-mod/go-version/raito-io/neo4j-tracing?color=7fd5ea&#41;]&#40;https://golang.org/&#41;)

[//]: # ([![Software License]&#40;https://img.shields.io/badge/license-Apache%202-brightgreen.svg?label=license&#41;]&#40;/LICENSE&#41;)

[//]: # ([![Go Reference]&#40;https://pkg.go.dev/badge/github.com/raito-io/neo4j-tracing.svg&#41;]&#40;https://pkg.go.dev/github.com/raito-io/neo4j-tracing&#41;)

## Introduction
`neo4jtracing` is a go library that enables otel distribute tracing for neo4j driver v6.

## Getting Started
Add this library as a dependency via `go get github.com/collibra/go-neo4j-tracing`

## Enable tracing
Tracing can be enabled by using the `neo4j_tracing.Neo4jTracer` object. 
The `Neo4jTracer` a factory that creates `neo4j.DriverWithContext` objects that are wrapped so distributed tracing can be applied.

Start using tracing is very easy. A regular neo4j driver will be created as follows:
```go
package main

import (
	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
)

func main() {
    dbUri := "neo4j://localhost" // scheme://host(:port) (default port is 7687)
    driver, err := neo4j.NewDriver(dbUri, neo4j.BasicAuth("neo4j", "letmein!", ""))
    if err != nil {
        panic(err)
    }
    // Do something useful
}
```

To enable tracing you need to create your driver by using the `Neo4jTracer` object.
```go
package main

import (
    "github.com/neo4j/neo4j-go-driver/v6/neo4j"
    neo4j_tracing "github.com/collibra/go-neo4j-tracing"
)

func main() {
    driverFactory := neo4j_tracing.NewNeo4jTracer()

    dbUri := "neo4j://localhost" // scheme://host(:port) (default port is 7687)
    driver, err := driverFactory.NewDriver(dbUri, neo4j.BasicAuth("neo4j", "letmein!", ""))
    if err != nil {
        panic(err)
    }
    // Do something useful
}
```

### Options
The following options could be used to customize the tracing and metrics behavior:
- `WithTracerProvider(provider)`: Specifies a custom tracer provider. By default, the global OpenTelemetry tracer provider is used.
- `WithMeterProvider(provider)`: Specifies a meter provider to use for recording metrics. If none is specified, metrics are not recorded.

Those options are passed as argument to the `neo4j_tracing.NewNeo4jTracer()` function.

## Traces

Driver, session, transaction and query calls produce client spans named `neo4j.<Operation>` (for example `neo4j.Run` or `neo4j.BeginTransaction`). Result calls that read from the server (`Collect`, `Single`, `Consume`) produce internal child spans. The span names are specific to this library; the attributes use the names from the OpenTelemetry database semantic conventions:

| Attribute | Description |
|-----------|-------------|
| `db.system.name` | Always `neo4j` |
| `db.operation.name` | The operation, identical to the metric attribute |
| `db.namespace` | Database name, when the session sets one |
| `server.address` | Host from the connection URI. `server.port` is not set. |
| `db.query.text` | Cypher text, on query spans |
| `error.type`, `db.response.status_code` | On failure; the status code is only present for errors returned by the server |

For a transaction function that ran out of retries, the status code is that of the last server error.

Neo4j-specific attributes use the `db.neo4j.` prefix: access mode, fetch size, bookmarks, and the attempt number on retry events.

### Query spans cover the whole result

A query span stays open until the result is finished: read to the end, collected, consumed, or failed. Its duration therefore includes streaming the rows, not only the time until the server answered. The duration metric still measures only the call itself.

When the result finishes, the span gets what the server reports about the query:

| Attribute | Description |
|-----------|-------------|
| `db.response.returned_rows` | Rows the caller read |
| `db.namespace`, `server.address`, `server.port` | The database and cluster member that actually ran the query, replacing the values known at the start |
| `db.neo4j.query.type` | `r`, `rw`, `w` or `s` |
| `db.neo4j.result.available_after_ms`, `db.neo4j.result.consumed_after_ms` | Server-side timings, to compare with the span's client-side duration |

Server notifications, such as performance warnings, become `neo4j.notification` span events with the status, severity, classification and description.

A result the caller has not read to the end when the next query starts on the same session or transaction, or when the session or transaction closes, is ended at that point. The driver buffers the previous result when a new query starts. That span is marked `db.neo4j.result.abandoned=true` and carries the rows read so far, which makes forgotten `Consume` calls and early `break`s visible.

## Enable metrics
Metrics can be enabled by passing a `WithMeterProvider` option to the `NewNeo4jTracer` function:

```go
package main

import (
    "github.com/neo4j/neo4j-go-driver/v6/neo4j"
    neo4j_tracing "github.com/collibra/go-neo4j-tracing"
    sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

func main() {
    // Set up your meter provider (e.g., with an OTLP exporter)
    mp := sdkmetric.NewMeterProvider()
    defer mp.Shutdown(context.Background())

    driverFactory := neo4j_tracing.NewNeo4jTracer(
        neo4j_tracing.WithMeterProvider(mp),
    )

    dbUri := "neo4j://localhost"
    driver, err := driverFactory.NewDriver(dbUri, neo4j.BasicAuth("neo4j", "letmein!", ""))
    if err != nil {
        panic(err)
    }
    // Do something useful
}
```

### Available metrics

#### Core metric (recorded for every operation)

| Metric | Type | Description |
|--------|------|-------------|
| `db.client.operation.duration` | Float64Histogram (seconds) | Client-side duration of each operation |

Attributes: `db.system.name="neo4j"`, `db.operation.name`, `db.namespace`, `server.address`, and on failure `error.type` and `db.response.status_code`.

The histogram's count is the number of operations, and filtering on `error.type` gives the failed ones, so there are no separate count metrics. `error.type` is the Neo4j status code (for example `Neo.ClientError.Statement.SyntaxError`) when the server returned one, and the Go error type otherwise. `db.response.status_code` is only present when the server returned a status code.

#### ResultSummary metrics

Recorded once per result, when the result is finished: on `Consume()`, `Single()` or `Collect()`, when `Next()` / `NextRecord()` return false, or when a `Records()` loop runs to the end. Breaking out of a loop early records nothing.

Counters are only recorded when the value is greater than zero, so a counter series appears after its first positive value.

| Metric | Type | Description |
|--------|------|-------------|
| `db.client.result.available_after` | Float64Histogram (seconds) | Server-side time until result was available |
| `db.client.result.consumed_after` | Float64Histogram (seconds) | Server-side time to consume result |
| `db.client.result.nodes_created` | Int64Counter | Cumulative nodes created |
| `db.client.result.nodes_deleted` | Int64Counter | Cumulative nodes deleted |
| `db.client.result.relationships_created` | Int64Counter | Cumulative relationships created |
| `db.client.result.relationships_deleted` | Int64Counter | Cumulative relationships deleted |
| `db.client.result.properties_set` | Int64Counter | Cumulative properties set |
| `db.client.result.labels_added` | Int64Counter | Cumulative labels added |
| `db.client.result.labels_removed` | Int64Counter | Cumulative labels removed |
| `db.client.result.indexes_added` | Int64Counter | Cumulative indexes added |
| `db.client.result.indexes_removed` | Int64Counter | Cumulative indexes removed |
| `db.client.result.constraints_added` | Int64Counter | Cumulative constraints added |
| `db.client.result.constraints_removed` | Int64Counter | Cumulative constraints removed |
| `db.client.result.system_updates` | Int64Counter | Cumulative system updates |

#### Session lifecycle metrics

| Metric | Type | Description |
|--------|------|-------------|
| `db.client.session.count` | Int64Counter | Total sessions created |
| `db.client.session.active` | Int64UpDownCounter | Currently active sessions |

Attributes: `db.system.name="neo4j"`, `server.address`.

#### Transaction lifecycle metrics

| Metric | Type | Description |
|--------|------|-------------|
| `db.client.transaction.count` | Int64Counter | Total transactions started |
| `db.client.transaction.commit.count` | Int64Counter | Committed transactions |
| `db.client.transaction.rollback.count` | Int64Counter | Rolled back transactions |

Attributes: `db.system.name="neo4j"`, `db.namespace`, `server.address`.
