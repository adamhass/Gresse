# Gresse

Geo-replicated Stateful Serverless for the Edge.

Gresse lets an application define its state as a custom CRDT, then run that CRDT as a replicated server. The application owns the data type and merge semantics. Gresse owns the replica runtime: HTTP client requests, peer-to-peer delta synchronization, membership discovery, and object-storage-backed bootstrap state.

## SEC_2026 Branch
Checkout the SEC_2026 branch to view all the results, experiments and code that were used for the SEC 2026 Paper.

## Usage

Define a custom CRDT by implementing the `CRDT` trait:

```rust
use gresse::crdt::{CRDT, DeltaGroup};
use gresse::dots::DotSet;
use gresse::prelude::Pid;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MyCrdt {
    pid: Pid,
    version_vector: DotSet,
}

impl CRDT for MyCrdt {
    type Delta = MyDelta;
    type Query = MyQuery;
    type Mutation = MyMutation;
    type ClientResponse = MyResponse;
    type Error = MyError;

    fn query(&self, query: Self::Query) -> Self::ClientResponse {
        // Read local state.
    }

    fn set_pid(&mut self, pid: Pid) {
        self.pid = pid;
    }

    fn mutate(&mut self, mutation: Self::Mutation) -> Self::ClientResponse {
        // Apply a local mutation and record the corresponding delta.
    }

    fn get_version_vector(&self) -> &DotSet {
        &self.version_vector
    }

    fn get_delta(&self, version_vector: &DotSet) -> (DeltaGroup<Self::Delta>, u16, u16) {
        // Return deltas newer than the supplied version vector.
    }

    fn merge_delta_group(&mut self, delta: DeltaGroup<Self::Delta>) -> (u16, u16) {
        // Merge remote deltas into local state.
    }
}
```

Deploy it by running a `Replica<Crdt>`:

```rust
use gresse::replica::Replica;

#[tokio::main]
async fn main() {
    let crdt = MyCrdt::new();
    let handle = Replica::new(crdt).await;

    handle.join_handle.await.expect("replica task failed");
}
```

`Replica::new` generates a fresh replica PID, reads configuration from environment variables, starts the HTTP server, starts the internal replication server, joins membership through object storage, loads persistent state when available, and begins synchronizing with other replicas.

## Logging

Gresse now uses the standard `log` facade with `env_logger`.

Initialize logging once near process startup:

```rust
gresse::logging::init();
```

The crate default is compile-time `info` logging. You can select a different compile-time max level with Cargo features:

```sh
cargo test --no-default-features --features log-level-debug
cargo run --no-default-features --features log-level-trace
```

At runtime, `GRESSE_LOG` can further filter output within that compile-time ceiling:

```sh
GRESSE_LOG=debug cargo test --test basic_integration -- --nocapture
```

## Required Config

Gresse reads runtime configuration from environment variables.

| Variable | Meaning |
| --- | --- |
| `GRESSE_ADDR` | IP address this replica binds to. |
| `GRESSE_ADVERTISE_ADDR` | Optional routable IP published to peers. Defaults to `GRESSE_ADDR`; set it when binding a wildcard/local address behind NAT or a tunnel. |
| `GRESSE_HTTP_PORT` | HTTP port for client query and mutation requests. |
| `GRESSE_INTERNAL_PORT` | Internal replication port for peer-to-peer replica traffic. |
| `GRESSE_PERSISTENT_REPLICA_PATH` | Object path for the serialized persistent CRDT state. |
| `GRESSE_MEMBERSHIP_DIRECTORY_PATH` | Object-storage directory prefix used for replica membership descriptors. |

Optional configuration:

| Variable | Default | Meaning |
| --- | --- | --- |
| `GRESSE_OBJECT_STORAGE_LOCAL_DIR` | unset | Shared local directory used as the storage backend. When set, Gresse uses the local filesystem instead of S3/MinIO. |
| `GRESSE_OBJECT_STORAGE_REGION` | `us-east-1` | Object storage region for S3-compatible backends. |
| `GRESSE_OBJECT_STORAGE_BUCKET` | `gresse` | Object storage bucket name for S3-compatible backends. |
| `GRESSE_OBJECT_STORAGE_URL` | unset | Custom object-storage endpoint URL. Set this for S3-compatible stores such as MinIO. Leave it unset for AWS S3. |
| `GRESSE_OBJECT_STORAGE_ACCESS_KEY` | unset | Optional explicit access key. |
| `GRESSE_OBJECT_STORAGE_SECRET_KEY` | unset | Optional explicit secret key. |
| `GRESSE_OBJECT_STORAGE_SESSION_TOKEN` | unset | Optional explicit session token for temporary credentials. |
| `GRESSE_SYNC_INTERVAL_MS` | `1000` | Interval between replica delta synchronization ticks. |
| `GRESSE_GC_INTERVAL_MS` | `60000` | Base interval between garbage-collection attempts. |
| `GRESSE_OBJECT_STORAGE_DISCOVERY_INTERVAL_MS` | `1000` | Object storage discovery interval. |
| `GRESSE_DURABLE` | `false` | Enables local durable replay logging when set to `true`/`1`. |
| `GRESSE_DURABILITY_PATH` | unset | Append-only local durability journal path. Required when `GRESSE_DURABLE` is enabled. |
| `GRESSE_REPLICA_NETWORK_LATENCY_MS` | `0` | Fixed one-way latency added before each replica-to-replica send. |
| `GRESSE_REPLICA_NETWORK_LATENCY_JITTER_MS` | `0` | Uniform jitter applied around `GRESSE_REPLICA_NETWORK_LATENCY_MS`. |

Authentication options:
- Explicit Gresse credentials via `GRESSE_OBJECT_STORAGE_ACCESS_KEY`, `GRESSE_OBJECT_STORAGE_SECRET_KEY`, and optionally `GRESSE_OBJECT_STORAGE_SESSION_TOKEN`.
- Standard AWS environment variables such as `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`.
- Shared AWS profiles via `AWS_PROFILE` together with `~/.aws/credentials` and `~/.aws/config`.
- AWS metadata-based providers already supported by `object_store`, such as EC2 instance roles, ECS task roles, and web-identity credentials.

Example for local MinIO:

```sh
export GRESSE_ADDR=0.0.0.0
export GRESSE_HTTP_PORT=9090
export GRESSE_INTERNAL_PORT=8080
export GRESSE_OBJECT_STORAGE_URL=http://localhost:9000
export GRESSE_OBJECT_STORAGE_REGION=us-east-1
export GRESSE_OBJECT_STORAGE_BUCKET=gresse
export GRESSE_OBJECT_STORAGE_ACCESS_KEY=minioadmin
export GRESSE_OBJECT_STORAGE_SECRET_KEY=minioadmin
export GRESSE_PERSISTENT_REPLICA_PATH=replicas/app-state.json
export GRESSE_MEMBERSHIP_DIRECTORY_PATH=membership
```

Example for a shared local filesystem directory:

```sh
export GRESSE_ADDR=0.0.0.0
export GRESSE_HTTP_PORT=9090
export GRESSE_INTERNAL_PORT=8080
export GRESSE_OBJECT_STORAGE_LOCAL_DIR=/tmp/gresse-shared-store
export GRESSE_PERSISTENT_REPLICA_PATH=replicas/app-state.json
export GRESSE_MEMBERSHIP_DIRECTORY_PATH=membership
```

Start multiple replicas with the same `GRESSE_OBJECT_STORAGE_LOCAL_DIR`, `GRESSE_PERSISTENT_REPLICA_PATH`, and `GRESSE_MEMBERSHIP_DIRECTORY_PATH` values and they will discover each other through that shared directory just as they would through MinIO.

Example for AWS S3 with a shared AWS profile:

```sh
export AWS_PROFILE=gresse-experiment

export GRESSE_ADDR=0.0.0.0
export GRESSE_HTTP_PORT=9090
export GRESSE_INTERNAL_PORT=8080
export GRESSE_OBJECT_STORAGE_REGION=eu-north-1
export GRESSE_OBJECT_STORAGE_BUCKET=gresse
export GRESSE_PERSISTENT_REPLICA_PATH=experiment1/persistent.json
export GRESSE_MEMBERSHIP_DIRECTORY_PATH=experiment1/membership
```

With that setup, Gresse will read credentials from your normal AWS profile files instead of storing secrets in the repository.

## Local Durability

Replicas are non-durable by default. If you enable durability, Gresse stores a local snapshot and an append-only journal containing:
- local mutations and delta groups for remote merges, written before they are applied
- GC markers, including the stable frontier and departed replica IDs, written before local or observed GC is applied

GC appends its marker without replacing the local snapshot or truncating the journal. This reduces local disk work during GC at the cost of a larger journal and slower recovery. On restart, the replica loads the snapshot and replays mutations, delta groups, and GC markers in order before joining the cluster. Locally initiated GC still writes the shared snapshot to object storage.

Example:

```sh
export GRESSE_DURABLE=true
export GRESSE_DURABILITY_PATH=./results/replica-9090.journal
```

## Local MinIO For Integration Tests

The repository includes [docker-compose.minio.yml](/Users/adam/Dev/Gresse/docker-compose.minio.yml) for a local MinIO deployment that automatically creates the `gresse-integration` bucket used by the integration test.

Start it with:

```sh
docker compose -f docker-compose.minio.yml up -d
```

Run the MinIO-backed integration test with:

```sh
cargo test --test basic_integration -- --nocapture
```

Optional overrides for non-default MinIO settings:

```sh
export GRESSE_TEST_MINIO_URL=http://127.0.0.1:9000
export GRESSE_TEST_MINIO_REGION=us-east-1
export GRESSE_TEST_MINIO_BUCKET=gresse-integration
export GRESSE_TEST_MINIO_ACCESS_KEY=minioadmin
export GRESSE_TEST_MINIO_SECRET_KEY=minioadmin
```

## Membership And Bootstrap

On startup, each replica writes an empty membership descriptor into `GRESSE_MEMBERSHIP_DIRECTORY_PATH`. The descriptor file name encodes:

```text
UUID,ip:port,epoch
```

After writing its descriptor, the replica lists the membership directory and begins connecting to discovered peers asynchronously.

The replica also reads `GRESSE_PERSISTENT_REPLICA_PATH` from object storage. If a persistent CRDT exists and its epoch is at least as new as the maximum membership epoch, the replica installs that state before running. If no persistent CRDT exists, the replica writes its current initial state to that path and continues.

## Client Requests

The HTTP server accepts JSON-serialized `CRDTClientRequest<T>` values:

```rust
use gresse::crdt::CRDTClientRequest;

CRDTClientRequest::<MyCrdt>::Query(my_query);
CRDTClientRequest::<MyCrdt>::Mutation(my_mutation);
```

Queries are served directly from local state. Mutations are applied by the replica and then propagated to peers through delta synchronization.

## Examples

The examples directory contains two examples: 
1. vector_db: A Vector DB implemented as a CRDT, which is a work-in-progress thing you are recommended to ignore for now.
2. bench_function: A simple, static CRDT used for benchmarking.

The `dots.rs` file contains some additional structures we provide for implementing *causal CRDTs*.

## Optional HTTP handler timing

`--features http-timing` exposes `gresse::http_timing` callbacks for local
performance diagnostics. The feature is off by default. Applications install a
monotonic nanosecond clock (`fn() -> u64`) and a nonblocking, non-panicking sink
(`fn(Record)`), then explicitly call `enable()` after warm-up drains. Gresse does
not allocate a recorder, perform per-request logging, or change HTTP payloads.
A span lives in its async handler, so it remains valid across Tokio worker moves.
Compatible comparison servers can use the public `Span`/`Boundary` API with the
same clock, sink and gate. Move the span into dispatched work and return it to
the handler before encoding; call `complete()` after constructing the response.
Dropping a span publishes an incomplete record. Lock boundaries should bracket
the actual lock call in the worker, so blocking-pool queueing is not lock wait.

Query records contain handler entry, body collected, request decoded, read-lock
requested/acquired, query returned, encoding started/completed and response ready.
The response-ready timestamp precedes Hyper's actual socket write. HTTP header
parsing and scheduling before handler entry, and transport/client work after
handler return, are outside these spans. Mutation handlers are identified but
have no query read-lock timestamps. `complete` means a response was constructed,
not that the application's response indicates success. Decode errors and dropped
handler futures publish incomplete records; unset boundaries remain zero.

Call `disable()` to close admission atomically, then wait for `in_flight() == 0`
with an application-defined timeout before reading/exporting the sink. Spans
remain in flight until their callback finishes, including serialization after
the CRDT lock is released. Runtime enable/disable does not reset application
buffers; capacity, overflow, matching and validity remain the sink's responsibility.

The local test verifies lock waiting against a deliberately held writer, response
correctness, disabled capture, malformed requests, incomplete-span publication,
and spans moved through another thread while admission closes:

```sh
cargo test --locked --offline --lib --features http-timing http_timing
```
