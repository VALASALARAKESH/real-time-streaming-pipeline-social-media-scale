# Real-Time Streaming Pipeline at Social Media Scale

> Distributed streaming system design | Kafka · Flink · Avro · Schema Registry · Redis · Cassandra · S3 · Snowflake

An educational architecture for a hypothetical social platform spanning Facebook-, Instagram- and WhatsApp-like products plus mobile and web telemetry. This is not a claim about Meta's actual systems. The repository combines a reference architecture with a runnable, small-scale Python simulation and operational design notes.

## Architecture

![Original reference architecture](assets/architecture.png)

Original supplied diagram preserved without redesign; see [technical review](docs/technical-review.md) for differences between the diagram and written walkthrough. The source image remains in `assets/architecture-original.webp`.

```mermaid
flowchart LR
  P[Product services / SDKs] --> K[Kafka product topics]
  R[Avro Schema Registry] -. compatibility .-> P
  R -. decoding .-> V[Validation and routing]
  K --> V
  V --> Q[Restricted quarantine]
  V --> C[Canonical events topic]
  C --> M[Flink metrics job]
  C --> S[Flink session job]
  C --> F[Flink feature job]
  C --> I[Independent search job]
  C --> A[Raw archive S3]
  M --> D[Redis dashboards]
  S --> L[S3 Parquet]
  L --> W[Snowflake]
  F --> O[Cassandra feature store]
  I --> E[Elasticsearch]
  H[Checkpoint / savepoint storage] -. state .-> M
  H -. state .-> S
  H -. state .-> F
```

## Requirements and assumptions

| Requirement | Design objective |
|---|---|
| Volume | 10B+ events/day baseline, 1M/s sustained sizing case, 10M/s burst |
| Latency | Dashboard <60s, ML target 5s, warehouse <1h |
| Schema | 200+ evolving event types, common Avro envelope |
| State | 30-minute inactivity sessions, event-time windows |
| Reliability | Replayable input, recoverable state, sink-specific exactly-once effects |
| Deployment | Isolated shadow outputs and controlled cutover |

## Architecture walkthrough

1. **Ingestion:** product-specific Kafka topics and event_type header support independent retention and scaling. Stable product-scoped user keys maintain append ordering per partition. The envelope also contains event_type as the authoritative payload field; validate header agreement. Hash skew and hot users must be measured. Keep product boundaries and privacy controls.
2. **Schema:** a common Avro envelope supports new event types with string-valued properties. V2 adds nullable device_type with a default; typed payload evolution is a separate contract. FULL_TRANSITIVE compatibility checks both directions across history; semantic checks still need CI. Route invalid raw events to restricted quarantine durably. Use a canonical topic after validation to fan out; this is an explicit refinement of the reference.
3. **Processing:** independent Flink jobs consume permitted canonical events with event-time watermarks, idleness detection, bounded deduplication state, and appropriate late-event policies. Session windows use 30-minute inactivity gaps per product/user. Metrics use minute windows with periodic early updates if needed. Finalized sessions require watermark progression; sub-minute dashboards cannot wait for session close. A late event that joins sessions requires correcting prior summaries. ML features use windowed engagement counts and point-in-time history; cumulative counts in the local demo are simpler.
4. **Serving:** dashboards read versioned aggregates in Redis, feature clients read Cassandra (DynamoDB is an alternative in the written solution), warehouse jobs write checkpoint-committed Parquet or a transactional table format to S3 and load Snowflake through idempotent manifests/merge. Airflow schedules batch maintenance. Search indexing and alerting run separately. Grafana/Prometheus track freshness and lag.
5. **Recovery:** store checkpoint state and offsets durably, use Kafka transactions for compatible Kafka sinks and deterministic/versioned outputs elsewhere. Independent jobs isolate most sink backpressure. See [operations](docs/operations.md) for savepoints, shadow deployment, replay and regional failure handling.

## Sample event

```json
{"event_id":"e3","product":"instagram","user_id":"u2","event_type":"story_view","event_ts_ms":1767225630000,"device_type":"mobile","properties":{}}
```

All example identifiers and events are synthetic; no message content or personal data is used.

## Capacity planning

10B/day averages 115,741/s, not 1M/s. At 1 KB/event and seven-day retention, 10B/day is 70 TB logical or 210 TB with three replicas; sustaining 1M/s all day needs 604.8 TB logical or 1.8144 PB replicated for seven days. At 10M/s burst, ingress is 10 GB/s before overhead and replication. Topic partition counts are assumptions, not benchmarks. See [capacity and technical review](docs/technical-review.md).

## Run the local demo

Python 3.10+; no third-party dependencies. From repository root:

```bash
python src/simulate.py examples/events.jsonl --output examples/output.json
python -m unittest discover -s tests -v
```

Use `--db demo.db` to persist offsets and accepted events across executions. Inputs must be immutable per source filename and line number; use a new name for a new file. The simulator uses independent consumer cursors, validates events, suppresses repeated product/event IDs, quarantines malformed records and conflicting identities (retaining first accepted copy), and commits output and cursor atomically. A deliberately slow warehouse consumer demonstrates isolation. It computes provisional session summaries by sorting bounded event history, not live Flink state or watermark behavior. `examples/output.json` contains actual synthetic execution results. See [validation scope](docs/validation.md).

## Repository layout

- `assets/`: original architecture, PNG and WebP.
- `schemas/`: Avro envelope v1 and v2.
- `config/`: illustrative topology and topic settings, not deployable infrastructure.
- `examples/`: synthetic input, example event and local output.
- `src/`, `tests/`: runnable local simulator and tests.
- `sql/`: proposed warehouse query templates.
- `docs/`: operations, technical review and validation scope.

## Production deployment checklist

Provision authenticated Kafka and Schema Registry, register schemas, benchmark topic/partition capacity and hot keys, deploy separate Flink jobs with stable UIDs and durable state, configure transactional/versioned sinks, validate event-time and late-event handling, add data governance, test replay and failure injection, then measure latency and availability under sustained/burst traffic. No Kafka/Flink deployment or distributed performance test has been performed by this package.

## References and attribution

- User-supplied *Real-Time Streaming Pipeline at Social Media Scale* challenge, solution walkthrough and original reference architecture (educational source; confirm redistribution rights before publishing).
- [Apache Flink: fault tolerance](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/fault_tolerance/)
- [Apache Flink: savepoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/savepoints/)
- [Confluent Schema Registry: serializers and subject strategies](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html)
- [Confluent Schema Registry: compatibility](https://docs.confluent.io/platform/current/schema-registry/schema_registry_onprem_tutorial.html)

## Key takeaway

At social-media scale, the hard part is not simply ingesting events. It is keeping independent consumers reliable, evolving contracts safely, and making replay and recovery predictable without corrupting shared data products.
