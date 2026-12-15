# Review of supplied reference

The provided diagram uses Cassandra for feature storage; the written walkthrough uses DynamoDB and also mentions InfluxDB. Choose Cassandra as the reference diagram's canonical feature store and DynamoDB as an alternative. Grafana is a dashboard/monitoring option. The diagram also includes search indexing and an alert engine; these are optional isolated consumers. The diagram's direct one-to-one links are illustrative: all permitted products can feed each applicable independent processing job, not just one consumer each.

| Reference claim | Engineering interpretation |
|---|---|
| 10B/day and sustained 1M/sec | 10B/day averages 115,741/sec; continuous 1M/sec is 86.4B/day. Size both separately. |
| 70 TB per topic in seven days | At 10B total daily events, 1 KB/event, seven days is 70 TB total logical bytes before replicas; RF3 = 210 TB if all retain seven days. |
| 3000 partitions × 1000 events/sec | Hypothetical 3M/sec, below 10M/sec burst; 4000 partitions including mobile/web still insufficient at that assumed rate. Partition counts require throughput tests, skew and recovery analysis. |
| Ordering by user | Kafka ordering is per partition append order, not global or event-time order. Product-local identity is not a universal cross-product ID. |
| Exactly-once across all sinks | Requires sink-specific commit/idempotency, durable input, deterministic identity and replay limits. |
| 30s checkpoints lose up to 30s | Recovery replays from checkpoint; no fixed loss bound. |
| Checkpoint overhead 50ms / 15% | Not verified; benchmark under realistic state sizes and failures. |
| Rebalancing fixes slow consumer | Rebalance redistributes assignments on group changes; does not fix slow storage. |
| Savepoint deploy is zero downtime | Ingestion can continue while output is paused. Shadow deployment and fenced promotion address serving continuity. |
| Async replication with five-minute loss | Conflicts with unconditional zero loss. Treat RPO/RTO as explicit design objectives. |
| 7-day replay | Mobile/web retention is three days in supplied diagram; archive required for complete replay. |

## Capacity (decimal units, 1 KB per event, no compression)

| Scenario | Per day | Seven-day logical | Seven-day RF3 |
|---|---:|---:|---:|
| 10B/day | 10 TB | 70 TB | 210 TB |
| 1M/s all day | 86.4 TB | 604.8 TB | 1814.4 TB |

At 10M/s burst, ingress is 10 GB/s before replication; a 10-minute burst produces 6 TB. If capacity is only 1M/s during that burst, backlog grows by 5.4 billion events. After the burst, extra service capacity above live ingress is required to catch up. Include output topics, checkpoint storage, protocol overhead, compression, headroom, cross-region replication and retention differences in a real sizing model.
