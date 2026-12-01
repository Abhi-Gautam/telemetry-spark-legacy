# telemetry-spark-legacy

Reference implementation for the Lucid-style telemetry migration demo. **All data is synthetic**: vehicle IDs look like `SYN-R02-V001`, coordinates are invented and nothing maps to a real VIN, customer or location.

One Scala 2.13 / Spark 3.5 application hosts 21 telemetry jobs. They share ingestion, schema, dedupe and latest-state code and read one Kafka topic (`telemetry.raw.v1`). Their outputs go to mock OTA, Service and Warranty consumers.

This repo is the **maintainer-controlled reference** for the Rust port in [telemetry-rust-processors](https://github.com/Abhi-Gautam/telemetry-rust-processors). Ported jobs must match the expected outputs pinned here.

## Jobs

| ID | Job | Consumer | Migration state |
|----|-----|----------|-----------------|
| M01 | ota_campaign_status | OTA | merged first port |
| R01 | ota_failure_reasons | OTA | ready |
| R02 | charge_energy_by_session | Service | ready |
| R03 | charger_type_normalization | Service | ready |
| R04 | charge_duration | Service | ready |
| R05 | battery_12v_rollups | Service | ready |
| R06 | trip_distance | Service | ready |
| R07 | tire_pressure_units | Service | ready |
| R08 | diagnostic_severity | Service | ready |
| R09 | connectivity_heartbeats | Service | ready |
| R10 | software_version_inventory | OTA | ready |
| H01 | ota_attempt_reconciliation | OTA | owner decision: OTA release owner |
| H02 | battery_health_threshold | Warranty | owner decision: warranty policy |
| H03 | diagnostic_suppression | Service | owner decision: service engineering |
| H04 | cold_charge_alerts | Service | owner decision: customer experience |
| H05 | maintenance_interval | Service | owner decision: service policy |
| H06 | battery_warranty_utilization | Warranty | owner decision: warranty finance |
| H07 | coarse_region_aggregation | Service | owner decision: privacy officer |
| H08 | fleet_cohort_routing | OTA | owner decision: release management |
| H09 | diagnostic_payload_translation | Service | owner decision: diagnostics platform |
| H10 | historical_delivery_reconciliation | Warranty | owner decision: delivery operations |

Each H job pins today's Spark behaviour and states the open business question in a `OWNER DECISION` comment.

## Layout

```
tools/gen_events.py      deterministic synthetic event generator (255 events, 21 jobs)
fixtures/<JOB>.jsonl     per-job edge cases: late, duplicate, out-of-order, unit and version variants
fixtures/all-events.jsonl  the full bounded stream that is seeded into Kafka
expected/<JOB>.jsonl     Spark output for the full stream
expected/cases/<JOB>.jsonl  Spark output for the job's own fixture
src/main/scala/demo/telemetry/core   shared schema, IO (file + Kafka), dedupe/latest helpers
src/main/scala/demo/telemetry/jobs   the 21 jobs
```

## Run

Requires JDK 17, sbt 1.10 and Python 3.

```bash
python3 tools/gen_events.py                                   # regenerate fixtures (deterministic)
sbt "runMain demo.telemetry.Main reference --fixtures fixtures --out expected"
sbt "runMain demo.telemetry.Main run --job R02 --file fixtures/R02.jsonl --out out/R02.jsonl"
# bounded Kafka replay, one output topic per job
sbt "runMain demo.telemetry.Main kafka-run --bootstrap localhost:9092 --topic telemetry.raw.v1 --out-prefix spark.out."
```

CI regenerates the fixtures and expected outputs and fails if either differs from what is committed.
