# MedEdge Lab — software-only prototype
Synthetic engineering demonstration, not for patient care. Requires Docker Desktop with Compose and internet for initial image/dependency downloads. No hardware or separate web backend needed.

## Run (Windows PowerShell)
Extract ZIP, open a terminal in this folder, run `docker compose up --build`. Open http://localhost:8080 after services start. Kafka may take time to initialize. `docker compose logs -f edge` shows local processing and synchronization. Stop with Ctrl+C or `docker compose down`. Named volumes preserve the edge queue and Kafka log. `docker compose down -v` deletes demo data.

## Architecture
Python generates three virtual patient streams and runs a deliberately simple demo rule. It writes each event to SQLite before a separate thread publishes to Kafka. The thread deletes a queued event only after broker acknowledgment. Spring Boot consumes Kafka events, deduplicates recent event IDs in memory, computes a rolling five-reading average and serves a REST endpoint and static dashboard. No Python web server. Kafka is infrastructure, not another application backend.

## Acceptance tests (expected, not measured)
1. Open dashboard; three patients should appear. P102 periodically produces a synthetic test alert.
2. Run `docker compose logs -f edge` in another terminal. LOCAL messages should continue throughout.
3. Run `docker compose stop kafka`. After several seconds dashboard should mark readings stale. Local generation continues. Inspect pending count with `docker compose exec edge python -c "import sqlite3; print(sqlite3.connect('/data/buffer.db').execute('SELECT COUNT(*) FROM pending').fetchone())"`.
4. Run `docker compose start kafka`. Pending count should decline and dashboard resume. This simulates broker unavailability, not physical network failure.
5. For network isolation, run `docker network ls`, identify the Compose default network, then `docker network disconnect NETWORK $(docker compose ps -q edge)` and reconnect with `docker network connect NETWORK $(docker compose ps -q edge)` (replace NETWORK). These commands use PowerShell subexpressions or Bash command substitution. Edge must have no alternate path to Kafka.
6. `docker compose stats` is not required; use `docker stats` for resource usage.

## Limitations and next steps
No trained AI, MQTT, Flink, FHIR, federated learning, DP, secure aggregation, authentication or TLS yet. Spring Boot rolling average is a temporary substitute for Flink; it is count-based, not event-time windowing. Add MQTT bridge, Flink Kafka source/sink and move analytics there; then use labelled ECG data and a validated research model, and simulate federated training. Dashboard state is in-memory and resets on backend restart; Kafka offsets persist, so historical state is not automatically rebuilt. Deduplication is bounded and not durable; delivery is at least once, not exactly once. SQLite queue has no size limit. Single broker is not highly available. Localhost dashboard only; do not expose this demo or use real patient data. Docker build and integration have not been executed in the authoring environment.
