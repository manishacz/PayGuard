# PayGuard
 
> An event-driven payments platform with real-time fraud monitoring, built to be correct under failure:
> no double charges, no lost events, an immutable audit trail, and alerts that survive crashes and outages.
 
![Java 21](https://img.shields.io/badge/Java-21-orange)
![Spring Boot 4.2](https://img.shields.io/badge/Spring%20Boot-4.2-6DB33F)
![PostgreSQL 19](https://img.shields.io/badge/PostgreSQL-19-336791)
![Kafka 4.3](https://img.shields.io/badge/Kafka-4.3%20(KRaft)-231F20)
![Redis 7](https://img.shields.io/badge/Redis-7-DC382D)
 
**Status:** Phase 1 (ledger core) and Phase 2 (event-driven outbox + fraud monitoring) are complete and tested.
Phase 3 (AI case agent with human approval) and Phase 4 (cloud deployment, CI, load testing) are planned. See the [roadmap](#roadmap).
 
---
 
## What it does
 
PayGuard is two Spring Boot microservices that move money safely and watch for suspicious behaviour:
 
| Service | Port | Responsibility |
| :--- | :--- | :--- |
| **payment-service** | 8080 | Idempotent double-entry transfers, immutable ledger, transactional outbox, relay to Kafka |
| **fraud-service** | 8081 | Idempotent Kafka consumer, three Redis-backed detection rules, alert storage, alert relay and read API |
 
A transfer is committed atomically in PostgreSQL. A relay publishes it to Kafka. fraud-service scores it against
event-time sliding windows and raises at most one alert per rule per burst, which it also publishes to Kafka.
 
---
 
## Architecture
 
```mermaid
flowchart LR
    C[Client] -->|POST /api/v1/transfers<br/>Idempotency-Key| P[payment-service :8080]
    P -->|"one transaction:<br/>ledger + balances + outbox row"| PDB[(PostgreSQL<br/>payguard)]
    P -->|"outbox relay<br/>(polls, publishes, marks)"| K1{{"Kafka<br/>payments.transfers.completed"}}
    K1 -->|"manual ack<br/>after commit"| F[fraud-service :8081]
    F <-->|"Lua sliding windows<br/>+ cooldowns"| R[(Redis)]
    F -->|"one transaction:<br/>processed_events + fraud_alerts"| FDB[(PostgreSQL<br/>fraud)]
    F -->|"alert relay"| K2{{"Kafka<br/>fraud.alerts.raised"}}
    K1 -.->|"poison records"| DLT{{"payments.transfers.completed.DLT"}}
    R2[Reviewer / Phase 3 agent] -->|GET /api/v1/alerts| F
```
 
### From a transfer to an alert
 
1. The client sends `POST /api/v1/transfers` with an `Idempotency-Key`.
2. payment-service claims the key, locks both accounts in a fixed order, moves the money, appends one DEBIT and one CREDIT
   ledger entry, writes a `TRANSFER_COMPLETED` outbox row, and marks the key COMPLETED, all in **one database transaction**.
3. The outbox relay publishes unpublished rows to `payments.transfers.completed`, keyed by sender, and marks them published.
4. fraud-service consumes the event. In one transaction it records the event id, runs the rules, and stores any alerts.
5. Only after that commit does it acknowledge the Kafka offset.
6. Its alert relay publishes new alerts to `fraud.alerts.raised`. A reviewer (or, in Phase 3, an AI agent) reads them via the API.
 
---
 
## Key engineering decisions
 
| Concern | Decision | Why |
| :--- | :--- | :--- |
| **Money** | `BIGINT` minor units (paise/cents); never floating point. Percentages use exact integer arithmetic | No rounding drift, no overflow surprises |
| **Ledger** | Exactly one DEBIT and one CREDIT per transfer, enforced by `UNIQUE (transfer_id, entry_type)`; a trigger rejects UPDATE and DELETE | Conservation of money is checkable at any time; corrections are new entries, never edits |
| **Deadlocks** | `SELECT ... FOR UPDATE ... ORDER BY id` on both accounts, in the database's own order | A→B and B→A queue instead of deadlocking (verified: naive locking deadlocks, ordered locking does not) |
| **Idempotency** | Key claimed in its own short transaction, completed inside the business transaction, marked FAILED after rollback | Retries are safe, concurrent duplicates get 409, a failed attempt can be retried |
| **Event delivery** | Transactional outbox + polling relay, sequential sends, commit only the acknowledged prefix | No dual write; per-account order preserved even when a send fails |
| **Consumer semantics** | At-least-once delivery + idempotent consumer: event id stored in PostgreSQL in the same transaction as the alerts | Duplicates are harmless; a Redis flush cannot cause double processing |
| **Retries** | Blocking `DefaultErrorHandler`; poison records go to a dead-letter topic at once; Redis/database outages retry without limit with capped back-off | A bad record never blocks the stream, an outage never drops events, order is never broken |
| **Detection windows** | Redis sorted sets updated by one atomic Lua script, using each event's own timestamp | Late or out-of-order events give the same answer as in-order ones |
| **Alert spam** | Per-rule, per-account cooldown whose value is the owning event id | A burst yields one alert, and a rolled-back transaction can never swallow one |
| **Service boundaries** | Database per service; services talk only through events; events carry ids and amounts, no PII | Independent schemas, deployable independently |
 
The reasoning, alternatives and trade-offs are written up as decision records in [`docs/adr`](docs/adr):
 
- [ADR-0005](docs/adr/0005-polling-publisher-vs-cdc.md): polling publisher instead of CDC
- [ADR-0006](docs/adr/0006-at-least-once-with-idempotent-consumer.md): at-least-once delivery with idempotent consumers
- [ADR-0007](docs/adr/0007-post-transaction-monitoring-vs-inline-blocking.md): post-transaction monitoring instead of inline blocking
- [ADR-0008](docs/adr/0008-database-per-service.md): database per service
- [ADR-0009](docs/adr/0009-ledger-stays-two-leg.md): the ledger stays two-leg
- [ADR-0010](docs/adr/0010-reconciliation-is-internal-integrity-audit.md): reconciliation scope is an internal integrity audit
 
---
 
## Fraud rules
 
All thresholds are configuration. Amounts are minor units. Windows are measured in **event time**.
 
| Rule | Fires when | Severity | Default cooldown |
| :--- | :--- | :--- | :--- |
| `VELOCITY` | More than **5** transfers from one account inside **60 s** | MEDIUM | 60 s |
| `RAPID_DRAIN` | One transfer takes at least **80 %** of the sender's balance before it (ignored when that balance is under 10,000) | HIGH | 5 min |
| `STRUCTURING` | At least **3** transfers in **24 h** whose amount is within **10 %** below the reporting threshold | HIGH | 1 h |
 
The structuring threshold (`1,000,000`) is an illustrative placeholder, not a regulatory figure. Set your own in
`fraud-service/src/main/resources/application.yml`.
 
---
 
## API reference
 
### payment-service
 
#### `POST /api/v1/transfers`
 
| Header | Required | Notes |
| :--- | :--- | :--- |
| `Idempotency-Key` | yes | Any non-blank string, at most 255 characters. Use a fresh UUID per logical transfer |
| `Content-Type` | yes | `application/json` |
 
```json
{
  "fromAccountId": "cccccccc-cccc-cccc-cccc-cccccccccccc",
  "toAccountId":   "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
  "amount": 90000,
  "currency": "INR"
}
```
 
`amount` is in minor units and must be positive; `currency` is a 3-letter uppercase code that must match both accounts.
 
Success body (`201 Created`, or `200 OK` when an identical request is replayed):
 
```json
{
  "transferId": "5df91539-80e8-4566-ad28-11c7ded32c0e",
  "status": "COMPLETED",
  "fromBalanceAfter": 10000,
  "toBalanceAfter": 90000
}
```
 
| Status | `code` | Meaning |
| :--- | :--- | :--- |
| 201 / 200 | | New transfer / replay of an identical earlier request |
| 400 | `INVALID_REQUEST`, `VALIDATION_ERROR`, `MALFORMED_REQUEST` | Missing or blank key, invalid body, malformed JSON |
| 404 | `ACCOUNT_NOT_FOUND` | A referenced account does not exist |
| 409 | `IDEMPOTENCY_KEY_REUSED`, `REQUEST_IN_PROGRESS`, `CONCURRENT_MODIFICATION` | Same key with a different body; same key still running; optimistic-lock conflict |
| 422 | `INSUFFICIENT_FUNDS`, `CURRENCY_MISMATCH`, `SELF_TRANSFER` | Business rule failed |
| 500 | `INTERNAL_ERROR` | Unexpected error (details are logged, never returned) |
 
Every error uses the same shape: `{ "code", "message", "timestamp", "details": [ { "field", "message" } ] }`.
 
### fraud-service
 
#### `GET /api/v1/alerts`
 
Newest first. Query parameters: `status` (`OPEN`, `APPROVED`, `REJECTED`), `accountId`, `page` (default 0), `size` (default 20, maximum 100).
 
```json
{
  "items": [
    {
      "id": "7b0d8a64-5f31-4a0e-9d38-0c7d4f1e2b99",
      "sourceEventId": "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
      "transferId": "5df91539-80e8-4566-ad28-11c7ded32c0e",
      "accountId": "cccccccc-cccc-cccc-cccc-cccccccccccc",
      "ruleCode": "RAPID_DRAIN",
      "severity": "HIGH",
      "status": "OPEN",
      "details": { "amount": 90000, "balanceBefore": 100000, "percent": 90, "thresholdPercent": 80 },
      "occurredAt": "2026-12-05T17:32:00.187Z",
      "createdAt": "2026-12-05T17:32:00.412Z"
    }
  ],
  "page": 0, "size": 20, "totalElements": 1, "totalPages": 1
}
```
 
An unknown `status` value returns `400`. `GET /actuator/health` reports liveness.
 
---
 
## Event contracts
 
| Topic | Producer | Partitions | Key | Value |
| :--- | :--- | :--- | :--- | :--- |
| `payments.transfers.completed` | payment-service | 3 | `fromAccountId` | `TransferCompleted` v1 JSON |
| `payments.transfers.completed.DLT` | fraud-service | 3 | same as source | the original record plus error headers |
| `fraud.alerts.raised` | fraud-service | 3 | `accountId` | `FraudAlertRaised` v1 JSON |
 
Every record carries the headers `eventId` (the idempotency key for consumers), `eventType` and `schemaVersion`.
Values are plain JSON strings with no framework type headers, so services never share class names.
Consumers ignore unknown fields, so a producer can add fields without breaking them.
 
Full examples: [`docs/contracts/transfer-completed.v1.json`](docs/contracts/transfer-completed.v1.json) and
[`docs/contracts/fraud-alert-raised.v1.json`](docs/contracts/fraud-alert-raised.v1.json).
 
---
 
## Getting started
 
### Prerequisites
 
- Java 21 JDK
- Docker Desktop (or Docker Engine with Compose)
- About 3 GB of free memory for the containers
 
The Maven wrapper is included, so Maven does not need to be installed. On Windows use `mvnw.cmd` in place of `./mvnw`.
 
### 1. Start the infrastructure
 
```bash
docker compose up -d
docker compose ps        # postgres, kafka and redis should all report "healthy"
```
 
This starts PostgreSQL 19, a single-node Kafka 4.3 broker in KRaft mode, and Redis 7. Topic auto-creation is disabled:
each service creates the topics it owns when it starts.
 
If your PostgreSQL volume already existed before the `fraud` database was added, create it once:
 
```bash
docker exec payguard-postgres psql -U payguard -d payguard \
  -c "CREATE USER fraud WITH PASSWORD 'fraud';" -c "CREATE DATABASE fraud OWNER fraud;"
```
 
### 2. Start the services
 
**Start Kafka first**, then payment-service, then fraud-service, each in its own terminal:
 
```bash
cd payment-service && ./mvnw spring-boot:run
cd fraud-service   && ./mvnw spring-boot:run
```
 
Both services run their Flyway migrations on startup. Check `http://localhost:8081/actuator/health`.
 
### 3. Create two demo accounts
 
There is no account endpoint yet, so insert them directly:
 
```bash
docker exec payguard-postgres psql -U payguard -d payguard -c "INSERT INTO accounts (id, owner_id, currency, balance) VALUES ('cccccccc-cccc-cccc-cccc-cccccccccccc','drain-sender','INR',100000),('bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb','receiver','INR',0) ON CONFLICT (id) DO NOTHING;"
```
 
### 4. Make a suspicious transfer
 
Move 90 % of the sender's balance in one transfer.
 
**macOS / Linux / Git Bash**
 
```bash
curl -s -X POST http://localhost:8080/api/v1/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-$(date +%s)" \
  -d '{"fromAccountId":"cccccccc-cccc-cccc-cccc-cccccccccccc","toAccountId":"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb","amount":90000,"currency":"INR"}'
```
 
**Windows PowerShell**
 
```powershell
$body = '{"fromAccountId":"cccccccc-cccc-cccc-cccc-cccccccccccc","toAccountId":"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb","amount":90000,"currency":"INR"}'
Set-Content -Path "$env:TEMP\body.json" -Value $body -Encoding ascii
curl.exe -s -X POST http://localhost:8080/api/v1/transfers -H "Content-Type: application/json" `
  -H "Idempotency-Key: demo-$(Get-Date -Format HHmmss)" --data "@$env:TEMP\body.json"
```
 
### 5. See the alert
 
Within a couple of seconds:
 
```bash
curl -s "http://localhost:8081/api/v1/alerts?accountId=cccccccc-cccc-cccc-cccc-cccccccccccc"
```
 
You should see one `RAPID_DRAIN` alert with severity `HIGH`. To watch it travel through Kafka:
 
```bash
docker exec payguard-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:19092 --topic fraud.alerts.raised --from-beginning --timeout-ms 5000
```
 
To trigger the other rules: send six transfers of any small amount from one account within a minute for `VELOCITY`,
or three transfers of `950000` from one account for `STRUCTURING` (the sender needs enough balance).
 
### Resilience demo: stop Kafka mid-run
 
```bash
docker stop payguard-kafka        # use stop, not "docker compose down"
# send several transfers: every one still returns 201, because the payment path never calls Kafka
docker exec payguard-postgres psql -U payguard -d payguard \
  -c "SELECT published, count(*) FROM outbox_events GROUP BY 1;"     # unpublished rows wait here
docker start payguard-kafka
# within seconds the rows flip to published and the alerts appear
```
 
### Resetting local state
 
```bash
docker exec payguard-redis redis-cli FLUSHALL
docker exec payguard-postgres psql -U fraud -d fraud -c "TRUNCATE fraud_alerts, processed_events;"
```
 
Cooldowns suppress repeat alerts for the same account, so reset between demo runs.
 
---
 
## Testing
 
Everything runs against **real** PostgreSQL, Kafka and Redis through Testcontainers, never H2 or embedded Kafka,
because the locking and ordering behaviour under test does not exist in fakes. Docker must be running.
 
```bash
cd payment-service && ./mvnw test      # 45 tests
cd fraud-service   && ./mvnw test      # 57 tests
```
 
| What is proven | How |
| :--- | :--- |
| 50 parallel transfers, including opposing pairs, conserve money and never deadlock | `TransferConcurrencyIntegrationTest` (also checks every transfer balances and each account reconciles with the ledger) |
| Retried and concurrent requests with the same key post exactly once | `IdempotencyIntegrationTest` |
| The relay keeps per-key order, survives broker outages and crashes after an ack, and two relays never publish the same row | `OutboxRelayIntegrationTest`, `OutboxRelayTest` |
| The V2 migration backfills legacy rows | `OutboxRelayIntegrationTest` (runs V1, legacy data, then V2 in a scratch schema) |
| Duplicates, out-of-order events and bursts raise the right alerts exactly once | `TransferCompletedListenerIntegrationTest` |
| Poison records are dead-lettered without blocking the stream | `TransferCompletedListenerIntegrationTest` |
| A Redis outage stalls the consumer, then it catches up with nothing lost or duplicated | `TransferCompletedListenerIntegrationTest` (pauses the real Redis container) |
| The Lua sliding window matches a brute-force oracle for random events in random arrival order | `SlidingWindowCounterIntegrationTest` |
| Alerts reach Kafka once, in order, with the contract shape | `AlertRelayIntegrationTest` |
 
Phase 1 tests run with the relay switched off by `payment-service/src/test/resources/application.properties`.
**Never put an `application.properties` containing test overrides under `src/main/resources`**: a `.properties` file beats
`application.yml`, and it will silently disable the relay in every normal run.
 
---
 
## Repository layout
 
```
payguard/
├── compose.yaml                      PostgreSQL, Kafka (KRaft), Redis
├── infra/postgres/init/              creates the fraud database on a fresh volume
├── docs/
│   ├── prd-phase2.md                 requirements, schemas, algorithms, acceptance criteria
│   ├── adr/                          architecture decision records (0005-0010)
│   └── contracts/                    event contracts (JSON examples)
├── payment-service/
│   └── src/main/java/com/payguard/payment/
│       ├── account/  ledger/  transfer/  idempotency/
│       ├── outbox/                   outbox entity, writer, and relay/ (poller + Kafka publisher)
│       └── common/                   error handling, JPA and Kafka config
└── fraud-service/
    └── src/main/java/com/payguard/fraud/
        ├── event/                    topic names, event DTOs
        ├── consumer/                 listener and the transactional processor
        ├── rules/                    velocity, rapid drain, structuring, rule engine
        ├── redis/                    sliding-window counter, cooldown gate
        ├── alert/                    alert entity, read API, relay/
        ├── idempotency/              processed-events dedupe
        └── config/                   Kafka consumer and error policy, Redis, scheduling
```
 
---
 
## Configuration
 
Defaults suit the local compose stack. Override with environment variables.
 
| Setting | Default | Notes |
| :--- | :--- | :--- |
| `DB_URL`, `DB_USERNAME`, `DB_PASSWORD` | `localhost:5432/payguard` (payment), `localhost:5432/fraud` (fraud) | Each service has its own database |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Host listener from `compose.yaml` |
| `REDIS_HOST`, `REDIS_PORT` | `localhost`, `6379` | fraud-service only |
| `payguard.outbox.relay.*` | enabled, batch 100, poll 500 ms | payment-service relay: topic, batch size, delays, send timeout |
| `payguard.fraud.alert-relay.*` | enabled, batch 100, poll 500 ms | fraud-service alert relay |
| `payguard.fraud.velocity / rapid-drain / structuring` | see [rules](#fraud-rules) | Detection thresholds and cooldowns |
| `payguard.fraud.consumer.*` | concurrency 3, back-off 1 s to 30 s | Retry behaviour for transient failures |
 
---
 
## Known limitations
 
These are deliberate scope decisions, documented rather than hidden:
 
- **Monitoring, not blocking.** Alerts are raised after a transfer commits, so the first suspicious transfer always completes
  and money may already have moved. If a transfer is later reversed, the reversal would be a new compensating entry and
  could fail if the funds were spent. ([ADR-0007](docs/adr/0007-post-transaction-monitoring-vs-inline-blocking.md))
- **One active relay per service.** That is what guarantees per-account order. Running several would trade ordering for throughput.
  Publishing is sequential, so relay throughput is bounded by broker round-trips.
- **Stuck idempotency keys after a crash.** If the process dies between claiming a key and committing, the key stays
  `IN_PROGRESS` and retries receive 409 until it is cleaned up. A lease or expiry is planned.
- **Topics are created at startup only.** If Kafka is not reachable when payment-service starts, the topic is not created and
  publishing fails until the service is restarted. Start Kafka first.
- **Unbounded growth.** Published outbox rows and `processed_events` are not pruned yet.
- **Two-leg ledger.** No fees, interchange, reserves, or PENDING to POSTED states. ([ADR-0009](docs/adr/0009-ledger-stays-two-leg.md))
- **Integrity audit, not bank reconciliation.** Ledger invariants are verified continuously, but nothing is matched against
  bank statements. ([ADR-0010](docs/adr/0010-reconciliation-is-internal-integrity-audit.md))
- **No authentication and no account-management API.** Accounts are created with SQL; JWT is out of scope so far.
 
---
 
## Roadmap
 
- [x] **Phase 1:** double-entry ledger, idempotency, deadlock-free concurrency, transactional outbox
- [x] **Phase 2:** Kafka outbox relay, idempotent fraud consumer, Redis sliding-window rules, alert relay and API
- [ ] **Phase 3:** AI case agent that investigates alerts with read-only tools and returns a structured verdict, a human
  approval API with a full audit trail, and an account-freeze flag as the containment action
- [ ] **Phase 4:** CI pipeline, cloud deployment, observability (metrics, dashboards), load test with measured throughput
 
---
 
## Further reading
 
- [`docs/prd-phase2.md`](docs/prd-phase2.md): the Phase 2 requirements, schemas, algorithms and acceptance criteria
- [`docs/adr`](docs/adr): the reasoning behind each major decision
- [`docs/contracts`](docs/contracts): event formats
 
