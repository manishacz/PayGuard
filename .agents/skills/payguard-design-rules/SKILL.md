---
name: payguard-design-rules
description: PayGuard project rules for designing or changing Java 21 / Spring Boot payment microservices (payment-service, fraud-service, future case-agent-service). Use when writing or reviewing ledger, transfer, idempotency, outbox relay, Kafka producer or consumer, Redis sliding-window, Flyway migration, event contract or integration test code in this repo, or when a task mentions payments, outbox, fraud rules, dead-letter topics or event ordering.
---

# PayGuard design rules

These rules encode decisions already made in `docs/adr/` and the PRDs. Follow them; do not re-litigate them while coding. If a task seems to need a different choice, stop and propose a new ADR instead of deviating silently.

## Stack and conventions

- Java 21, Spring Boot 4.2.x, Maven. Every service pins the same Boot version as `payment-service/pom.xml`. Package-by-feature under `com.payguard.<service>`.
- Boot 4 is modular: each technology needs its starter plus its `-test` companion (for example `spring-boot-starter-kafka` and `spring-boot-starter-kafka-test`). Testcontainers 2 artifacts are named `testcontainers-<module>`. Jackson is version 3 (`tools.jackson.databind`).
- One Flyway migration per change; `ddl-auto: validate`; never let Hibernate create or alter tables.
- No Lombok on entities. Entities have a protected no-arg constructor and explicit getters.
- Errors use the `ApiError` shape and codes: 400 invalid input, 404 unknown account, 409 idempotency or concurrency conflict, 422 business rule.
- Integration tests use real PostgreSQL, Kafka and Redis through Testcontainers. Never H2 or embedded Kafka: they hide the locking and ordering behaviour these services depend on.

## Money and ledger (payment-service)

- Money is `long` minor units (BIGINT). Never `double`, `float` or `BigDecimal` for stored amounts. Use exact integer arithmetic for percentages: `amount * 100 >= base * percent`.
- The ledger is append-only. Never UPDATE or DELETE `ledger_entries`; the database trigger rejects it. Corrections are new compensating entries.
- Exactly one DEBIT and one CREDIT per transfer. Multi-leg postings, fees, reserves and PENDING/POSTED states are out of scope (ADR-0009, ADR-0007).
- Lock both accounts with `SELECT ... FOR UPDATE ... ORDER BY id` inside the transaction. Keep `ORDER BY id`: it is what prevents A-to-B / B-to-A deadlocks. `@Version` stays as a second line of defence.
- A transfer's ledger entries, balance changes, outbox event and idempotency completion commit in **one** transaction.

## Idempotency

- Every mutating endpoint takes an `Idempotency-Key`. Claim it in its own short transaction (`REQUIRES_NEW`, insert-if-absent), complete it inside the business transaction (`MANDATORY`), mark it FAILED in a new transaction after rollback.
- Same key and same payload hash returns the original response (200); same key with a different payload is 409; in-flight is 409.
- Do not put `@Transactional` on a method that calls its own `@Transactional` methods. Self-invocation bypasses the proxy. Use `TransactionOperations` for the explicit boundary.

## Outbox and relay

- Write the event with `OutboxWriter` (propagation MANDATORY) in the business transaction. Never call Kafka from a request path.
- One active relay per service. It reads unpublished rows `ORDER BY created_at, id ... FOR UPDATE SKIP LOCKED`, sends sequentially, waits for each ack, stops at the first failure, and commits only the acked prefix.
- Producer: `acks=all`, idempotence on, `StringSerializer`. The Kafka value is the stored JSON verbatim. Never re-serialize it.
- Partition key is a stored column, not parsed from JSON. Headers: `eventId`, `eventType`, `schemaVersion`.
- The producer owns its topic (`NewTopic` bean); the consumer owns its `.DLT` topic.

## Consumers (fraud-service and any future consumer)

- Delivery is at-least-once, so every consumer is idempotent: insert `event_id` into `processed_events ON CONFLICT DO NOTHING` in the same transaction as the side effects. Dedupe lives in PostgreSQL, not Redis.
- `enable.auto.commit=false`, manual ack after the database commit.
- Blocking retries with `DefaultErrorHandler`. Never `@RetryableTopic` (breaks per-key order).
- Malformed payload: dead-letter at once. Redis or database unavailable: retry forever with capped exponential back-off. Anything else: 3 retries, then dead-letter.
- Parse JSON with Jackson into a service-owned DTO that ignores unknown fields. Never use Spring `__TypeId__` headers or share classes between services.
- Sliding windows use the event's `occurredAt`, not the consumer clock. Redis members are `eventId`s so replays are harmless. Update windows atomically in a Lua script (prune, add, count, expire).
- Alerts carry `UNIQUE (source_event_id, rule_code)` and use a Redis cooldown key so a burst yields one alert. The alert table is the service's outbox (`published` flag).

## Services and data

- Database per service (ADR-0008). Never read another service's tables. No synchronous calls between payment-service and fraud-service in Phase 2.
- Events carry identifiers and amounts only. No PII, no card data, in events or logs.
- Contracts live in `docs/contracts/`. Change a contract by adding a new version, never by repurposing a field.

## Decision shortcuts

- Need a new field on an event? Add it (consumers ignore unknown fields) and update the contract file.
- Tempted to call another service synchronously? Emit an event instead, or write an ADR first.
- Tempted to add a state machine, fee leg or reconciliation feed? Check ADR-0007, 0009, 0010: it is deferred on purpose.

## Do not

- Publish to Kafka inside the transfer transaction or after it from request code.
- Use `double` for money, `Thread.sleep` for synchronization in tests, or `@MockitoBean` where a real container can be used.
- Disable, skip or loosen a failing invariant test to make a build pass.
- Leave TODOs, placeholder methods or commented-out code in delivered files.

## Before saying a task is done

1. `mvnw clean verify` passes in every touched service, with Docker running.
2. Invariants still hold: money conserved, every transfer balanced, one outbox event per completed transfer, no deadlocks.
3. New columns and tables have a Flyway migration and appropriate indexes (including partial indexes for "unpublished" scans).
4. Contracts and ADRs match the code.
5. The delivered summary lists every file changed, created or deleted, and anything not verified.
