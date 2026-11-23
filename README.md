# PayGuard Payment Service

> High-throughput, resilient financial ledger service built with Spring Boot and PostgreSQL.  
> Designed with double-entry accounting invariants, strict idempotency, transactional outbox pattern, and deadlock-free concurrency control.

---

## Architecture Overview (Phase 1)

Phase 1 establishes the core payment transfer engine and immutable double-entry ledger:

```
                            ┌──────────────────────────────────┐
                            │    POST /api/v1/transfers        │
                            │   Header: Idempotency-Key        │
                            └─────────────────┬────────────────┘
                                              │
                                              ▼
                                   ┌──────────────────────┐
                                   │  TransferController  │
                                   └──────────┬───────────┘
                                              │
                                              ▼
                                   ┌──────────────────────┐
                                   │   TransferService    │
                                   └──────────┬───────────┘
                                              │
                 ┌────────────────────────────┼────────────────────────────┐
                 │ (1) Claim Key              │ (2) Atomic Transfer        │ (3) Result
                 ▼                            ▼                            ▼
      ┌─────────────────────┐      ┌─────────────────────┐      ┌─────────────────────┐
      │ idempotency_records │      │ accounts (Pessimistic│     │    201 CREATED /    │
      │ (IN_PROGRESS/DONE)  │      │  lock ordered by ID)│      │       200 OK        │
      └─────────────────────┘      │                     │      │     (if replayed)   │
                                   │ ledger_entries      │      └─────────────────────┘
                                   │ (Immutable DEBIT/   │
                                   │  CREDIT pair)       │
                                   │                     │
                                   │ outbox_events       │
                                   │ (Transactional relay│
                                   │  for Phase 2 Kafka) │
                                   └─────────────────────┘
```

### Core Invariants

1. **Double-Entry Accounting & Conservation of Money**:
   - Every transfer appends exactly one `DEBIT` and one `CREDIT` ledger entry in the `ledger_entries` table.
   - Database trigger (`trg_ledger_entries_append_only`) strictly forbids any `UPDATE` or `DELETE` on `ledger_entries`.
   - Monetary values are represented in minor currency units (paise/cents) using `BIGINT` to prevent precision loss.
   - Non-negative balance constraints (`chk_accounts_balance_non_negative`) are enforced at the database level.

2. **Strict Idempotency**:
   - Clients supply an `Idempotency-Key` header with each request.
   - If an identical request is re-sent, the previous result is replayed (`200 OK`) without re-executing ledger operations.
   - If a request with the same key is already running, or if the request payload does not match the previous request hash, it returns `409 Conflict`.
   - If a transfer fails, the record is transitioned to `FAILED`, allowing client retries.

3. **Deadlock-Free Concurrent Transfers**:
   - Accounts are locked in a deterministic order (by sorted Account ID) using `SELECT ... FOR UPDATE` before balances are modified.
   - Handles high-concurrency opposing transfers (A &rarr; B and B &rarr; A simultaneously) without database deadlocks.

4. **Transactional Outbox**:
   - Transfers write an event to `outbox_events` in the exact same transaction, guaranteeing at-least-once event delivery for future async relays (Kafka/RabbitMQ in Phase 2).

---

## Tech Stack

- **Java**: 21 (LTS)
- **Framework**: Spring Boot 4.2.0 (Spring MVC, Spring Data JPA, Flyway, Validation)
- **Database**: PostgreSQL 16+
- **Migrations**: Flyway
- **Testing**: JUnit 5, AssertJ, MockMvc, Testcontainers (PostgreSQL)
- **Containerization**: Docker & Docker Compose

---

## Getting Started

### Prerequisites
- Java 21 JDK installed
- Docker & Docker Compose (or Docker Desktop)

### 1. Start Local Infrastructure
Run PostgreSQL via Docker Compose:

```bash
docker compose up -d
```

### 2. Seed Accounts (Optional for local testing)
Connect to PostgreSQL (`localhost:5432/payguard`, user: `payguard`, pass: `payguard`) and insert test accounts:

```sql
INSERT INTO accounts (id, owner_id, currency, balance, version, created_at)
VALUES
  ('11111111-1111-1111-1111-111111111111', 'alice-001', 'INR', 100000, 0, NOW()),
  ('22222222-2222-2222-2222-222222222222', 'bob-002',   'INR', 100000, 0, NOW())
ON CONFLICT (id) DO NOTHING;
```

### 3. Build & Run Application
```bash
./mvnw clean spring-boot:run
```

Or run via testcontainers without a pre-configured database:
```bash
./mvnw test-compile
# Run TestPaymentServiceApplication.java in your IDE
```

---

## Running Tests

All 33 unit and integration tests run against real PostgreSQL instances via Testcontainers:

```bash
./mvnw test
```

### Test Highlights:
- **`IdempotencyIntegrationTest`**: Tests key replay, key collision, concurrent requests with identical keys, invalid keys, and rollback behavior.
- **`TransferConcurrencyIntegrationTest`**: Fires 50 parallel transfers across accounts with opposing pairs (A&rarr;B / B&rarr;A) to verify money conservation and lack of deadlocks under load.
- **`TransferControllerTest`**: Full API validation layer testing (HTTP status codes, validations, error payloads).
- **`TransferServiceTest`**: Core unit testing of domain and ledger logic.

---

## API Specification

### Execute Transfer
`POST /api/v1/transfers`

#### Headers
| Header | Type | Description |
| :--- | :--- | :--- |
| `Idempotency-Key` | String (Required, max 255) | Unique client-generated key (e.g. UUID) |
| `Content-Type` | `application/json` | Request payload format |

#### Request Body
```json
{
  "sourceAccountId": "11111111-1111-1111-1111-111111111111",
  "destinationAccountId": "22222222-2222-2222-2222-222222222222",
  "amount": 5000,
  "currency": "INR"
}
```

#### Responses
- **`201 Created`**: Transfer executed and ledger entries committed.
  ```json
  {
    "transferId": "4f183754-0551-4096-b0ae-70cfcb38d9dc",
    "sourceAccountId": "11111111-1111-1111-1111-111111111111",
    "destinationAccountId": "22222222-2222-2222-2222-222222222222",
    "amount": 5000,
    "currency": "INR",
    "status": "COMPLETED",
    "timestamp": "2026-11-23T11:30:00Z"
  }
  ```
- **`200 OK`**: Replayed result for an identical previously completed `Idempotency-Key`.
- **`400 Bad Request`**: Missing `Idempotency-Key`, invalid UUID, or invalid transfer amount (&le; 0).
- **`404 Not Found`**: Either source or destination account does not exist.
- **`409 Conflict`**: An in-flight request already holds this key, or the key was reused with a different payload.
- **`422 Unprocessable Entity`**: Business validation failed (`INSUFFICIENT_FUNDS`, `SELF_TRANSFER`, `CURRENCY_MISMATCH`).

---

## Database Schema (Flyway V1)

- **`accounts`**: Stores account balance (minor units) and optimistic locking version.
- **`ledger_entries`**: Append-only log of `DEBIT` and `CREDIT` entries. Protected by database trigger.
- **`idempotency_records`**: Tracks request hashes, status (`IN_PROGRESS`, `COMPLETED`, `FAILED`), and cached responses.
- **`outbox_events`**: Relays published transfer events to external systems.
