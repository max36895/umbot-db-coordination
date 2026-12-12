# umbot-db-coordination

[![CI](https://github.com/max36895/umbot-db-coordination/actions/workflows/ci.yml/badge.svg)](https://github.com/max36895/umbot-db-coordination/actions/workflows/ci.yml)
[![npm version](https://img.shields.io/npm/v/umbot-db-coordination.svg)](https://www.npmjs.com/package/umbot-db-coordination)
[![license](https://img.shields.io/npm/l/umbot-db-coordination.svg)](https://github.com/max36895/umbot-db-coordination/blob/main/LICENSE.md)
[![umbot](https://img.shields.io/badge/umbot-%5E3.2-blue)](https://www.npmjs.com/package/umbot)

> SQL implementations of `IDeliveryDedup` and `ITurnQueue` for [umbot](https://github.com/max36895/universal_bot-ts)
> bots running as several replicas.

umbot keeps delivery deduplication and conversation queues in process memory by default. That is enough for one
replica, but with N replicas a webhook retry can land on another instance and run the handler again, while two
requests of one conversation can execute in parallel and overwrite `userData`.

`bot.setCoordination()` accepts external providers. This package provides implementations over a relational database
through [Knex](https://knexjs.org/): the core stays free of SQL dependencies and keeps working without them.

## Requirements

- Node.js `>= 20.20.2`
- `umbot >= 3.2.0` (peer dependency; earlier versions do not have `setCoordination`)
- `knex ^3.1.0` (peer dependency) plus a driver for your database
- PostgreSQL 12+, MySQL 8+/MariaDB 10.5+ for several replicas. SQLite works for local development and a single
  process; MSSQL is not tested in this version. PostgreSQL and SQLite are exercised by tests (SQLite and the
  PostgreSQL dialect via `pg-mem`); MySQL/MariaDB use the same SQL but remain **experimental** until a live CI run.

The package does not open a connection: you create a Knex instance (or reuse the one of `umbot-knex-adapter`). It
contains no runtime dependency on `knex`, only type imports.

## Installation

```bash
# PostgreSQL
npm install umbot umbot-db-coordination knex pg
```

```bash
# MySQL / MariaDB
npm install umbot umbot-db-coordination knex mysql2
```

```bash
# SQLite (local development, one process)
npm install umbot umbot-db-coordination knex better-sqlite3
```

## Quick start

```ts
import { Bot } from 'umbot';
import { TelegramAdapter } from 'umbot/plugins';
import knex from 'knex';
import { DbDeliveryDedup, DbTurnQueue } from 'umbot-db-coordination';

const db = knex({
    client: 'pg',
    connection: process.env.DATABASE_URL,
    pool: { min: 1, max: 10 },
});

const bot = new Bot().use(new TelegramAdapter(process.env.TELEGRAM_TOKEN!)).setCoordination({
    deliveryDedup: new DbDeliveryDedup(db, { failurePolicy: 'fail-closed' }),
    turnQueue: new DbTurnQueue(db, { failurePolicy: 'fail-closed' }),
});

bot.start('0.0.0.0', 3000);
```

Call `setCoordination()` before the first request: replacing providers while the bot is running loses waiting tasks
and connections. One Knex instance can be shared by both providers and by the application.

If you already use `umbot-knex-adapter`, its live Knex instance is available in
`bot.getAppContext().database.databaseInfo.connection` after the adapter initializes; pass that instance instead of
creating a second pool.

`failurePolicy` has no default. It is the one decision that must be made explicitly: it determines whether a database
outage loses an event or re-processes it.

## Schema

Both providers create their tables on the first request. The default names are `umbot_coordination_deliveries` and
`umbot_coordination_turns`; `tablePrefix` changes the prefix. Creation is safe when several instances start at the
same time: a lost `createTable` race is resolved by re-checking `hasTable`.

For migrations — or when the database user cannot run DDL — set `autoCreateTables: false` and create the tables
yourself. `ensureCoordinationSchema()` does the same work and can be called from a migration:

```ts
import { ensureCoordinationSchema } from 'umbot-db-coordination';

await ensureCoordinationSchema(db, { tablePrefix: 'umbot_coordination' });
```

### PostgreSQL / MySQL / MariaDB DDL

```sql
CREATE TABLE umbot_coordination_deliveries (
    scope       varchar(64)  NOT NULL,
    k           varchar(64)  NOT NULL,
    platform    varchar(128) NOT NULL,
    token       varchar(128) NOT NULL,
    state       varchar(1)   NOT NULL,
    ack         text,
    response    text,
    expires_at  bigint       NOT NULL,
    PRIMARY KEY (scope, k)
);
CREATE INDEX umbot_coordination_deliveries_exp_idx
    ON umbot_coordination_deliveries (scope, expires_at);

CREATE TABLE umbot_coordination_turns (
    scope             varchar(64)  NOT NULL,
    k                 varchar(64)  NOT NULL,
    platform          varchar(128) NOT NULL,
    token             varchar(128),
    lock_expires_at   bigint       NOT NULL DEFAULT 0,
    seq               bigint       NOT NULL DEFAULT 0,
    seq_expires_at    bigint       NOT NULL DEFAULT 0,
    PRIMARY KEY (scope, k)
);
CREATE INDEX umbot_coordination_turns_lock_idx
    ON umbot_coordination_turns (scope, lock_expires_at);
CREATE INDEX umbot_coordination_turns_seq_idx
    ON umbot_coordination_turns (scope, seq_expires_at);
```

For SQLite use `integer` instead of `bigint`; Knex creates this schema automatically.

`k` is a sha256 of `platform + key`: user ids come from the webhook payload, and Alisa/SmartApp have no webhook
signature, so a stream of new ids must not create unbounded indexes. The original platform is kept (truncated to 128
characters) for diagnostics only.

### Cleanup

Finished deliveries and idle conversations must not stay forever. Each provider runs a cleanup timer every
`cleanupIntervalMs` (60 seconds by default) that deletes expired rows. With `cleanupIntervalMs: 0` the timer is
disabled; run the same deletes from a cron or a migration job:

```sql
DELETE FROM umbot_coordination_deliveries WHERE scope = 'umbot' AND expires_at <= :now;
DELETE FROM umbot_coordination_turns
WHERE scope = 'umbot' AND lock_expires_at <= :now AND seq_expires_at <= :now;
```

## Delivery deduplication

`DbDeliveryDedup` reproduces the core contract for several instances:

1. The first delivery occupies the table row by primary key and stores a fencing token.
2. A duplicate waits for the original outcome or its early ack instead of replying with an empty `200`; an empty
   `200` would let the platform drop the event.
3. After a successful turn the row stays for `ttlMs` and duplicates receive the same response. After a server error
   (`finish(false)`) the row is deleted and one waiting duplicate takes the delivery over.
4. While a handler is running, the row lives for `processingTtlMs`. If the process crashes, the row expires and a
   retry can be processed by another instance instead of waiting the full `ttlMs`.

At most 16 duplicates of one delivery wait at the same time (the same limit as the in-memory implementation); the
next duplicate gets `503`, so a retry storm cannot hold connections and poll the database without bound.

The row contains the fencing token, `state` (`p` — processing, `d` — done, `u` — response is unreplayable), the
serialized early ack and the serialized response.

`ttlMs` is a time window instead of the in-memory ring buffer. Database size therefore grows with
`delivery rate × ttlMs`; lower `ttlMs` if the platform retries faster, or run cleanup more often.

### Response replay

`finish(delivery, processed, response)` stores the response the platform actually received, so a duplicate gets the
same status, body and headers instead of `200 ok`. This matters for content protocols (Telegram `webhook_reply`,
Discord/Slack-like follow-ups): an empty `200 ok` would drop the original body.

`response === undefined` means the default `200 ok` and is not stored. `response === null`, an unserializable
response, or a response larger than `responseMaxBytes` (65 535 bytes by default) marks the row unreplayable: waiting
duplicates get `503 Service Unavailable` (the same answer the in-memory implementation gives), and the next `accept`
takes the row over and processes the delivery again. A warning is logged once per process.

Stored acks and responses may contain user-visible text. They live in the database for `ttlMs`; apply the same
access control and retention policy as the application data, or lower `ttlMs`.

### Early ack

`setDeliveryAck()` stores the protocol response together with the delivery. Both waiting and later duplicates get
exactly the same status, body and headers. The serialized ack is limited by `ackMaxBytes` (8 KiB by default): a larger
ack is not stored (a warning is logged once), and duplicates wait for the handler outcome instead.

### Options

| Option              | Type                           | Default                | Description                                                     |
| ------------------- | ------------------------------ | ---------------------- | --------------------------------------------------------------- |
| `failurePolicy`     | `'fail-open' \| 'fail-closed'` | — required             | Behaviour when the database is unavailable                      |
| `scope`             | `string`                       | `'umbot'`              | Key scope (up to 64 chars); separates bots and environments     |
| `tablePrefix`       | `string`                       | `'umbot_coordination'` | Table prefix: `<prefix>_deliveries` and `<prefix>_turns`        |
| `ttlMs`             | `number`                       | `3600000`              | How long a finished delivery is remembered                      |
| `processingTtlMs`   | `number`                       | `60000`                | Processing lease; must exceed your longest handler, see below   |
| `ackMaxBytes`       | `number`                       | `8192`                 | Maximum serialized early ack; `0` disables; max 65535 (TEXT)    |
| `responseMaxBytes`  | `number`                       | `65535`                | Maximum serialized response; max 65535 (TEXT in MySQL/MariaDB)  |
| `pollIntervalMs`    | `number`                       | `50`                   | Base poll interval for duplicates                               |
| `pollJitterMs`      | `number`                       | `50`                   | Random addition to the poll interval                            |
| `commandTimeoutMs`  | `number`                       | `2000`                 | Maximum wait for one database query                             |
| `autoCreateTables`  | `boolean`                      | `true`                 | Create missing tables on the first request                      |
| `cleanupIntervalMs` | `number`                       | `60000`                | Cleanup period; `0` disables the timer                          |
| `closeClient`       | `boolean`                      | `false`                | Destroy the passed Knex instance in `destroy()`                 |
| `logger`            | `{ warn?, error? }`            | —                      | Optional logger; `IDeliveryDedup` does not receive `AppContext` |

`processingTtlMs` is a trade-off: long handlers are not interrupted, but a repeat delivery that arrives after this
lease is allowed to process the event in parallel. Keep `processingTtlMs` above the slowest handler, or send an early
ack — an acknowledged delivery extends its row to `ttlMs`.

`IDeliveryDedup` does not receive `AppContext`, so pass the app logger to see outages and skipped acks:

```ts
const app = bot.getAppContext();
const deliveryDedup = new DbDeliveryDedup(db, {
    failurePolicy: 'fail-closed',
    logger: {
        warn: app.logWarn.bind(app),
        error: app.logError.bind(app),
    },
});
```

## Conversation queue

`DbTurnQueue` implements the four `turnConcurrency` modes on top of a per-conversation lock. A lock is acquired by a
conditional `UPDATE` (`... WHERE lock_expires_at <= now`), so at most one instance owns it. The value in the row is a
fencing token: only the owner can renew or release the lock. Long handlers are kept alive by a renewal timer
(`renewMs`); after a process crash the lock expires by TTL.

| Mode     | Behaviour                                                                                           |
| -------- | --------------------------------------------------------------------------------------------------- |
| `drop`   | Lock is busy → the request immediately gets `busyResponse`, the handler is not called               |
| `wait`   | Wait up to `maxWait`, then run without the lock (the same trade-off as the in-memory queue)         |
| `serial` | Local FIFO queue plus the distributed lock. Strict order is guaranteed inside one process only      |
| `latest` | The waiting request is cancelled when a newer one arrives. Executing handlers are never interrupted |

`latest` uses a freshness counter in the database. A waiter increments the counter in a transaction and cancels
itself when it sees a newer value, so a request waiting on instance A is displaced by a newer request on instance B.
A request that already started is not cancelled: the contract does not allow interrupting a handler.

### What is guaranteed between instances

- **Mutual exclusion**: at most one turn per `platform + sessionKey` holds the lock. A lock can be lost if the lease
  cannot be renewed (database outage, suspended process); the handler keeps running and a warning is logged. Mutual
  exclusion is not guaranteed for that turn after the loss.
- **No cross-process FIFO**: `serial` preserves order inside one process. Another instance can acquire the freed lock
  before the next local waiter. Use one sticky instance per conversation if strict global order is required.
- **No exactly-once**: deduplication and the queue remove retries and races, but a crash between a business write and
  the response remains possible. Use an outbox when a lost or duplicate effect is unacceptable — see
  [umbot deployment guide](https://www.maxim-m.ru/docs/umbot/v-3.2/guides/deployment).

### Options

| Option              | Type                           | Default                | Description                                                       |
| ------------------- | ------------------------------ | ---------------------- | ----------------------------------------------------------------- |
| `failurePolicy`     | `'fail-open' \| 'fail-closed'` | — required             | Behaviour when the database is unavailable                        |
| `scope`             | `string`                       | `'umbot'`              | Key scope                                                         |
| `tablePrefix`       | `string`                       | `'umbot_coordination'` | Table prefix                                                      |
| `leaseMs`           | `number`                       | `30000`                | Lock TTL; the lock expires this long after the last renewal       |
| `renewMs`           | `number`                       | `leaseMs / 3`          | Renewal, max `leaseMs / 2`; keep `+ commandTimeoutMs < leaseMs`   |
| `pollIntervalMs`    | `number`                       | `50`                   | Base poll interval for a busy lock                                |
| `pollJitterMs`      | `number`                       | `50`                   | Random addition to the poll interval (avoids a thundering herd)   |
| `latestSeqTtlMs`    | `number`                       | `3600000`              | TTL of the `latest` freshness counter                             |
| `instanceId`        | `string`                       | random UUID            | Fencing-token instance part; unique, max 100 chars                |
| `commandTimeoutMs`  | `number`                       | `2000`                 | Maximum wait for one database query                               |
| `autoCreateTables`  | `boolean`                      | `true`                 | Create missing tables on the first request                        |
| `cleanupIntervalMs` | `number`                       | `60000`                | Cleanup period; `0` disables the timer                            |
| `closeClient`       | `boolean`                      | `false`                | Destroy the passed Knex instance in `destroy()`                   |
| `logger`            | `{ warn?, error? }`            | —                      | Used for lifecycle warnings; request logs go through `AppContext` |

## When the database is unavailable

`failurePolicy` is mandatory:

| Platform type                              | `fail-open`                                                                      | `fail-closed`                                                                                 |
| ------------------------------------------ | -------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| Chat platforms (Telegram, VK, Viber, MAX)  | The request is processed without coordination: a duplicate or a race is possible | Dedup returns the adapter's `getRetryResponse()` (500 by default), the platform retries later |
| Voice platforms (Alisa, Marusia, SmartApp) | The user gets an answer; duplicates are possible                                 | The user gets no answer: these platforms do not retry a failed webhook                        |
| Queue `fail-closed`                        | —                                                                                | `run()` throws; the core answers 500 (batch deliveries use the adapter's `getRetryResponse`)  |

For voice platforms prefer `fail-open` for the queue: a retry cannot reach the user, and the platform will not send
the request again.

## Timeouts, clocks and transactions

Every query is bounded by `commandTimeoutMs`. A hung database must not turn the platform response into a timeout of
the whole webhook. When a query times out, the implementation checks whether the write actually happened (a lock
owned by our token, a delivery registered with our token) before treating the operation as failed. On
PostgreSQL/MySQL/MariaDB the query is also cancelled on the server (`Knex.timeout(..., { cancel: true })`), so it
does not keep a pool connection; SQLite cannot cancel a running query and relies on the caller's timeout.

`expires_at`, `lock_expires_at` and `seq_expires_at` are epoch milliseconds written by the application. Keep the
clocks of all instances synchronized (NTP): an instance with a clock far in the past or future can take over a live
lease too early or hold one too long.

`latest` increments its counter inside a transaction: `UPDATE` locks the row until the following `SELECT`, so two
instances always receive different values. Use a transactional storage engine (InnoDB in MySQL) and the default
isolation level.

## Conformance

The providers implement the public `IDeliveryDedup` and `ITurnQueue` contracts from `umbot`. A runner-independent
conformance kit for any provider lives in `umbot-redis-coordination` for now
(`runCoordinationConformance`); both providers pass all 16 scenarios on SQLite and on the PostgreSQL dialect
(checked manually — the kit itself is covered by tests in that package). Upstreaming the kit to `umbot/test` is a
separate small PR in the core repository.

## Tests

```bash
npm test               # builds dist, runs unit, SQLite and PostgreSQL-dialect tests
npm run test:coverage  # the same with a coverage report
npm run check          # prettier --check + typecheck + lint
```

Tests use `better-sqlite3` in memory: they exercise the real SQL path (conditional updates, unique keys, the `latest`
transaction) without a server. A second suite runs the same providers through `pg-mem`, i.e. the real PostgreSQL
dialect (schema DDL, `UPDATE`, transactions) without a PostgreSQL server; it is a dialect check, not a substitute for
a live server. Tests run on Node.js `20.20.2` (the minimum from `engines`) and `24`.

## Design decisions

The accepted decisions (Knex as the SQL layer, conditional `UPDATE` instead of vendor-specific upserts, hashed keys,
two-phase TTL, response storage, polling instead of `LISTEN/NOTIFY`, failure policy, cleanup) are recorded in
[docs/decisions.md](docs/decisions.md).

## Compatibility

- `umbot ^3.2.0` — the coordination contracts and `bot.setCoordination` appeared in 3.2.0.
- Package versioning follows semver: a behavioural breaking change is a major version of this package.

## Development

`devDependencies` and the peer range both point to `"umbot": "^3.2.0"`. Until 3.2.0 is published, `npm ci` cannot
resolve it from the registry: the committed `package-lock.json` still references the sibling checkout. After the
release, run `npm install` once to refresh the lockfile; the full release checklist is in [RELEASING.md](RELEASING.md).

## License

MIT
