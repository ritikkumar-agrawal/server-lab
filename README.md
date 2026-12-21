# fun-projects

Two independent projects live under `src/main/java/learn/tech_labs`: **Raft**
and **Kafka**. Kafka contains a basic producer/consumer lesson and two Java
database implementations: A (outbox) and B (embedded CDC).

## Choose what to run

You need Java 21. Kafka/database lessons also need Docker Desktop running.
Run commands from the repository root.

### Do I need Docker?

**Raft: no. Kafka lessons: yes for this repo's local infrastructure setup.**
Kafka and PostgreSQL could also run outside Docker, but our commands use containers.
The Spring Java app runs on your laptop through Gradle or IntelliJ, not in Docker.

There is **one Docker Compose file: `compose.yaml`**:

| Service | Starts by default? | Purpose |
| --- | --- | --- |
| `kafka` | Yes | Kafka broker for all Kafka lessons |
| `postgres` | Yes | The persistent `shop` database for A, B, and container CDC |
| `connect` | Only with `--profile cdc` | Debezium PostgreSQL connector hosted by Kafka Connect |

```sh
# Java A/B infrastructure
docker compose up -d --wait

# Only Kafka for the basic lesson
docker compose up -d --wait kafka

# Optional container-based CDC lesson
docker compose --profile cdc up -d --wait
```

The Docker `cdc` profile is independent of Spring's `kafka`, `kafka-a`, and
`kafka-b` profiles. B embeds Debezium in Java and does not need `connect`.
The connector's capture configuration remains in `cdc/products-connector.json`;
register it through Connect's REST API as shown in lesson 2. Starting the
container alone does not register a new connector.

| Profile | Java folder | What runs | Infrastructure |
| --- | --- | --- | --- |
| `raft` | `raft` | In-memory Raft election playground | None |
| `kafka` | `kafka/basic` | HTTP producer and logging consumer | Kafka |
| `kafka-a` | `kafka/outbox` + `kafka/database` | JPA product updates and Java outbox publisher | Kafka + PostgreSQL |
| `kafka-b` | `kafka/embeddedcdc` + `kafka/database` | Embedded Debezium captures SQL changes in Java | Kafka + PostgreSQL |

**The current default is `kafka-a`**, selected in `application.yaml`. Always
select a profile explicitly when switching lessons:

```sh
./gradlew bootRun --args='--spring.profiles.active=kafka-a'
```

In IntelliJ's run configuration, put `--spring.profiles.active=kafka-a` in
**Program arguments**, not VM options. Replace `kafka-a` with your chosen profile.
Stop the previous app before switching; every profile uses HTTP port 8080.
Do not activate A and B together.

### YAML layout: project settings stay together

All Spring YAML files are in `src/main/resources`:

| File | Owns |
| --- | --- |
| `application.yaml` | Default profile, profile groups, and base project switches |
| `application-raft.yaml` | Raft project switches |
| `application-kafka.yaml` | Kafka project switches, Kafka clients, and shared DB/JPA settings |
| `application-kafka-a.yaml` | Only A-specific settings: initialize the outbox table |
| `application-kafka-b.yaml` | Only B-specific settings: CDC connection, slot, and checkpoint file |

There is **no separate database YAML**. Selecting `kafka-a` or `kafka-b`
automatically loads `kafka` through the profile groups, then adds its own option's
settings. Both also include the basic Kafka producer/consumer.

DB settings live in Kafka's YAML, but `ShopJpaConfig` creates a DataSource only
for A or B. The `kafka` and `raft` profiles do not connect to PostgreSQL.
The base YAML disables automatic DataSource creation so adding JPA dependencies
does not make every project require a database.

### Ports and pgAdmin

| Client | Address |
| --- | --- |
| HTTP API | `http://localhost:8080` |
| Java Kafka clients | `localhost:9092` |
| Containers connecting to Kafka in the CDC stack | `kafka:29092` |
| Desktop pgAdmin / Java JPA | `127.0.0.1:5433` |
| Debezium Connect management API (container CDC lesson only) | `http://localhost:8083` |

In desktop pgAdmin, register a server with host `127.0.0.1`, port **5433**,
maintenance database `shop`, username `postgres`, and a blank password for this
local lab. Port 5432 on your laptop may belong to a different PostgreSQL instance.

Find the table under **Databases -> shop -> Schemas -> public -> Tables -> products**.
`shop` is the database; `products` is the table. A adds `price_outbox` alongside it.
Use Query Tool to run SQL. Make sure changes are committed when using manual
transactions; Debezium captures committed changes, not rolled-back work.

## Raft project

No Kafka, PostgreSQL, or Docker required:

```sh
./gradlew bootRun --args='--spring.profiles.active=raft'
```

In another terminal:

```sh
curl --fail-with-body http://localhost:8080/raft/status
```

The demo exposes node roles, terms, and leaders. Its controller also provides
`POST /raft/nodes/{id}/isolate`, `POST /raft/nodes/{id}/crash`, and
`POST /raft/network/heal`. Use a node ID returned by `/raft/status`.

## Kafka lesson 1: a stream of product prices

No database yet. Send a price over HTTP, publish it to Kafka, and watch a consumer
read it. Select the `kafka` profile explicitly for this standalone lesson.
It needs Kafka but no database.

```text
curl → Spring HTTP endpoint → Kafka topic → logging consumer
           producer       product-price-changes
```

### Run it

You need Java 21 and Docker with its daemon running (for example, Docker Desktop).
From the repository root:

```sh
docker compose up -d --wait kafka
./gradlew bootRun --args='--spring.profiles.active=kafka'
```

In another terminal:

```sh
curl --fail-with-body -X POST http://localhost:  docker compose --profile cdc up -d --wait8080/kafka/products/product-42/price \
  -H 'Content-Type: application/json' \
  -d '{"price":500.00}'

curl --fail-with-body -X POST http://localhost:8080/kafka/products/product-42/price \
  -H 'Content-Type: application/json' \
  -d '{"price":450.00}'
```

Each response contains `topic`, `partition`, `offset`, `productId`, and `price`.
The response waits for Kafka's publish acknowledgement, **not** for the consumer.
Look for `Price event:` in the application logs. Negative or missing prices return
HTTP 400; zero is allowed. A publish failure is an HTTP error, not a success.

The Kafka record's **key** is the product ID and its **value** is the price as a
string (for example `450.00`). There is no database write or price validation
beyond non-negativity yet; this endpoint publishes an event only.

### What you just used

| Concept | In this project |
| --- | --- |
| Broker | The Kafka server running in Docker. It stores events. |
| Topic | `product-price-changes`: a named, retained stream of events. |
| Producer | `ProductPriceController`, which sends events using `KafkaTemplate`. |
| Partition | One of three ordered logs within the topic. |
| Key | Product ID. With the partition count unchanged, the same key routes to the same partition. |
| Offset | An event's position **within one partition**, not across the whole topic. |
| Consumer | `ProductPriceConsumer`, which reads and logs events. Reading does not delete them. |
| Consumer group | `price-logger`: Kafka tracks reading progress for this group. |

Ordering is guaranteed within a partition, not across the topic. One consumer
currently reads all three partitions. Producer idempotence protects against
duplicate records caused by producer retries; it does not deduplicate repeated HTTP
requests. Consumer processing is at-least-once: a crash before committing an offset
can cause redelivery. This is not end-to-end exactly-once processing.

### Try these experiments

1. Send several prices for `product-42`. Compare their partitions and offsets.
2. Send prices for other product IDs. Some may share a partition; there are only three.
3. Stop the app with Ctrl-C, restart it, and send another price. The `price-logger`
   group resumes from its committed offsets rather than rereading everything.
4. In another terminal, read retained events with a separate console consumer:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic product-price-changes \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true
```

The console consumer uses a different group, so it does not take events away from
the app. Stop it with Ctrl-C. `auto-offset-reset: earliest` only applies when a
group has no valid committed offset; it does not rewind an existing group.

Inspect the topic and the app's consumer progress:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic product-price-changes

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group price-logger
```

`LAG` is how many offsets the group is behind the end of each partition.
This local setup has one broker and replication factor one: it demonstrates
partitioning, not fault tolerance. Kafka runs in KRaft mode, without ZooKeeper.
The unauthenticated broker is exposed only on localhost and is for local learning.

### Stop and test

Stop the app with Ctrl-C, then run `docker compose down`. The named volume retains
Kafka data across container recreation. **`docker compose down -v` deletes it**,
including events and consumer offsets.

```sh
./gradlew test --tests 'learn.tech_labs.kafka.KafkaPlaygroundTests'
```

These tests run a real embedded Kafka broker; Docker is not required.

The sections below add database changes, outbox publishing, and embedded CDC.
Future experiments can cover consumer rebalancing, replay into a read model,
schemas, retries/dead-letter topics, and stream processing. Historical
reconstruction will require explicit history/snapshot design.

## Kafka lesson 2: PostgreSQL changes become events (CDC)

```text
SQL INSERT / UPDATE / DELETE
             |
        PostgreSQL WAL (database change log)
             |
        Debezium connector, running inside Kafka Connect
             |
        Kafka topic: shop.public.products
             |
        Console consumer
```

The Java app is **not required** for this lesson. Its HTTP endpoint still writes
only to the lesson 1 topic, not to PostgreSQL. Stop it first to keep logs clear.

### Start the CDC stack

```sh
docker compose --profile cdc up -d --wait
```

Kafka includes a container-network listener (`kafka:29092`).
Your existing Kafka and PostgreSQL volumes are preserved. Host clients use
`localhost:9092`. Inside another container, `localhost` means that container,
not the Kafka container.

PostgreSQL uses logical WAL so Debezium can read row changes. The container creates
the `shop` database on its first start. Initialize its table **once per fresh
PostgreSQL volume** (skip this if the table already exists):

```sh
docker compose --profile cdc exec -T postgres \
  psql -v ON_ERROR_STOP=1 -U postgres -d shop < cdc/init.sql
```

This creates `products`, a publication (the tables to capture), and one sample
product. It streams SQL over stdin rather than requiring Docker host-file sharing.

**Local learning only:** PostgreSQL uses passwordless trust authentication and
is exposed only at `127.0.0.1:5433` for desktop pgAdmin. The connector uses the
PostgreSQL superuser to keep setup small. Do not use this configuration on shared/untrusted Docker networks
or in production; use authentication and a least-privilege replication user there.
Connect's unauthenticated management API is bound to localhost.

Create the destination topic explicitly (broker topic auto-creation is disabled):

```sh
docker compose --profile cdc exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic shop.public.products \
  --partitions 3 --replication-factor 1
```

Wait until `curl --fail http://localhost:8083/connectors` succeeds, then register
the connector. `PUT` also allows rerunning this command to update its configuration:

```sh
curl --fail-with-body -X PUT \
  http://localhost:8083/connectors/shop-products/config \
  -H 'Content-Type: application/json' \
  --data-binary @cdc/products-connector.json

curl --fail-with-body http://localhost:8083/connectors/shop-products/status
```

Both the connector and its task should report `RUNNING`. Registration success alone
does not mean the task started successfully. If a task is `FAILED`, its `trace`
explains why; also inspect `docker compose --profile cdc logs connect`.
Kafka Connect creates its own internal configuration/offset/status topics explicitly;
those are separate from our product topic.

### Watch events, then change real rows

In a second terminal:

```sh
docker compose --profile cdc exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic shop.public.products \
  --from-beginning --property print.key=true \
  --property print.partition=true --property print.offset=true
```

You should first see a snapshot event (`"op":"r"`) for product 42.
Debezium captures existing rows once on its initial snapshot, then follows the WAL.
When replaying multiple partitions, display order across different products is not
guaranteed. Older records from earlier connector configurations may wrap the key
and value in `schema`/`payload`; current configuration emits the envelope directly.
Now open a SQL shell in another terminal:

```sh
docker compose --profile cdc exec postgres \
  psql -U postgres -d shop
```

Run these **one at a time** and watch the consumer:

```sql
INSERT INTO products (id, name, price) VALUES (7, 'Mouse', 999.00);
UPDATE products SET price = 799.00 WHERE id = 7;
DELETE FROM products WHERE id = 7;
```

Exit SQL with `\q`; stop the console consumer with Ctrl-C.

### Read the events

The key is a JSON object such as `{"id":7}`. The value is a change envelope
with `before`, `after`, `source`, and `op` fields (plus other metadata):

| SQL action | `op` | `before` | `after` |
| --- | --- | --- | --- |
| Initial snapshot | `r` (read) | null | Existing row |
| INSERT | `c` (create) | null | New row |
| UPDATE | `u` | Previous row | Updated row |
| DELETE | `d` | Deleted row | null |

`REPLICA IDENTITY FULL` makes PostgreSQL log the old row values for updates/deletes.
Prices are JSON strings here, so `NUMERIC` values stay readable without losing
decimal precision. After a delete event, Debezium also sends a **tombstone**:
the same key with a null value. That supports deletion in compacted topics;
our topic currently uses normal time-based retention, not compaction.

The topic name comes from **`topic.prefix` + schema + table**:
`shop.public.products`. All changes for the same primary key route to the same
partition while the partition count stays fixed. Kafka offsets are positions in
those partitions; PostgreSQL's WAL position (LSN) is a different coordinate.

This is not database polling and there is no Java `kafka.send()` involved:
PostgreSQL records committed changes in the WAL; Debezium reads them and produces
Kafka records. Try `BEGIN;`, an update, then `ROLLBACK;` in SQL: a rolled-back
change should not become a change event. A committed transaction does.

### Persistence, restarts, and troubleshooting

Use the **`cdc` Docker profile** for this lesson, including shutdown:

```sh
docker compose --profile cdc down
```

Named volumes retain database rows and Kafka events. Connect retains its source
progress in Kafka, and PostgreSQL retains the replication slot. Restarting normally
resumes streaming; it does not take a new initial snapshot every time. Delivery
can include duplicates after failures, so future consumers must be idempotent.

A stopped connector's replication slot can retain WAL and grow disk usage.
Do not leave a busy database with an abandoned slot. This is a tiny local lab,
not an operationally hardened deployment.

Avoid deleting just one volume: Kafka source offsets, PostgreSQL's replication
slot, and database contents must remain consistent. For an intentional clean slate,
`docker compose --profile cdc down -v` deletes **both lessons'
Kafka history, consumer offsets, connector configuration, and all database data**.
Then repeat setup from the beginning.

## Java + database lessons: options A and B

These use your **existing `shop` database and `public.products` table**, visible
in desktop pgAdmin at `127.0.0.1:5433`, username `postgres`, database `shop`,
with no password in this local trust-authenticated lab.

`shop` is the database name, not the table name. We never recreate `products` or
let Hibernate change it: JPA uses `ddl-auto: validate`.

Start infrastructure, then stop the old Connect worker so the Java lesson is the
only active capture pipeline. A and B run their producer/consumer code in the
Java app, not inside Kafka Connect. This leaves the original connector configuration
and data intact:

```sh
docker compose up -d --wait
docker compose --profile cdc stop connect
```

If this is a fresh stack, first follow lesson 2's database initialization steps.
Neither Java option needs connector registration through the REST API.
The second command stops Connect if it was already running from the container
lesson; omitting `--profile cdc` on `up` does not stop an existing Connect container.

Stop any previous Spring app before starting another on port 8080. Run **one
option at a time**, not `kafka-a,kafka-b`. In IntelliJ, use the corresponding
`--spring.profiles.active=...` as a **program argument**.

### A: explicit Java outbox (`kafka/outbox`)

```text
POST /kafka/a/products/42/price
                 |
      OutboxPriceController
                 |
      OutboxPriceService @Transactional
        UPDATE products + INSERT price_outbox
                 |
            Database COMMIT
                 |
      OutboxPublisher (every second)
        read pending rows -> Kafka acknowledgement -> mark published
                 |
      java-outbox-prices -> OutboxConsumer
```

```sh
./gradlew bootRun --args='--spring.profiles.active=kafka-a'
```

In another terminal:

```sh
curl --fail-with-body -X POST http://localhost:8080/kafka/a/products/42/price \
  -H 'Content-Type: application/json' -d '{"price":425.00}'

curl --fail-with-body http://localhost:8080/kafka/db/products/42
```

The POST returns HTTP **202** with `eventId`, `productId`, and `price`: the database
transaction has committed, but Kafka delivery may still be pending. Look for
`Outbox event:` in the Java logs. In pgAdmin, inspect both tables:

```sql
SELECT * FROM public.products ORDER BY id;
SELECT * FROM public.price_outbox ORDER BY id;
```

`outbox-schema.sql` creates only the extra outbox table if absent. Both row changes
are in the **same transaction**: either both commit or neither commits. The Java
publisher is deliberately visible code, not a Debezium outbox connector.

Once the app is running, if Kafka becomes unavailable, the API can still commit
its database transaction. Startup requires Kafka because topic creation is fail-fast.
Publishing logs an error, leaves events pending, and retries on the next scheduled
run. A database advisory transaction lock serializes publishers even across app
instances. This simple lab holds a DB transaction while waiting for Kafka and
is not optimized for high throughput. Published rows are retained for inspection.

Delivery is **at-least-once**, not exactly-once: Kafka may acknowledge a record
and then the database commit may fail, causing a resend. `eventId` is stable across
such retries, so a future stateful consumer can deduplicate it. Our consumer only
logs events; it does **not** implement deduplication. Repeating the HTTP request
creates a new event ID, not an idempotent API operation.

Direct pgAdmin updates to `products` do **not** create outbox events. Use the
`/kafka/a/...` endpoint for A; the original `/kafka/products/...` endpoint still
publishes only lesson 1 messages and never changes the database.

### B: Debezium embedded in Java (`kafka/embeddedcdc`)

Stop A first, then:

```sh
./gradlew bootRun --args='--spring.profiles.active=kafka-b'
```

```text
pgAdmin UPDATE products
             |
       PostgreSQL WAL
             |
       EmbeddedCdcEngine.start()
             |
       Debezium change callback in our Java app
             |
       KafkaTemplate.send() -> await acknowledgement
             |
       committer.markProcessed() / markBatchFinished()
             |
       java-cdc-products -> EmbeddedCdcConsumer
```

On its first run, look for `Embedded CDC event:` with `"op":"r"`: this is the
snapshot of existing products. Then use pgAdmin's Query Tool:

```sql
UPDATE public.products SET price = 399.00 WHERE id = 42;
```

The Java logs show `"op":"u"` with old/new values. Try an INSERT and DELETE too;
deletes include a change envelope and a null-value tombstone. A rolled-back
transaction produces no committed change event.

Use `GET /kafka/db/products` or `GET /kafka/db/products/42` to read the same table
through JPA. B doesn't need a Java write endpoint: its purpose is to capture writes
from pgAdmin or any other application.

Debezium still implements the WAL protocol. **Our Java code** builds its
configuration, starts/stops the engine, receives changes, sends them to Kafka,
and acknowledges processing only after Kafka acknowledges delivery. Ordered,
single-threaded event handling keeps source order during publishing.

B uses its own replication slot, `java_shop_products`, separate from the earlier
Connect slot. Only one B instance may use that slot and checkpoint file at a time.
Its local checkpoint file is `.local/kafka-cdc/offsets.dat` (gitignored and
preserved by `gradlew clean`). Stop the app gracefully with Ctrl-C. On restart,
it resumes from saved source progress; a failure before flushing the checkpoint
can replay events. Again, delivery is at-least-once, not exactly-once.

If the engine fails asynchronously, look for `Embedded CDC stopped:` and the
exception; the HTTP server may remain running, but CDC is no longer healthy.
Resolve the logged cause and restart the app. Kafka send failures are not
acknowledged to Debezium. Do not delete the checkpoint file independently of
database/slot state: that can trigger a new snapshot and duplicates.

Stopped replication slots retain WAL, including the original Connect slot.
Monitor disk usage; this is a local learning setup, not a production deployment.
Deleting Docker volumes does **not** delete B's host checkpoint: when intentionally
resetting the database, also reset the B checkpoint with the app stopped and plan
for a new snapshot. Never remove checkpoints merely to hide a capture error.

### Read the Java code in execution order

Paths below are relative to `src/main/java/learn/tech_labs`.
Use this order to follow the behavior rather than treating it as a black box:

| Flow | Code order |
| --- | --- |
| Shared DB | `kafka/database/ShopJpaConfig.java` -> `Product.java` -> `ProductController.java` |
| A | `kafka/outbox/OutboxConfig.java` -> `OutboxPriceController.java` -> `OutboxPriceService.java` -> `PriceOutbox.java` -> `OutboxPublisher.java` -> `OutboxConsumer.java` |
| B | `kafka/embeddedcdc/EmbeddedCdcConfig.java` -> `EmbeddedCdcEngine.java` (`start`, change callback, checkpoint acknowledgement, `stop`) -> `EmbeddedCdcConsumer.java` |

### Override connection settings

The shared connection is in `application-kafka.yaml`, not a separate DB file.
`SHOP_DB_URL`, `SHOP_DB_USER`, and `SHOP_DB_PASSWORD` override the JPA connection.
For B, also configure `SHOP_CDC_HOST`, `SHOP_CDC_PORT`, and `SHOP_CDC_DATABASE`
when changing the database; CDC uses a replication connection, not the JPA pool.
`SHOP_CDC_SLOT` and `SHOP_CDC_OFFSET_FILE` override its slot and checkpoint.
Never put real credentials in committed YAML.

### Java lesson tests

Fast checks need no external PostgreSQL:

```sh
./gradlew test --tests 'learn.tech_labs.kafka.outbox.OutboxTests' \
  --tests 'learn.tech_labs.kafka.KafkaPlaygroundTests'
```

The database integration tests are opt-in and use a separate `shop_java_tests`
database, not your product data. With PostgreSQL running, initialize it **once**:

```sh
docker compose --profile cdc exec postgres \
  psql -v ON_ERROR_STOP=1 -U postgres -d postgres -c 'CREATE DATABASE shop_java_tests;'

docker compose --profile cdc exec -T postgres \
  psql -v ON_ERROR_STOP=1 -U postgres -d shop_java_tests < cdc/init.sql

SHOP_INTEGRATION_TESTS=true ./gradlew test \
  --tests 'learn.tech_labs.kafka.outbox.OutboxDatabaseTests' \
  --tests 'learn.tech_labs.kafka.embeddedcdc.EmbeddedCdcDatabaseTests'
```

They use real embedded Kafka brokers. A checks atomic rollback, committed
database prices, publishing and acknowledgement; B checks snapshots, SQL
insert/update/delete, old/new values, tombstones, and rollback exclusion.

## Troubleshooting

| Symptom | Check / action |
| --- | --- |
| Port 8080 already in use | Stop the previous Spring app. To inspect the listener on macOS, run `lsof -nP -iTCP:8080 -sTCP:LISTEN`. |
| Consumer says no `group.id` | Activate the correct profile through program arguments; enabling a project switch alone does not load its YAML. |
| pgAdmin says database `shop` does not exist | Verify you used port **5433**, not your laptop's other PostgreSQL on 5432. |
| No container CDC events | Run `docker compose --profile cdc ps -a` and check the connector status on port 8083. Both its connector and task must be `RUNNING`. |
| No B events in Java | Confirm profile `kafka-b`, inspect `Embedded CDC stopped:` errors, and verify your SQL transaction committed. Connect may remain stopped: B does not use it. |
| No A event after a pgAdmin UPDATE | Expected: A only creates events through its Java write API. Use B for direct table changes. |
| A outbox rows remain unpublished | Inspect publisher errors and Kafka connectivity. Rows remain pending for retry rather than being silently discarded. |

To stop the full infrastructure without deleting data:

```sh
docker compose --profile cdc down
```

Do not use `down -v` for ordinary shutdown: it deletes the database and Kafka
history. B's host checkpoint survives Docker volume deletion, so intentional
resets require coordinated checkpoint/database cleanup as described above.
