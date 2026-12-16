# Exercise 9 — The dashboard, on demand

## Part 0: setup

> Stop the containers of Exercise 8 (`docker compose down` in that folder). Then, in this folder (only Pinot
> is new, ~1.5 GB):
> 
> ```bash
> docker compose --profile generator pull
> docker compose up -d
> 
> docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
>   --create --topic logs --partitions 4 --replication-factor 1
> 
> docker compose run --rm generator
> ```
> 
> The generator writes 2,000,000 log records. Open <http://localhost:8888/?token=lab> and the notebook
> `work/exercise9.ipynb`. The **Pinot UI** is at <http://localhost:9000>, Kafka UI at <http://localhost:8080>.
> Docker needs at least 6 GB of memory.

✅ Everything ran succesfully.

<details>
<summary style="font-weight: bold;">Output of <code>docker compose run --rm generator</code></summary>

```text
[+] run 2/2
 ✔ Container kafka                            Healthy                                                                                                                                                                             0.1s
 ✔ Container exc_9-generator-run-2ac1fb9fd255 Created                                                                                                                                                                             0.1s
[main] INFO org.apache.kafka.clients.producer.ProducerConfig - Idempotence will be disabled because acks is set to 1, not set to 'all'.
[main] INFO org.apache.kafka.clients.producer.ProducerConfig - ProducerConfig values: 
	acks = 1
	auto.include.jmx.reporter = true
	batch.size = 131072
	bootstrap.servers = [kafka:29092]
	buffer.memory = 33554432
	client.dns.lookup = use_all_dns_ips
	client.id = producer-1
	compression.type = snappy
	connections.max.idle.ms = 540000
	delivery.timeout.ms = 120000
	enable.idempotence = false
	interceptor.classes = []
	key.serializer = class org.apache.kafka.common.serialization.StringSerializer
	linger.ms = 50
	max.block.ms = 60000
	max.in.flight.requests.per.connection = 5
	max.request.size = 1048576
	metadata.max.age.ms = 300000
	metadata.max.idle.ms = 300000
	metric.reporters = []
	metrics.num.samples = 2
	metrics.recording.level = INFO
	metrics.sample.window.ms = 30000
	partitioner.adaptive.partitioning.enable = true
	partitioner.availability.timeout.ms = 0
	partitioner.class = null
	partitioner.ignore.keys = false
	receive.buffer.bytes = 32768
	reconnect.backoff.max.ms = 1000
	reconnect.backoff.ms = 50
	request.timeout.ms = 30000
	retries = 2147483647
	retry.backoff.ms = 100
	sasl.client.callback.handler.class = null
	sasl.jaas.config = null
	sasl.kerberos.kinit.cmd = /usr/bin/kinit
	sasl.kerberos.min.time.before.relogin = 60000
	sasl.kerberos.service.name = null
	sasl.kerberos.ticket.renew.jitter = 0.05
	sasl.kerberos.ticket.renew.window.factor = 0.8
	sasl.login.callback.handler.class = null
	sasl.login.class = null
	sasl.login.connect.timeout.ms = null
	sasl.login.read.timeout.ms = null
	sasl.login.refresh.buffer.seconds = 300
	sasl.login.refresh.min.period.seconds = 60
	sasl.login.refresh.window.factor = 0.8
	sasl.login.refresh.window.jitter = 0.05
	sasl.login.retry.backoff.max.ms = 10000
	sasl.login.retry.backoff.ms = 100
	sasl.mechanism = GSSAPI
	sasl.oauthbearer.clock.skew.seconds = 30
	sasl.oauthbearer.expected.audience = null
	sasl.oauthbearer.expected.issuer = null
	sasl.oauthbearer.jwks.endpoint.refresh.ms = 3600000
	sasl.oauthbearer.jwks.endpoint.retry.backoff.max.ms = 10000
	sasl.oauthbearer.jwks.endpoint.retry.backoff.ms = 100
	sasl.oauthbearer.jwks.endpoint.url = null
	sasl.oauthbearer.scope.claim.name = scope
	sasl.oauthbearer.sub.claim.name = sub
	sasl.oauthbearer.token.endpoint.url = null
	security.protocol = PLAINTEXT
	security.providers = null
	send.buffer.bytes = 131072
	socket.connection.setup.timeout.max.ms = 30000
	socket.connection.setup.timeout.ms = 10000
	ssl.cipher.suites = null
	ssl.enabled.protocols = [TLSv1.2, TLSv1.3]
	ssl.endpoint.identification.algorithm = https
	ssl.engine.factory.class = null
	ssl.key.password = null
	ssl.keymanager.algorithm = SunX509
	ssl.keystore.certificate.chain = null
	ssl.keystore.key = null
	ssl.keystore.location = null
	ssl.keystore.password = null
	ssl.keystore.type = JKS
	ssl.protocol = TLSv1.3
	ssl.provider = null
	ssl.secure.random.implementation = null
	ssl.trustmanager.algorithm = PKIX
	ssl.truststore.certificates = null
	ssl.truststore.location = null
	ssl.truststore.password = null
	ssl.truststore.type = JKS
	transaction.timeout.ms = 60000
	transactional.id = null
	value.serializer = class org.apache.kafka.common.serialization.StringSerializer

[main] INFO org.apache.kafka.common.utils.AppInfoParser - Kafka version: 3.6.1
[main] INFO org.apache.kafka.common.utils.AppInfoParser - Kafka commitId: 5e3c2b738d253ff5
[main] INFO org.apache.kafka.common.utils.AppInfoParser - Kafka startTimeMs: 1797106961662
Starting generator: Topic=logs, TargetRPS=20000, Broker=kafka:29092, MaxRecords=2000000, LateRate=0.0, LateMaxMs=0, KeyByUser=false
[kafka-producer-network-thread | producer-1] INFO org.apache.kafka.clients.Metadata - [Producer clientId=producer-1] Cluster ID: hgb-bigdata-kafka-01
Status: Sent 20,000 records
Status: Sent 40,000 records
Status: Sent 60,000 records
...
Status: Sent 1,980,000 records
Status: Sent 2,000,000 records
Finished: Sent 2,000,000 records. Shutting down.
[main] INFO org.apache.kafka.clients.producer.KafkaProducer - [Producer clientId=producer-1] Closing the Kafka producer with timeoutMillis = 9223372036854775807 ms.
[main] INFO org.apache.kafka.common.metrics.Metrics - Metrics scheduler closed
[main] INFO org.apache.kafka.common.metrics.Metrics - Closing reporter org.apache.kafka.common.metrics.JmxReporter
[main] INFO org.apache.kafka.common.metrics.Metrics - Metrics reporters closed
[main] INFO org.apache.kafka.common.utils.AppInfoParser - App info kafka.producer for producer-1 unregistered
```
</details>

## Part 1

> 1. **Run the example** (sections 1-3 of the notebook: the table that reads the topic, the two panels as
>    SQL, the raw records without any index; `check_all`, ~3 minutes, with the Pinot UI open). Which
>    requirements are not met? Look at *SCALES*: does each panel spend its work on **finding** rows or on
>    **counting** them?

<details>
<summary><b>Output</b> of <code>cell 8/19</code>:</summary>

```text
tables logs created; Pinot reads the topic `logs` (2,000,000 records) into them
  ...   0 s  records read: logs: starting
  ...  16 s  records read: logs: 400,000
  ...  32 s  records read: logs: 1,200,000
  ... all of the topic read after 51 s
   69 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
   82 s  the dashboard cannot keep up (queries pile up): load stopped after 8 s; waiting for the queries still running
  129 s  120,000 live records written (6,019 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (2,000,000 records before the check) into logs in 51 s;
           then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           141 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 5,000 ms · p95 5,000 ms       NOT MET
    time per answer alone (one query, nothing else running) 1,861 ms
    answers that failed or took over 5 s                    80 of 81
  error rate: time per answer, 50 screens refreshing        p50 5,000 ms · p95 5,000 ms       NOT MET
    time per answer alone (one query, nothing else running) 105 ms
    answers that failed or took over 5 s                    72 of 81
    the screens stopped after 8 s of 45 s                   queries piled up

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   2,039,997                         NOT MET
    values scanned to find the rows (filter)                2,033,397
    records read (the rows found)                           6,600
    values read to count them (aggregate)                   13,200
  error rate: records touched per query                     2,000,000                         NOT MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           2,000,000
    values read to count them (aggregate)                   4,000,000

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.0 s · p95 0.0 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  141 of 141 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       37 ms                             MET
  which IP addresses caused the most vulnerability alerts?  1,287 ms                          MET

COST: what the tables store
  logs: rows                                                2,120,000
  logs: size of its sealed segments                         404 MB

RESULT: NOT fast · NOT scales · fresh · correct · new questions answered
```

Not met: **Fast** (both panels hit the 5 s limit once the 50 screens refresh, the queries pile up) and **Scales** (2.04 M and 2.00 M records touched per query). The rest is met. The crash report spends its work on **finding** (2,033,397 values scanned to read only 6,600 rows); the error rate on **counting** (nothing to find, all 2,000,000 records are read and added up).

</details>

> 2. **Design** (sections 4-5 of the notebook): for each panel, decide where its work should happen (when a
>    screen asks or when a record arrives; in `logs` or in a new table) and which Pinot features do it. Section 4
>    is the toolbox: indexes, ingestion transforms, a star-tree index, a rollup table, each with what it costs.
>    The lecture slides "Where does the work happen?" and "Precomputing pays when many rows become few" help.
>    One design for both panels or one per panel: your call. Stuck? Section 5 has hints.

**Crash report:** mostly a *finding* problem (severe crashes are about 0.3 % of the loaded records and about 3 % of the live ones) with almost no reduction to gain from counting in advance, so it stays at **query time** in `logs`: a text index on `content` finds the word `crash`, an inverted index on `severity` finds High/Critical, and only the matching rows are read. <br>
**Error rate:** a *counting* problem (every record, 3 statuses per interval); an index cannot count, so the work moves to **write time**: a second table `logs_errors` on the same topic (ingestion transform `interval_start` + `COUNT(*)` rollup), and the query only sums a few pre-counted rows.

**Rejected:** a rollup or star-tree for the crash report as well. Precomputing only pays when many records fall into few groups; the severe crashes are spread over 1,000 users, so a group holds about one or two records and a rollup would store about as many rows as it replaces, and it would hard-code "severe" into the table.

- **What the tables store:** `logs` keeps all the raw records (240,000 rows, 22 MB sealed in the last check) plus a
  text index and two inverted indexes (`severity`, `user_id`): more disk and more work for every record that arrives.
  `logs_errors` stores one row per interval and status (42 rows, nothing sealed yet), so its size does not depend on
  how many records the log has. Pinot reads the topic twice, once per table.
- **A new panel next month, crashes of *any* severity:** the crash report only drops `AND severity IN (...)`; nothing
  changes in Pinot, and the text index already covers all the past records. A new panel on the rollup side (a different
  grouping, e.g. by severity) is different: `logs_errors` has no such column, and a new transform only applies to
  records read after it. It needs a new rollup table that reads the topic again from the first record (as long as
  Kafka still holds them), or a slow query on `logs`. That is the price of doing the work at write time: the question
  is fixed in advance.

> 3. **Implement** it (section 5): your tables and the two queries.
```python
# logs: the raw records.
schema = copy.deepcopy(SCHEMA)
logs = realtime_table(schema)
logs["tableIndexConfig"]["invertedIndexColumns"] = ["severity", "user_id"]   # severity: crash report, user_id: new questions
logs["tableIndexConfig"].update(RAW_CONTENT)                                  # content stored as it is
logs["fieldConfigList"] = TEXT_INDEX                                          # word -> rows, for TEXT_MATCH

# logs_errors: a rollup on the same topic.
# Error rate is counted when a record arrives
ERRORS_SCHEMA = {
    "schemaName": "logs_errors",
    "dimensionFieldSpecs": [{"name": "status", "dataType": "STRING"}],
    "metricFieldSpecs": [{"name": "records", "dataType": "LONG"}],            # how many records the row stands for
    "dateTimeFieldSpecs": [{"name": "interval_start", "dataType": "LONG", "format": "1:MILLISECONDS:EPOCH",
                            "granularity": "10:SECONDS"}],
}
errors = realtime_table(ERRORS_SCHEMA, "interval_start")
errors["ingestionConfig"] = {"transformConfigs": [TRANSFORMS[0]],                           # interval_start
                             "aggregationConfigs": ROLLUP_INGESTION["aggregationConfigs"]}  # records = COUNT(*)
errors["tableIndexConfig"]["noDictionaryColumns"] = ["records"]

TABLES = [(schema, logs), (ERRORS_SCHEMA, errors)]

CRASH_REPORT = """
SELECT FLOOR("timestamp" / 10000) * 10000 AS interval_start, user_id, COUNT(*) AS crash_count
FROM logs
WHERE TEXT_MATCH(content, 'crash') AND severity IN ('High', 'Critical')
GROUP BY interval_start, user_id
HAVING COUNT(*) > 2
LIMIT 100000"""

ERROR_RATE = """
SELECT interval_start, status, SUM(records) AS records
FROM logs_errors
GROUP BY interval_start, status
LIMIT 100000"""
```

> 4. **Check** it (section 6): `check_all(TABLES, CRASH_REPORT, ERROR_RATE)`.
**Output** of `cell 17/19`:

```text
tables logs, logs_errors created; Pinot reads the topic `logs` (120,000 records) into them
  ...   0 s  records read: logs: 1,068, logs_errors: starting
  ... all of the topic read after 11 s
   15 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
   65 s  450 dashboard refreshes done; waiting for the last answers
   75 s  120,000 live records written (6,019 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (120,000 records before the check) into logs, logs_errors in 11 s;
           then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           134 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 18 ms · p95 30 ms             MET
    time per answer alone (one query, nothing else running) 20 ms
  error rate: time per answer, 50 screens refreshing        p50 8 ms · p95 12 ms              MET
    time per answer alone (one query, nothing else running) 9 ms

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   4,031                             MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           4,031
    values read to count them (aggregate)                   8,062
  error rate: records touched per query                     21                                MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           21
    values read to count them (aggregate)                   63

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.0 s · p95 0.0 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  134 of 134 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       13 ms                             MET
  which IP addresses caused the most vulnerability alerts?  57 ms                             MET

COST: what the tables store
  logs: rows                                                240,000
  logs: size of its sealed segments                         22 MB
  logs_errors: rows                                         42
  logs_errors: size of its sealed segments                  none sealed yet

RESULT: fast · scales · fresh · correct · new questions answered
```

> 5. **Look inside** (section 7): take the three screenshots of the Pinot UI the notebook asks for.

```python
print("MY ERROR RATE:", ERROR_RATE)
print("EXAMPLE ERROR RATE:", EXAMPLE_ERROR_RATE)
sql(ERROR_RATE)            # the stats of yours ...
sql(EXAMPLE_ERROR_RATE)    # ... and of the example: compare numDocsScanned, numEntriesScannedInFilter/PostFilter
explain(ERROR_RATE)        # read from the bottom up
segments("logs")           # sealed segments with their Kafka offsets (ui-segment.png shows one in the UI)
```

**Output** of `cell 19/19`
```text
MY ERROR RATE: 
SELECT interval_start, status, SUM(records) AS records
FROM logs_errors
GROUP BY interval_start, status
LIMIT 100000
EXAMPLE ERROR RATE: 
SELECT FLOOR("timestamp" / 10000) * 10000 AS interval_start, status, COUNT(*) AS records
FROM logs
GROUP BY interval_start, status
LIMIT 100000
interval_start          status         records
 1797349280000         Failure          6762.0
 1797349120000            Info          3438.0
 1797349100000         Warning          6570.0
 1797349060000         Failure          3326.0
 1797349270000            Info          6703.0
 1797349310000         Failure          6527.0
 1797349260000         Failure          3325.0
 1797349090000         Failure          6519.0
 1797349120000         Warning          3498.0
 1797349270000         Warning          6935.0
... 42 rows in total

timeUsedMs 4  numDocsScanned 42  numEntriesScannedInFilter 0  numEntriesScannedPostFilter 126  numSegmentsQueried 1  numConsumingSegmentsQueried 1  totalDocs 42
interval_start          status         records
1797349300000.0         Warning            6570
1797349260000.0         Failure            3325
1797349080000.0         Warning            6617
1797349070000.0         Warning            6933
1797349060000.0            Info            3464
1797349290000.0         Warning            6716
1797349310000.0            Info            6358
1797349090000.0         Failure            6519
1797349310000.0         Failure            6527
1797349320000.0         Failure            3379
... 42 rows in total

timeUsedMs 18  numDocsScanned 240,000  numEntriesScannedInFilter 0  numEntriesScannedPostFilter 480,000  numSegmentsQueried 3  numConsumingSegmentsQueried 1  totalDocs 240,000
BROKER_REDUCE(limit:100000)
COMBINE_GROUP_BY
PLAN_START(numSegmentsForThisPlan:1)
GROUP_BY(groupKeys:interval_start, status, aggregations:sum(records))
PROJECT(records, interval_start, status)
DOC_ID_SET
FILTER_MATCH_ENTIRE_SEGMENT(docs:42)
segment                                        records   Kafka offsets (partition: from - to)   state
logs__0__0__20261215T1540Z                      100000   0: 0 - 100000                          sealed (on disk, final)
logs__0__1__20261215T1541Z                      100000   0: 100000 - 200000                     sealed (on disk, final)
logs__0__2__20261215T1541Z                       40000   0: 200000 - ...                        consuming (in memory, queryable, still growing)
```

### Inside Pinot

- **How much less work:** the error rate gained most. On the same log (240,000 rows) the example query reads
  `240,000` records (`numDocsScanned`, 480,000 values to aggregate, 18 ms), mine reads `42` rows (126 values, 4 ms,
  `ui-stats.png`): about `5,700` times less.
- **Which operator:** read from the bottom up, the plan (`ui-plan.png`) starts with
  `FILTER_MATCH_ENTIRE_SEGMENT(docs:42)` on **`logs_errors`**: no filter has to run, it just takes the 42 rows, and
  `GROUP_BY(... sum(records))` adds them up. The counting of the 240,000 records was already done at write time, in
  the other table.
- **Where Pinot remembers where it stopped:** in the segments. Each sealed segment stores the Kafka offsets it holds
  (`segment.realtime.startOffset` / `endOffset`; `ui-segment.png`: `logs__0__0__20261215T1540Z`, 0 to 100000), there is no consumer group; after a restart Pinot
  continues after the last sealed segment and re-reads the consuming part. That is **architecture B of Exercise 7
  ("the lake is the truth")**: the position is found in the stored data itself, not in a separate state file (A),
  and nothing is deduplicated afterwards (C). A segment is built first and only then registered with its offsets,
  like the staging folder that is moved into the lake in one step.
- **Late records without a watermark:** a late record is one more row; the query takes the interval from the
  record's own timestamp, so the next refresh counts it in the right interval and nothing has to be finalized.
  Compared with Exercise 8 this behaves like architecture B (alert early, correct later) but without any state or
  watermark in a query: the cost is that an interval is **never final** (a number on the screen can still grow),
  that the work is repeated at every refresh, and that nothing is ever dropped, so the records must be kept.