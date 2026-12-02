# Exercise 8 — The crash report, live

## Part 0: Setup

Using only `docker compose down` and then `docker compose up -d` was not enough for me, I had to manually remove all 3 containers and was only able to restart them later on.

## Part 1

### Step 1: Read and run the example

> Sections 1-4 of the notebook hold all the code: the Spark query (read, crash report, write) and the two teams' readers (`pager`, `ops_view`); section 5 runs it (~3 minutes). While it runs, watch the query in the **Spark UI** (*Structured Streaming*) and the topic `crash_alerts` in Kafka UI. Keep the Spark UI open for the whole exercise: it shows what your query does in every micro-batch. Which team is not served, and why?

| Piece | What happens there |
|---|---|
| `read_stream()` | Kafka source; each micro-batch reads the new offsets of `logs`. Adds `event_time` (when it happened on the phone). |
| `withWatermark("event_time", "5 seconds")` | Spark tracks the largest event time seen. **Watermark = max event time − 5 s.** |
| `crash_report()` | counts severe crashes per 10-s window and user, keeps counts > 2. The counts are the **state**. |
| `mode="append"` | a row is written **once, when the watermark passes the end of its window**. |
| `foreachBatch(write_batch)` | writes the micro-batch to `crash_alerts`, then `crash_point`, then Spark records the batch in the **checkpoint**. |

<details>
<summary>Output of <code>cell 12/18</code> (start query)</summary>

~~~text
    2 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   53 s  the query stopped right after writing alerts (simulated crash)
   55 s  query restarted from its checkpoint
  132 s  260,000 records written (13,014 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,014 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 659 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 6.7 s · p95 7.2 s         MET
  problems paged                                        602 of 659 (91.4 %)
  messages in crash_alerts → pages                      678 → 602
    ignored: repeats (written again after the restart)  76
    ignored: updates (a new count, same problem)        0

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             576 of 659 (87.4 %)           NOT MET
    missing: a problem not in the report                57
    wrong count                                         26
    extra: in the report, but not a problem             0
    for example (interval in UTC):
      user_1239  09:31:00-09:31:10   report: 3     truth: 4     1 of its crashes arrived 21 s late
      user_1523  09:31:00-09:31:10   report: 3     truth: 4     1 of its crashes arrived 12 s late
      user_1096  09:31:00-09:31:10   report: none  truth: 3     1 of its crashes arrived 27 s late
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 7.2 s, needs ≤ 20 s) · operations team NOT served (87.4 % correct, needs ≥ 99 %)
~~~
</details>

All alerts are all written at the same time (9:33:06), as due to the append mode (defined in cell 12), all alerts are written in the same micro-batch, in the one just after the watermark passes the window end. The watermark takes 5 sec, then 2 sec until the next micro-batch sees newer events.

<details>
<summary>Output of <code>cell 13/18</code> (show alerts)</summary>

~~~text
written at  interval (UTC)       after its end   user       crashes
09:33:06    09:32:50-09:33:00            6.5 s   user_1036        3
09:33:06    09:32:50-09:33:00            6.5 s   user_1126        5
09:33:06    09:32:50-09:33:00            6.5 s   user_1123        3
09:33:06    09:32:50-09:33:00            6.5 s   user_1174        4
09:33:06    09:32:50-09:33:00            6.5 s   user_1465        3
09:33:06    09:32:50-09:33:00            6.5 s   user_1620        3
09:33:06    09:32:50-09:33:00            6.5 s   user_1145        4
09:33:06    09:32:50-09:33:00            6.5 s   user_1642        3
09:33:06    09:32:50-09:33:00            6.5 s   user_1545        4
09:33:06    09:32:50-09:33:00            6.5 s   user_1923        3
~~~
</details>


**Which team is not served, and why?** <br>
The **operations team** (87.4 % correct, needs ≥ 99 %: 57 problems missing, 26 with a wrong count). The watermark of 5 sec tells Spark to drop the state of an interval 5 sec after its end, so crashes that arrive later than that are not counted any more (the examples in the output: crashes that arrived 12 sec, 21 sec and 27 sec late). A problem with exactly 3 crashes falls to 2 and disappears (*missing*), one with more crashes gets a lower count (*wrong count*). The on-call engineer is served (p95 7.2 sec ≤ 20 sec), but also loses some: only 602 of 659 problems were paged at all, for the same reason.

### Step 2: Choose an architecture

> - **A — Wait:** one stream that waits long enough for late records (watermark 30 s). Every alert is final.
> - **B — Alert early, correct later:** one stream that sends an alert as soon as it sees 3 crashes and a new version whenever the count changes (output mode `update`). Readers keep the latest version of each alert.
> - **C — Stream for speed, batch for correctness (Lambda):** a fast stream for the on-call engineer; the operations team gets a report computed in batch from the lake, with Exercise 7's job.

**My choise is B &ndash; alert early, correct later.** *Alert time* no longer depends on the watermark: the row is written in the micro-batch in which the 3rd crash arrives (usually *before* the interval has ended). Late records still update the state, and a **new version** of the alert is written. 

**Costs**:
- every reader of `crash_alerts` must handle several messages for one key: *updates* (same key, new count) and *repeats* (same key, same count, from the replay after a crash);
- nobody waits, but the ops team may only treat a row as final about 30 s (+ batch) after its interval ended;
- the on-call engineer may see "3" first and learn later that it was 5;
- alerts and report cannot disagree in the end: same stream, same code.

**Why not A?** <br>
Append mode writes a row only after the watermark passes its window end: $$\text{delay} \approx 30 \text{ sec} + ~ 2 \text{ sec micro-batch} \Rightarrow 32 \text{ sec} > 20 \text{ sec}.$$Ops would be served (30 sec covers the late records), but the on-call engineer would not.

**Why not C (Lambda)?**<br>
It also meets both requirements as B, but needs two code paths (stream and batch) It makes the ops team wait for the batch job, and the alerts and the report can disagree (late crashes are missing from the alerts but present in the report). As B has only one code path, the crashes will be both in alerts and the report.

### Step 3: Implement `start_query()`

> Implement `start_query()` (section 6 of the notebook). For C, also `ops_report()`.

I am implementing only `start_query()`, as I choose Architecture B, which means that `ops_report()` isn't necessary.

Spark keeps the state of an interval until the watermark (latest event time seen minus 30 s) has passed its end. Late records (up to 30 s) still reach the counts, so the *latest* version of every alert is correct. The state is dropped afterwards (bounded memory).

In thw `write_alerts()` function, using `mode="update"` means that a row is written as soon as it exists, and rewritten whenever the count changes.

~~~python
def start_query():
    records = read_stream().withWatermark("event_time", "30 seconds")
    return write_alerts(crash_report(records), mode="update")
~~~

### Step 4: Check it

> Check it (section 7): `check_all(start_query, pager, ops_view)` runs your query on 2 minutes of live records and restarts it once. For C: `check_all(start_query, pager, ops_report=ops_report)`.

Output of section 7 (cell 17):

~~~text
    1 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   46 s  the query stopped right after writing alerts (simulated crash)
   48 s  query restarted from its checkpoint
  131 s  260,000 records written (13,014 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,014 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 647 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 -1.0 s · p95 16.9 s       MET
    (negative: paged before the interval was over)
  problems paged                                        647 of 647 (100.0 %)
  messages in crash_alerts → pages                      821 → 647
    ignored: repeats (written again after the restart)  2
    ignored: updates (a new count, same problem)        172

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             647 of 647 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 16.9 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
~~~

### Step 5: Look inside

> Look inside (section 8): right after your check, take the three Spark UI screenshots the notebook asks for.

#### 5.1 The runs (`ui-runs.png`)
 
![ui-runs](ui-runs.png)
 
The first two rows are my architecture B (ID `6e8a817e-...`), the last two are the example of step 1 (ID `0e69df78-...`). Each check has two runs with the **same ID** and different Run IDs: the first is `FAILED` (the simulated crash in `crash_point`, after batch 65 was written to Kafka), the second continues and finishes. The two checks have different IDs because `check_all` deletes the checkpoint first (`reset()`).
 
**What did the restart reuse from the checkpoint?**
- the **query ID**, so it is the same query, only a new run;
- the **offsets**: it continued where the first run stopped instead of at `latest` (batch numbering went on: 65 → 192);
- the **state and the watermark**: the counts of the intervals open at the crash. This is why the report is 100 % correct after the restart.
Not prevented: the micro-batch that was written to Kafka but not yet noted in the checkpoint was processed again (2 repeats here, 76 in the example).
 
**Which architecture of Exercise 7 does this resemble?** The one with the **separate state file**: data is written first, the position saved afterwards. A stop in between writes the same data again: *at-least-once*. It is not like the lake with the atomic `publish`, because the Kafka write and the checkpoint are not one atomic step.
#### 5.2 Batch duration and watermark gap (`ui-delay.png`)
 
![ui-delay](ui-delay.png)
 
A micro-batch takes about **0.4-0.75 s**; the Global Watermark Gap is constant at about **30.5 s**, as configured.
 
**What does that say about the alert delay?** In `update` mode the alert does not wait for the watermark, so the 30 s gap is not part of the delay (p50 -1.0 s, p95 16.9 s). In the example (`append`) the gap *was* the delay (5 s + batch = 6.5 s). In B the alert is written in the micro-batch that sees the crash that completes the problem. A page 16.9 s after the interval end is only possible if that crash was itself a **late record**, since a batch takes under 1 s. So p95 is set by the late records (5 %, up to 30 s), not by Spark, and the 20 s limit is met with only about 3 s of margin.
 
#### 5.3 State and late rows (`ui-state.png`)
 
![ui-state](ui-state.png)
 
**What does the query keep?** A sawtooth of **2,000-2,600 state rows** (0.5-0.7 MB). Every 10 s about **630 rows are removed**: the (interval, user) pairs of one interval that the watermark has passed. The state holds about 4 intervals (30 s watermark + 10 s interval), so it is bounded. It contains all pairs with at least 1 crash, not only the ~80 alerts per interval, because the filter `crash_count > 2` comes after the aggregation.
 
**What does it lose?** **Late Rows Dropped By Watermark is 0**: no record was later than 30 s, which is why the report is 100 % correct. With the 5 s watermark of the example, 26 + 57 problems were wrong for this reason. The price is the larger state.

### The pager
 
> The pager: what did it ignore in your run, and why does your architecture produce those messages? What would the on-call engineer get without its `if`?

The pager is given in the notebook; it keeps the **first** message per key and ignores later ones.
 
**What did it ignore?** Of 821 messages it made 647 pages and ignored 174: **172 updates** (same problem, new count) and **2 repeats** (same message again).
 
**Why does B produce them?**
- *Updates:* in `update` mode an alert is written at the 3rd crash and **again whenever the count changes**, either by another crash in time (a 4th or 5th) or by a late record. The check does not separate the two, but I assume most are 4th/5th crashes.
- *Repeats:* the restart processes the last micro-batch again and writes the same rows a second time (at-least-once, see 5.1). There are only 2 because an `update` micro-batch holds few alerts; in the example (`append`) one micro-batch holds a whole interval, hence 76 repeats.
**Without the `if`**, the engineer would get one page per message: **821 pages for 647 problems**, 174 more (27 %), i.e. the same problem again with a higher count. The `if` is the work B moves to the reader: the stream may send an alert several times, the reader decides what is new. `ops_view` needs no such rule, since it keeps the latest message per key.