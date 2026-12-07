# Results: one table, one owner per subscriber

Run on 2026-12-07 with `matrix.sh` (Postgres 17.12, the setups in [README.md](README.md)), on a cloud container with 4 cores of an Intel Xeon and 16 GB. The raw runs are in [`results-pg17.jsonl`](results-pg17.jsonl); these tables are `node summarize.ts results-pg17.jsonl`.

Server CPU is in cores, above what the writes alone cost Postgres. It counts Postgres and the tool's container, and, for Kyber, LISTEN/NOTIFY and polling, the app process that holds the subscribers. Client CPU is the client libraries of the other tools, which in production run in browsers. Each write reaches exactly one subscriber.

### 100 subscribers, 20 writes a second

| Tool | Latency p50 | p99 | max | Server CPU, writing | Server CPU, idle | Client CPU | Subscribe all | Missed | Wrong |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| kyber | 0.5 ms | 1.6 ms | 4.4 ms | 0.02 | 0.004 | – | 0.1 s | 0 | 0 |
| listen-notify | 0.7 ms | 1.0 ms | 1.3 ms | 0.02 | 0.003 | – | 0.0 s | 0 | 0 |
| poll-1000ms | 457 ms | 985 ms | 998 ms | 0.05 | 0.045 | – | 0.0 s | 0 | 0 |
| electric | 3.2 ms | 5.7 ms | 19.8 ms | 0.12 | 0.009 | 0.04 | 0.4 s | 0 | 0 |
| zero | 23.8 ms | 123 ms | 223 ms | 0.31 | 0.021 | 0.69 | 6.0 s | 0 | 0 |
| supabase-realtime | 266 ms | 522 ms | 530 ms | 0.08 | 0.014 | 0.00 | 0.1 s | 0 | 0 |
| hasura | 505 ms | 996 ms | 1004 ms | 0.01 | 0.011 | 0.00 | 2.0 s | 0 | 0 |

### 100 subscribers, 200 writes a second

| Tool | Latency p50 | p99 | max | Server CPU, writing | Server CPU, idle | Client CPU | Subscribe all | Missed | Wrong |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| kyber | 0.2 ms | 0.4 ms | 3.7 ms | 0.11 | 0.004 | – | 0.1 s | 0 | 0 |
| listen-notify | 0.3 ms | 0.6 ms | 7.4 ms | 0.08 | 0.003 | – | 0.0 s | 0 | 0 |
| poll-1000ms | 510 ms | 993 ms | 1000 ms | 0.04 | 0.054 | – | 0.0 s | 0 | 0 |
| electric | 2.1 ms | 4.6 ms | 12.0 ms | 0.71 | 0.009 | 0.18 | 0.3 s | 0 | 0 |
| zero | 362 ms | 798 ms | 970 ms | 1.61 | 0.023 | 1.03 | 6.0 s | 0 | 0 |
| supabase-realtime | 12.5 ms | 266 ms | 458 ms | 1.02 | 0.012 | 0.02 | 0.1 s | 0 | 0 |
| hasura | 506 ms | 1002 ms | 1015 ms | 0.01 | 0.011 | 0.01 | 2.1 s | 0 | 0 |

### 1000 subscribers, 20 writes a second

| Tool | Latency p50 | p99 | max | Server CPU, writing | Server CPU, idle | Client CPU | Subscribe all | Missed | Wrong |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| kyber | 0.5 ms | 1.6 ms | 3.0 ms | 0.03 | 0.007 | – | 0.2 s | 0 | 0 |
| listen-notify | 0.6 ms | 0.9 ms | 1.9 ms | 0.02 | 0.003 | – | 0.1 s | 0 | 0 |
| poll-1000ms | 485 ms | 995 ms | 999 ms | 0.17 | 0.201 | – | 0.1 s | 0 | 0 |
| electric | 2.6 ms | 5.5 ms | 20.1 ms | 0.23 | 0.006 | 0.10 | 3.1 s | 0 | 0 |
| supabase-realtime | 298 ms | 675 ms | 710 ms | 0.36 | 0.021 | 0.01 | 0.8 s | 0 | 0 |
| hasura | 524 ms | 1012 ms | 1025 ms | 0.07 | 0.072 | 0.01 | 20.3 s | 0 | 0 |

### 1000 subscribers, 200 writes a second

| Tool | Latency p50 | p99 | max | Server CPU, writing | Server CPU, idle | Client CPU | Subscribe all | Missed | Wrong |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| kyber | 0.2 ms | 0.3 ms | 4.9 ms | 0.09 | 0.006 | – | 0.2 s | 0 | 0 |
| listen-notify | 0.2 ms | 0.5 ms | 7.0 ms | 0.06 | 0.003 | – | 0.1 s | 0 | 0 |
| poll-1000ms | 509 ms | 989 ms | 1000 ms | 0.16 | 0.201 | – | 0.1 s | 0 | 0 |
| electric | 2.0 ms | 6.5 ms | 18.8 ms | 0.92 | 0.006 | 0.17 | 2.9 s | 0 | 0 |
| supabase-realtime | 14042 ms | 26371 ms | 26492 ms | 1.02 | 0.024 | 0.01 | 0.8 s | 1464 | 765 |
| hasura | 526 ms | 1015 ms | 1028 ms | 0.07 | 0.062 | 0.01 | 20.3 s | 0 | 0 |

Zero at 1,000 subscribers is not measured. Each Zero client is a full client with its own store, and 1,000 of them in the benchmark's one Node process held it at a full core and 2.2 GB for minutes without finishing subscribing, while zero-cache sat mostly idle: that would measure the benchmark, not Zero. At 100 subscribers and 200 writes a second the same process is at a full core (client CPU 1.03), so Zero's latency there is partly the benchmark's too.

## What this shows

- **On this workload, Kyber and a hand-built LISTEN/NOTIFY are the same.** Both deliver in well under a millisecond at the median and use about a tenth of a core at 200 writes a second; LISTEN/NOTIFY is a little cheaper. One table filtered by one column is the case where a trigger knows exactly which subscriber a change is for, so nothing here argues for Kyber over it. The cases that could are below.
- **Against the tools that run as a service, Kyber is faster and cheaper here.** Electric delivers in 2–3 ms at the median and uses 0.7–0.9 cores at 200 writes a second, against Kyber's 0.2 ms and 0.09–0.11 cores. Electric does that work in its own process beside Postgres, and Kyber inside Postgres.
- **Supabase Realtime's Postgres Changes waits on its poller and runs out at one core.** At 20 writes a second its latency is spread over the 500 ms it waits between polls that find nothing (its self-host default); at 200 writes a second it polls without stopping, and uses about one core. With 1,000 subscribers at 200 writes a second it fell behind: a median of 14 s, and 1,464 writes still undelivered after the 20 s settle time, which is what its 765 wrong results are. Supabase's docs say changes are processed on a single thread, and recommend Broadcast past about 3,000 subscribers.
- **Hasura uses the least server CPU, and is a second behind.** It batches every subscription into one SQL query a second: about 0.07 cores at 1,000 subscribers, at any write rate, and a median of half a second. Subscribing 1,000 took 20 s.
- **Polling costs the same with or without writes.** 0.2 cores at 1,000 subscribers polling once a second, idle or not, and a median of half a second.
- **Every tool delivered every write, and every final result matched a fresh query**, but for Supabase Realtime at the one setting where it fell behind.

## What it does not show

- Joins, aggregates and row-level security, which most of these tools cannot serve at all, and for which a LISTEN/NOTIFY trigger has to be written for each query.
- Many concurrent writers, where `NOTIFY`'s lock at commit serializes every transaction that notifies.
- Many subscribers to the same query, which Kyber reruns once.
- The cost of carrying Kyber's, polling's and LISTEN/NOTIFY's results from the app server to browsers, which the other tools include.
- One machine of 4 cores, shared by Postgres, the tool and the benchmark: the numbers compare these tools with each other, not with a production server.
