# Banking AI triage

[Java 17–21 implementation](java/) · Run the policy reviewer in Java alongside the original Kafka service.

**What should a payment operator see if a gateway times out and Kafka replays the event?**

This Java 17–21 and Spring Boot reference implementation keeps a durable inbox on the payment side. A separate read-only Python agent retrieves a versioned policy and uses a local language model to draft a note. Slow inference never holds a Kafka partition. No payment credentials, customer records or money movement are involved.

```mermaid
flowchart LR
  A[Signal API] -->|event UUID| K[Kafka · 6 partitions]
  K --> C[3 consumers]
  C --> D[(H2 inbox and conflicts)]
  R[Case API] --> D
  B[Read-only agent] -->|read and recheck| R
  B --> P[Scoped policy search]
  P --> Q[Local Qwen3]
  Q --> G[Check citation and schema]
  G --> H[Human review]
```

## Run the evidence path

Use Java 17–21, Maven 3.9 and Python 3.10+. The test starts its own KRaft broker. No Docker or weights are needed for these checks.

```sh
python3 -m unittest -v
mvn test
```

For an interactive demo, start a local Kafka broker on port 9092 with `docker compose up -d` or use an existing disposable broker. Run `mvn spring-boot:run`. In another terminal:

```sh
id=00000000-0000-0000-0000-000000000001
emit() {
  curl -sS -i http://127.0.0.1:8097/signals -H 'Content-Type: application/json' \
    -d "{\"id\":\"$id\",\"signal\":\"$1\"}"
}
emit TIMEOUT
emit TIMEOUT
# Wait for the consumer to materialize the case.
curl -i "http://127.0.0.1:8097/cases/$id"
python3 agent.py "$id"
```

Expect one case and evidence from **P02@3**. HTTP 202 acknowledges the broker write. The read can briefly return 404. Run `emit DISPUTE` with that same ID to trigger a conflict. After consumption, the read returns 409 and the agent prints `human_review` with exit code 2. Use a fresh UUID for each new exercise.

## Run the full local RAG path

On Apple Silicon, use a Python environment containing `mlx-lm==0.32.2` and an existing local directory for `mlx-community/Qwen3-8B-4bit`. Keep weights outside this repository. The opt-in test launches the agent against the live test server.

```sh
export MLX_MODEL=/absolute/path/to/local/weights
export HF_HUB_OFFLINE=1
mvn -DlocalModel=true test
# Alternatively, with the interactive server and an uncontested case
python3 agent.py "$id" --live
```

The agent reads a case, selects a search query, filters policy scope, retrieves by token overlap and requests one JSON draft. It checks the source version and reads the case again before displaying the result. Unknown signals, ambiguous matches and malformed responses go to review. A correct citation cannot guarantee factual accuracy. The evidence stays visible beside the unverified summary.

## Architecture decisions for an interview

| Failure | Design choice | Remaining risk |
|---|---|---|
| Consumer restarts after database commit | Replay into a unique event key with record acknowledgements | At-least-once delivery adds write pressure |
| Same key, changed payload | Keep the first observation and persist the conflict | A previously viewed draft can become stale |
| Model unavailable | Retrieve evidence independently and allow manual review | A live inference process needs a supervisor and timeout in production |
| Burst traffic | Partition by event ID and separate inference from ingestion | Ordering spans a single event ID. A payment lifecycle would need payment keys and sequence numbers |
| Restricted source | Scope before ranking and pass only one synthetic policy to the model | Scope is fixed. Real tenants require authenticated authorization and audit trails |

## Measuring the boundary

`BankTest.brokerBurst` sends 1,000 records for 250 IDs, then waits for six partition sentinels. `parallelReplay` exercises 2,000 concurrent insert attempts across 500 IDs directly against the inbox. Both verify final cardinality. The BENCH lines measure elapsed time on one machine including coordination. They do not predict production throughput.

For a real deployment, test a replicated broker and PostgreSQL under sustained load, observe consumer lag and p99 ingestion latency, exercise partition reassignment, and add dead-letter recovery for malformed records. The demo assumes trusted producers. The loopback server has no authentication. Keep it local and use synthetic inputs only.

Independent portfolio exercise built with Codex. The policies are fictional.
