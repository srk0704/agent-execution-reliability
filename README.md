# Agent execution reliability: what happens after a timeout

A small, reproducible experiment on one question: when an AI agent's tool call times out, what should the system do next? It accompanies the article *The Execution Problem: Why Autonomous AI Needs Reliable Infrastructure* by Hiral Raval and Siddhant Rajeev Kumar.

Parts of the implementation and the figures were created with ChatGPT's assistance.

## What it shows

Synthetic, single-item inventory reservations in SQLite, with injected failures. Selected outcomes (full list in `replacement-table-1.csv`; each row is one controlled case, not a failure rate):

| Case | Safeguards | Result |
|---|---|---|
| Timeout, retry under a **new** key | atomic receipt, version check off | 2 reservations, 10 units left (15 expected) |
| Timeout, retry under a **new** key | atomic receipt, version check on | stale-version rejection, 15 units left |
| Timeout, retry under the **same** key | atomic receipt, version check off | original result returned, 15 units left |
| Process killed between receipt and effect | receipt and effect committed **separately** | false confirmation, 0 reservations, 20 units left |
| Same crash | receipt and effect committed **atomically** | recovers to 1 reservation, 15 units left |
| Original request commits after a negative status read, new-key retry | atomic receipt, version off | 2 reservations, 10 units left |
| Same schedule, stable-key retry or hold-unknown | atomic receipt | 1 reservation, 15 units left |

## Reproduce

```bash
python3 agent_reliability_v2.py
```

Python standard library only. The script creates fresh temporary SQLite databases, terminates child processes with exit code 77 at controlled crash points, and overwrites the generated CSV and JSON files beside it. Seed `20261221`. Categorical outcomes reproduce under the script's explicit synchronization schedule; timing values vary by machine. Developed on Python 3.12.14, SQLite 3.53.1, macOS (arm64); see `environment.json`.

## Files

| File | Contents |
|---|---|
| `agent_reliability_v2.py` | The experiment |
| `results.csv` | 187 targeted scenario executions |
| `outcome_summary.csv` | Counts of identical observed outcome combinations per scenario |
| `replacement-table-1.csv` | Selected outcomes, including counterexamples |
| `latency_samples.csv`, `latency_summary.csv` | 400 exploratory timing calls (see limits) |
| `environment.json` | Runtime, seed and scope |
| `figure-1-execution-architecture.png`, `figure-2-retry-comparison.png`, `featured-image-1600x800.png` | Article figures and the featured image |

## Test design

| Suite | Executions | Purpose |
|---|---:|---|
| Ablation | 16 | Stable or new key, version check, approval enforcement, retry approval state |
| Atomicity | 8 | Process termination at four locations, for atomic and deliberately split commits |
| Late commit | 3 | An original request still in flight when the client acts on an absent receipt |
| Baselines and controls | 8 | Three baseline configurations and five controls |
| Compensation | 2 | Idempotent reservation release and an illustrative pivot escalation (a flag, not an integrated service) |
| Concurrency | 150 | Two distinct 15-unit requests against 20 units, 25 executions per configuration per thread or process mode, with barriers and seeded jitter |

## Definitions

- `duplicate_effects`: committed business effects beyond the intended count for the same logical action.
- `lost_effects`: intended reservations absent from the service effect ledger.
- `false_confirmation`: a success-like response with fewer committed effects than intended.
- `final_stock_correct`: stock equals the intended final stock.
- `oversold`: net reserved quantity exceeds initial stock, or stored stock is negative.

## Limits (please read before citing)

- These are deterministic counterexamples, **not failure rates** and not evidence of industry adoption.
- No LLM, production data, external API, network traffic or PostgreSQL instance was used.
- One item, one fixed caller. Multi-tenant authorization and key expiry are out of scope.
- SQLite serializes writers. The concurrency tests are a forced two-request collision using barriers, not a benchmark of real contention or of distributed isolation.
- The transactional baseline uses `BEGIN IMMEDIATE`, stock validation and a non-negative constraint. The "unprotected" baseline removes the transaction, the unique receipt key and the stock checks. It is a teaching counterexample, not a representative production system.
- In this implementation a replay checks for an existing receipt **before** it checks approval. The approval-revocation case therefore shows one design choice. It does not model a separate read permission.
- The timing samples compare nearly identical code paths on a fresh database and cannot measure the cost of the safeguards.

## License

MIT. See `LICENSE`.
