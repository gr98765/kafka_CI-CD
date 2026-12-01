## Architecture

```
 POST /transactions           Kafka topic                      Postgres
 ┌─────────────┐   202    ┌────────────────┐   ┌───────────┐   ┌──────────────┐
 │ API         │ ───────▶ │ "transactions" │──▶│ Consumer  │──▶│ raw_payments │  (as received)
 │ (FastAPI)   │          │ 3 partitions   │   │           │   └──────┬───────┘
 └─────────────┘          └────────────────┘   └─────┬─────┘          │
                                                     │ bad message    │ python -m app.clean
                                                     ▼                │ (sql/clean.sql)
                                          ┌────────────────────┐      ▼
                                          │ payments.dead-     │   ┌──────────────────┐   ┌─────────────────────┐
                                          │ letter topic       │   │ payments_clean   │   │ payments_quarantine │
                                          └────────────────────┘   │ + fraud flags    │   │ (with a reason)     │
                                                                   └────────┬─────────┘   └─────────────────────┘
                                                                            │
                                              ┌─────────────────────────────┼───────────────────────┐
                                              ▼                             ▼                       ▼
                                      Fraud rules (SQL)            Dashboard (GET /)      Model training
                                      over $1,000, or 7th+                                  (offline,
                                      payment in 180 s                                      scikit-learn)
```

| Part | What it does |
|---|---|
| API (`app/main.py`) | Accepts a payment, hands it to Kafka, replies at once |
| Kafka | Holds payments safely while the consumer works; 3 partitions so up to 3 consumers can share the load |
| Consumer (`app/consumer.py`) | Saves every message as received; a re-delivered message is ignored; bad messages go to the dead-letter topic |
| Clean step (`sql/clean.sql`) | Fixes amounts, timestamps, IDs and duplicates; quarantines what can't be fixed |
| Fraud rules | Flag over $1,000, or the 7th or later payment by one account within 180 s |
| Model (`scripts/train_model.py`) | Learns fraud from earlier payments; evaluated offline |


# Payments Fraud Pipeline

Simulated card payments flow through Kafka into Postgres, get cleaned in SQL, and are checked for fraud by two simple rules and by a trained model. Every result below is scored against a known answer key.

> **All payments are simulated** (see `generator/`). Fraud patterns and messy data are planted on purpose so every result can be scored. The scores show how the methods compare *on this data*, not how they would do on real fraud.

## Situation
A payments company has to catch fraud as payments arrive. Simple rules ("over $1,000", "7 payments in 3 minutes") are easy to explain, but they miss a lot of fraud, and nothing says how much.

## Task
Build a pipeline that receives, saves and cleans payments and flags fraud. Test whether a trained model beats the rules, and show the pipeline survives crashes and stays fast.

## Action

```mermaid
flowchart LR
    A["API<br/>(FastAPI)"] --> B["Kafka<br/>(3 partitions)"] --> C[Consumer] --> D[("raw_payments")]
    D --> E["SQL clean step"]
    E --> F[("payments_clean")]
    E --> G[("payments_quarantine")]
    F --> H["Fraud rules<br/>flag in Postgres"]
    F -. offline .-> I["Model training<br/>(scikit-learn)"]
```

- **Saved safely:** every message is stored as received. A message re-delivered after a crash is ignored, so there are no duplicates. Bad messages go to a dead-letter topic.
- **Cleaned in SQL:** fixes amounts like `"$12.50"`, mixed timestamp formats, padded IDs and duplicates. Records that cannot be fixed (non-USD currency, negative amount) go to a quarantine table with a reason.
- **Rules:** flag any payment over $1,000; flag the 7th or later payment by one account within 180 seconds.
- **Model:** gradient boosting, with logistic regression as a simple comparison (both scikit-learn). Clues come from earlier payments only: amount, hour, channel, country different from the account's home country, payments in the last 3 minutes and 1 hour, amount versus the account's usual, and seconds since the previous payment. Trained offline.
- **Tested:** pytest, ruff, a Docker build, and a Kubernetes (kind) smoke test in GitHub Actions on every push.

## Results

### 1. Fraud caught: model vs rules

![Fraud caught: model vs rules](docs/model_vs_rules.png)

Test days only (days 47–60, never seen in training), mean of 3 runs (~556K simulated payments each):

| | Fraud caught (range) | Flags that were real fraud | False alarms |
|---|---|---|---|
| Fixed rules ($1,000 / 7 in 3 min) | 37.4% (35.7–38.9) | 37.0% | 271 |
| Hand-tuned rules | 54.7% (52.8–56.8) | 32.6% | 481 |
| Logistic regression | 80.3% (74.9–83.2) | 56.5% | 262 |
| **Gradient boosting** | **81.2%** (77.4–85.1) | 56.1% | 271 |

- At the same number of false alarms (271 vs 271), the model catches **81% of fraud vs 37%** for the fixed rules.
- Rules are better at one thing: the $1,000 rule catches 100% of big-amount fraud, the model 54%. The rules miss impossible-travel fraud entirely (0%), the model catches it (100%). In practice you would keep both.

### 2. Pipeline results

| Question | Result |
|---|---|
| Does saving survive a crash? | Consumer killed at 3 points on 5,921 payments: **0 lost, 0 duplicated**, absorbing 12–302 re-delivered messages. With duplicate protection switched off: 3–20 duplicates. |
| What about messy data? | Payments rejected at ingestion: **727 → 0**. 3,235 malformed records fixed, 439 unfixable ones quarantined with a reason. Every record is accounted for. |
| Is the fraud check fast? | With an index on (account, time) over 556K payments: **did not finish in 300 s → 5.8 s**. |
| How fast is the API? | 50 users, 2 minutes, one laptop in Docker: 212–310 requests/s, p95 250–380 ms, 0 failures. The API replies after handing the payment to Kafka; under peak load saving to Postgres lagged by up to about 50 s. |
| Does it run on Kubernetes? | In CI, a consumer pod deleted under load was replaced in 7.4 s and all 10,000 payments were stored. Scaling from 1 to 3 consumers did not help (7.4 s vs 7.9 s); the bottleneck is not found yet. |

![Index speed-up](docs/index_speedup.png)

## How the score is measured
- **Data:** the generator makes about 556K payments per run (5,000 accounts, 60 days), under 1% fraud, every fraud payment labelled. Three runs with different random seeds.
- **Split by date,** so the model never sees the future: train days 1–36, tune days 37–46, test days 47–60.
- **Fair comparison:** each model's cutoff is set on the tuning days so its false alarms match the fixed rules'. The test days are used once, for the final score.
- **Metrics:** *fraud caught* = share of fraud payments flagged. *Flags that were real fraud* = precision. *False alarms* = normal payments flagged.

## Limits
- The data is simulated, and the fraud follows four patterns I wrote (velocity burst, card testing, impossible travel, big amount). The scores are on those patterns.
- The model is trained and evaluated offline. The running app flags with the two rules only.
- The consumer saves one message at a time and is not tuned.
- Kubernetes runs only in CI, on a throwaway cluster.
- The live rules have no location check.

## Run it
Details are in [docs/RUNNING.md](docs/RUNNING.md). In short:

```bash
docker compose up --build                # API, Kafka, Postgres, consumer
python -m generator.generate             # make the simulated data
python -m scripts.replay                 # send it through the API
python -m app.clean                      # clean it
pip install -r requirements-dev.txt
DISABLE_KAFKA_CONSUMER=1 pytest          # tests
```
