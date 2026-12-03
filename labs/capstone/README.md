# Capstone · The Qafila margin mart

The capstone is individual. You build **Qafila Trading's margin mart, from the raw extracts to an Apache Iceberg
table**, either on the starter in this folder or on your own code. You publish it in a **public repository**. The
assessor re-runs it from a clean checkout. Then you defend it in an **eight-minute defence**: one modelling decision
of your choice, and one transformation the assessor selects.

## The brief

Finance cannot agree with sales on the gross margin. The old report counts cancelled orders and re-sent lines, joins
freight at the wrong grain and prices every line at today's supplier cost. Qafila wants one mart that answers the
finance team's five questions (`data/reference/finance_answers.json`) and that a broken supplier feed cannot corrupt.

Your mart must:

1. **Ingest** the supplier price API incrementally (a key per version and a stored cursor: a re-run adds nothing) and
   apply the supplier change feed in log order, keeping supplier history as a type 2 table with no overlapping ranges.
2. **Model** a star schema at order-line grain: the fact, the customer, product and supplier dimensions, and a monthly
   margin table. Each line is costed at the supplier price valid on its order date, and freight is allocated once.
3. **Test** the grain, the keys, the relationships and the reconciliation with finance's answers, and gate every
   supplier batch with the data contract (`contracts/supplier_prices.odcs.yaml`, or your own version of it).
4. **Orchestrate** the steps so that a batch that breaks the contract blocks the refresh and leaves yesterday's mart
   in place, with retries on the API and a backfill of the affected month after the fix.
5. **Store** the mart as an Iceberg table partitioned by month, read it from a second engine, and query an earlier
   snapshot.
6. **Govern** the customer and supplier fields: a classification register under the national levels, minimisation,
   masking for the analyst role and access tests.

Use the course's synthetic data, or data you generate yourself. No personal data and no internal data from your entity.

## Rubric

| Criterion | Points |
|---|---|
| Correctness of the mart | 25 |
| Ingestion and history | 20 |
| Tests and contract | 20 |
| Orchestration and recovery | 15 |
| Table format and governance | 10 |
| Reproducibility | 10 |

The repository is assessed on this rubric. The defence then confirms that the work is yours.

**AI policy.** AI-full: coding agents are allowed. Any transformation an agent wrote must pass your own tests, and
you explain it in the defence. Keep their transcripts and your run logs with timestamps. They are
part of the evidence of authorship, together with the commit history and the defence.

## Your repository

The assessor clones your repository and runs it with nothing else on the machine, so it must hold everything the
pipeline reads. Two ways to get there:

- **Fork the course repository** and build in `labs/capstone/`. Everything the starter imports is already there.
- **Start an empty repository** and copy what the starter needs from `labs/`: `capstone/`, `qafila.py`,
  `qafila_data.py`, `contract_gate.py`, `contracts/`, `models/`, `data/`, `pyproject.toml` and `uv.lock`, keeping the
  same layout.

Either way, state the exact commands of a run in your README, and try them yourself in a fresh clone before you submit.

## Getting started

```bash
cd labs
uv run python capstone/pipeline.py                  # runs the steps you have built; the others are reported
uv run python capstone/pipeline.py --batch broken   # the November batch that breaks the contract
uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild one month of the mart only
```

`pipeline.py` has the nine steps of the mart, each with a docstring and a `NotImplementedError` to replace. The first
step, landing the raw extracts, is done for you. Each run writes `artifacts/capstone/run_report.json` with row counts,
test results and the run time of each step. Commit a copy of the last report of each kind (fixed and broken batch) as
evidence.

The labs closest to each step:

| Step | Start from |
|---|---|
| `ingest_supplier_api` | Lab 2.1 (cursor and keys), Lab 2.2 (the same with dlt) |
| `ingest_supplier_changes` | Lab 2.3 |
| cleaning costs and supplier names | Lab 2.4 |
| `contract_gate` | Lab 3.3, `contract_gate.py` |
| `build_models` | Lab 3.1 (grain, freight, cost as of the order date), Lab 3.2 (`models/`, SQLMesh) |
| `run_tests` | Lab 1.2 and Lab 3.1 (reconciliation) |
| `backfill`, and orchestration with retries | Lab 3.4 (Dagster): partitions, a retry policy, a blocking check |
| `write_iceberg` | Lab 4.1 |
| `govern` | Lab 4.4, `data/reference/classification.json` is **not** yours to copy: write your own register |

You may replace the plain functions with Dagster assets, SQLMesh models or dlt resources. The starter's shape is a
suggestion; the requirements above are not.

## Timeline

| When | What |
|---|---|
| Day 4, after Session 4 | Run the starter. Build ingestion and the contract gate. Copy `TEMPLATE_README.md` as your README. |
| Day 4, evening | Build the models and the tests until finance's five answers reconcile. |
| Day 5, morning | Orchestration and the broken batch, Iceberg, governance. Test a clean clone. Publish. |
| Day 5, afternoon | The eight-minute defence. |

## The defence (eight minutes)


# <Project name>

> One sentence: which question the mart answers, for whom, and from which sources.

[Modern Data Engineering - SDAIA Academy](https://github.com/sdaiaacademy/data-engineering/)

**Author:** <name>
**Engine and tools:** <for example DuckDB, dlt, SQLMesh, Dagster, PyIceberg>, chosen because <your reason>

## How to run

```bash
uv sync
uv run python <your pipeline>.py                  # fixed batch: the mart is refreshed
uv run python <your pipeline>.py --batch broken   # broken batch: the refresh is blocked
```

It runs from a clean clone with no keys and no downloads beyond the packages.

## Results of the last run

| Table | Rows |
|---|---|
| fact (order line) |17665 |
| dimensions | 350 |
| monthly margin |3 |

| Test | Result |
|---|---|
| contract.price_versions_unique | PASS |
| contract.batch_not_empty | PASS |
| contract.price_id_present | PASS |
| contract.price_id_not_null | PASS |
| contract.product_id_present | PASS |
| contract.product_known | PASS |
| contract.supplier_name_present | PASS |
| contract.cost_present | PASS |
| contract.cost_positive_number | PASS |
| contract.currency_present | PASS |
| contract.currency_accepted | PASS |
| contract.unit_present | PASS |
| contract.unit_accepted | PASS |
| contract.valid_from_present | PASS |
| contract.updated_at_present | PASS |
| fact.row_count | PASS |
| fact.order_line_key_unique | PASS |
| dim_customer.key_unique | PASS |
| dim_product.key_unique | PASS |
| dim_supplier.key_unique | PASS |
| fact.customer_relationship | PASS |
| fact.product_relationship | PASS |
| fact.supplier_relationship | PASS |
| supplier_history.no_overlaps | PASS |
| freight.allocated_once | PASS |
| finance.q1_monthly | PASS |
| finance.q2_type_city | PASS |
| finance.q3_country_at_order | PASS |
| finance.q4_category_month | PASS |
| finance.q5_city_after_freight | PASS |
| iceberg.second_engine_rows | PASS |
| iceberg.earlier_snapshot | PASS |
| iceberg.finance_monthly | PASS |
| iceberg.earlier_months | PASS |
| governance.register_complete | PASS |
| governance.valid_levels | PASS |
| governance.personal_not_public | PASS |
| governance.reasons_recorded | PASS |
| governance.customer_minimised | PASS |
| governance.customers_raw_blocked | PASS |
| governance.suppliers_raw_blocked | PASS |
| governance.sensitive_columns_removed | PASS |
| governance.no_full_mobile | PASS |
| governance.no_full_email | PASS |
| governance.finance_city_answer | PASS |

| Step | Seconds |
|---|---:|
| land_raw | 0.70 |
| ingest_supplier_api | 0.58 |
| ingest_supplier_changes | 0.12 |
| contract_gate | 0.23 |
| build_models | 0.28 |
| run_tests | 0.12 |
| write_iceberg | 2.21 |
| govern | 0.68 |

**Finance's five questions:** your answer, the reference answer and the difference, for each.

## Model


- **Grain of the fact:** One row per (order_id, line_no) for a confirmed order. This preserves each product’s quantity, revenue, and cost. At order grain, we could not reliably answer finance’s margin by product category and month question when an order contains products from different categories.
- **Dimensions:** The supplier dimension is type 2: it keeps versions with valid_from and valid_to so an order uses the supplier details valid when it was created. The customer and product dimensions are current snapshots.
- **Freight:** Freight arrives once per shipment at order grain. Each line receives a share proportional to its revenue within the order. We compared allocated freight with billed freight across 5,050 orders: 0 mismatched orders; both totals were SAR 772,575.25.
- **Cost:** The fact joins each product to stg.prices where the order date falls within the price’s validity dates, then multiplies the cost per piece in SAR by the line’s quantity in pieces. stg.prices reads the prepared raw.prices extract; the separately ingested supplier API is checked by the contract gate.

## Ingestion and history

The API checkpoint is the latest updated_at; (price_id, updated_at) identifies each price version, so re-runs insert 0 duplicates. Supplier events are deduplicated and applied in source lsn order, even when they arrive late. A delete closes the supplier’s current history row; validity ranges do not overlap.
## Contract and tests

Procurement owns the supplier price contract (data owner: Ammar Basri). It requires a non-empty batch, unique price versions, required fields, known products, positive costs, and accepted currencies and units. A failing batch is blocked, so the mart is not refreshed.

Mart tests check unique fact and dimension keys, valid relationships, supplier history without overlaps, and freight allocated once. Reconciliation tests compare all five finance answers, so errors in grain, pricing, or aggregation are caught.

## Orchestration and recovery

The broken November batch failed cost_present and cost_positive_number because its cost column was missing. The contract gate stopped the run before the mart refresh; the existing mart remained available. After using the fixed batch, run uv run python capstone/pipeline.py --backfill 2026-10 to rebuild the affected month, then check the backfill report.

## Table format

PyIceberg writes mart.margin_lines as an Iceberg table partitioned by month of order_date. Compared with the order-line fact, the Iceberg table includes derived month and margin fields and reporting attributes such as city and category. This is a change to the exported schema; I did not perform an in-place Iceberg schema evolution.

DuckDB’s Iceberg extension reads the table independently. It returned 17,665 current rows. A query using iceberg_scan(..., snapshot_from_id = <earlier snapshot ID>) returned 11,590 rows from the earlier snapshot, containing August and September.

## Governance

| Field | Level | Personal? | Why | Analyst sees |
|---|---|---|---|---|
| `customers.contact_name` | Restricted | Yes | Identifies a person | Initials |
| `customers.mobile` | Restricted | Yes | Personal phone number | Masked number |
| `customers.email` | Restricted | Yes | Personal email address | Masked address |
| `customers.credit_limit_sar` | Restricted | No | Financial account information | Excluded |
| `suppliers.contact_name` | Restricted | Yes | Identifies a person | Initials |
| `suppliers.iban` | Restricted | No | Bank account number | Last four characters |
| `suppliers.contract_ref` | Restricted | No | Contract identifier | Masked |

The minimisation rule, the masking and the access tests.

## Evidence

Link the files that back every number above: the run reports, the run logs and the transcripts of any coding agent.

## AI assistance

Which coding agents or assistants you used, and for what. You are answerable for every decision and number here.

## Limitations

What does not work yet, and what production would need.


1. **Three minutes.** One modelling decision: what you chose, the alternative, and the number that shows it was right.
2. **Three minutes.** A transformation the assessor selects from your repository: what it reads, what it writes and
   what would break it.
3. **Two minutes.** The run log of the broken batch: what was caught and what stayed in place.

The assessor may ask about any decision in the README.
