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
