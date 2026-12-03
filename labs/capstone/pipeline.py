"""Qafila margin mart, end to end: your capstone pipeline.

    cd labs
    uv run python capstone/pipeline.py                  # the whole pipeline, November batch fixed
    uv run python capstone/pipeline.py --batch broken   # the contract must block: the mart is not refreshed
    uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild one month only

Each step below names the lab whose code it reuses. Replace each NotImplementedError with your own code; the
steps you have not built yet are reported, not fatal, so you can run the file at any point. The run writes
labs/artifacts/capstone/run_report.json (row counts, test results and run time per step): commit a copy of it as
evidence. The brief and the rubric are in capstone/README.md.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path
from datetime import datetime, timedelta
import requests

LABS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LABS))

import qafila as Q  # noqa: E402
import contract_gate as G  # noqa: E402

OUT = Q.ARTIFACTS / "capstone"
DB = OUT / "qafila.duckdb"
REPORT: dict = {"steps": [], "row_counts": {}, "tests": {}}


def step(fn):
    """Run a step, time it, and record it in the report; a step not built yet is reported, not fatal."""
    def run(*args, **kwargs):
        t = time.perf_counter()
        try:
            result = fn(*args, **kwargs)
            status = "done"
        except NotImplementedError as e:
            result, status = None, f"not built yet ({e})"
        REPORT["steps"].append({"step": fn.__name__, "status": status, "seconds": round(time.perf_counter() - t, 2)})
        print(f"{fn.__name__:22s} {status} in {REPORT['steps'][-1]['seconds']} s")
        return result
    return run


@step
def land_raw():
    """Raw layer: the nightly extracts as they arrived (supplied)."""
    OUT.mkdir(parents=True, exist_ok=True)
    con = Q.warehouse(DB, history=False)
    con.execute("CREATE OR REPLACE VIEW products AS SELECT * FROM raw.products")
    con.close()


@step
def ingest_supplier_api() -> int:
    """Incremental, idempotent load of supplier price versions from the API."""
    columns = [
        "price_id", "product_id", "supplier_name", "cost", "currency",
        "unit", "valid_from", "updated_at", "incoterm",
    ]

    con = Q.connect(DB)
    api = Q.SupplierAPI(release=2)

    try:
        con.execute("""
            CREATE TABLE IF NOT EXISTS raw.supplier_prices (
                price_id VARCHAR,
                product_id VARCHAR,
                supplier_name VARCHAR,
                cost VARCHAR,
                currency VARCHAR,
                unit VARCHAR,
                valid_from DATE,
                updated_at TIMESTAMPTZ,
                incoterm VARCHAR,
                loaded_at TIMESTAMPTZ DEFAULT now(),
                PRIMARY KEY (price_id, updated_at)
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS raw._load_state (
                source VARCHAR PRIMARY KEY,
                cursor VARCHAR,
                updated TIMESTAMPTZ
            )
        """)

        saved = con.execute(
            "SELECT cursor FROM raw._load_state WHERE source = 'supplier_prices'"
        ).fetchone()

        since = (
            datetime.fromisoformat(saved[0]) - timedelta(microseconds=1)
        ).isoformat() if saved else ""

        records = []
        params = {"updated_since": since}
        failed_attempts = 0

        while True:
            response = requests.get(
                f"{api.url}/prices", params=params, timeout=10
            )

            if response.status_code in (429, 503):
                failed_attempts += 1
                if failed_attempts > 5:
                    response.raise_for_status()

                delay = (
                    float(response.headers.get("Retry-After", "1"))
                    if response.status_code == 429
                    else min(2 ** failed_attempts, 8)
                )
                time.sleep(delay)
                continue

            response.raise_for_status()
            failed_attempts = 0
            page = response.json()
            records.extend(page["data"])

            if not page["next_cursor"]:
                break
            params = {"cursor": page["next_cursor"]}

        before = con.execute(
            "SELECT count(*) FROM raw.supplier_prices"
        ).fetchone()[0]

        if records:
            con.execute("BEGIN TRANSACTION")
            try:
                placeholders = ", ".join("?" for _ in columns)
                con.executemany(
                    f"INSERT OR IGNORE INTO raw.supplier_prices "
                    f"({', '.join(columns)}) VALUES ({placeholders})",
                    [[record.get(column) for column in columns] for record in records],
                )

                latest = max(record["updated_at"] for record in records)
                con.execute(
                    "INSERT OR REPLACE INTO raw._load_state "
                    "VALUES ('supplier_prices', ?, now())",
                    [latest],
                )
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise

        after = con.execute(
            "SELECT count(*) FROM raw.supplier_prices"
        ).fetchone()[0]
        inserted = after - before
        print(f"  inserted {inserted} supplier price versions")
        return inserted
    finally:
        api.stop()
        con.close()



@step
def ingest_supplier_changes() -> int:
    """Build supplier Type 2 history from the snapshot and change log."""
    columns = [
        "supplier_id", "name_en", "name_ar", "country", "currency",
        "payment_terms_days", "contact_name", "contact_email",
        "iban", "contract_ref",
    ]
    snapshot_columns = ", ".join(columns)
    changed_columns = ", ".join(f"after.{column}" for column in columns)
    deleted_columns = ", ".join(
        ["before.supplier_id"] + ["NULL"] * (len(columns) - 1)
    )
    folder = Q.posix(Q.RAW / "suppliers")

    con = Q.connect(DB)
    try:
        con.execute(f"""
            CREATE OR REPLACE TABLE raw.supplier_history AS
            WITH feed AS (
                SELECT row_number() OVER () AS arrival,
                       op, before, after,
                       source.lsn AS lsn,
                       make_timestamptz(source.ts_ms * 1000) AS changed_at
                FROM read_json(
                    '{folder}/supplier_changes.jsonl',
                    format = 'newline_delimited'
                )
            ),
            unique_events AS (
                SELECT op, before, after, lsn, changed_at
                FROM feed
                QUALIFY row_number() OVER (
                    PARTITION BY lsn ORDER BY arrival
                ) = 1
            ),
            versions AS (
                SELECT {snapshot_columns},
                       TIMESTAMPTZ '2026-08-01 00:00:00+03' AS valid_from,
                       0 AS lsn,
                       false AS is_delete
                FROM read_csv('{folder}/suppliers_2026-08-01.csv')

                UNION ALL

                SELECT {changed_columns},
                       changed_at AS valid_from, lsn, false AS is_delete
                FROM unique_events
                WHERE op IN ('c', 'u')

                UNION ALL

                SELECT {deleted_columns},
                       changed_at AS valid_from, lsn, true AS is_delete
                FROM unique_events
                WHERE op = 'd'
            ),
            ranged AS (
                SELECT *,
                       lead(valid_from) OVER (
                           PARTITION BY supplier_id ORDER BY lsn
                       ) AS valid_to
                FROM versions
            )
            SELECT {snapshot_columns}, valid_from, valid_to
            FROM ranged
            WHERE NOT is_delete
            ORDER BY supplier_id, valid_from
        """)

        count = con.execute(
            "SELECT count(*) FROM raw.supplier_history"
        ).fetchone()[0]
        print(f"  built {count} supplier history versions")
        return count
    finally:
        con.close()


@step
def contract_gate(batch_file: str) -> bool:
    """Check the incoming batch before adding its prices to the raw table."""
    batch_path = Q.RAW / "supplier_api" / batch_file
    contract = G.load(LABS / "contracts" / "supplier_prices.odcs.yaml")
    columns = [
        "price_id", "product_id", "supplier_name", "cost", "currency",
        "unit", "valid_from", "updated_at", "incoterm",
    ]

    con = Q.connect(DB)
    try:
        con.execute(f"""
            CREATE OR REPLACE TEMP VIEW incoming AS
            SELECT * FROM read_json(
                '{Q.posix(batch_path)}',
                format = 'newline_delimited'
            )
        """)

        results = G.run(con, contract, table="incoming")
        REPORT["row_counts"]["incoming_batch"] = con.execute(
            "SELECT count(*) FROM incoming"
        ).fetchone()[0]

        for result in results:
            REPORT["tests"][f"contract.{result['id']}"] = result["passed"]

        failures = [result for result in results if not result["passed"]]
        REPORT["contract_failed_checks"] = [
            {
                "id": result["id"],
                "value": result["value"],
                "error": result["error"],
            }
            for result in failures
        ]

        if failures:
            return False

        records = [
            json.loads(line)
            for line in batch_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

        before = con.execute(
            "SELECT count(*) FROM raw.supplier_prices"
        ).fetchone()[0]

        con.execute("BEGIN TRANSACTION")
        try:
            placeholders = ", ".join("?" for _ in columns)
            con.executemany(
                f"INSERT OR IGNORE INTO raw.supplier_prices "
                f"({', '.join(columns)}) VALUES ({placeholders})",
                [[record.get(column) for column in columns] for record in records],
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        after = con.execute(
            "SELECT count(*) FROM raw.supplier_prices"
        ).fetchone()[0]
        print(f"  contract passed; promoted {after - before} price versions")
        return True
    finally:
        con.close()



@step
def build_models(include_monthly: bool = True) -> dict:
    """Build the supplied staging, dimension, fact, and monthly models."""
    con = Q.connect(DB)
    try:
        names = Q.MODEL_ORDER if include_monthly else [
            name for name in Q.MODEL_ORDER if name != "margin_monthly"
        ]
        built = Q.build_models(con, names=names)
        counts = {
            table: con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in built
        }
        print("  built:", ", ".join(built))
        return counts
    finally:
        con.close()
@step

@step
def backfill(month: str) -> int:
    """Rebuild one monthly row while preserving the other months."""
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        raise ValueError("backfill month must be YYYY-MM")

    con = Q.connect(DB)
    try:
        exists = con.execute("""
            SELECT count(*)
            FROM information_schema.tables
            WHERE table_schema = 'mart' AND table_name = 'margin_monthly'
        """).fetchone()[0]

        if not exists:
            Q.build_models(con, names=["margin_monthly"])

        other_months = con.execute(
            "SELECT * FROM mart.margin_monthly WHERE month <> ? ORDER BY month",
            [month],
        ).fetchall()

        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(
                "DELETE FROM mart.margin_monthly WHERE month = ?", [month]
            )
            con.execute("""
                INSERT INTO mart.margin_monthly
                SELECT strftime(order_date, '%Y-%m') AS month,
                       round(sum(revenue), 2),
                       round(sum(cost), 2),
                       round(sum(revenue) - sum(cost), 2),
                       round(
                           100 * (sum(revenue) - sum(cost)) / sum(revenue),
                           2
                       )
                FROM mart.fct_order_line
                WHERE strftime(order_date, '%Y-%m') = ?
                GROUP BY 1
            """, [month])

            rebuilt = con.execute(
                "SELECT count(*) FROM mart.margin_monthly WHERE month = ?",
                [month],
            ).fetchone()[0]

            unchanged = con.execute(
                "SELECT * FROM mart.margin_monthly "
                "WHERE month <> ? ORDER BY month",
                [month],
            ).fetchall() == other_months

            if rebuilt != 1 or not unchanged:
                raise ValueError(
                    "backfill changed another month or found no target month"
                )

            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        REPORT["backfill_month"] = month
        print(f"  rebuilt {month}; other monthly rows unchanged")
        return rebuilt
    finally:
        con.close()

@step
def run_tests() -> dict:
    """Check the star schema and reconcile Finance's five answers."""
    con = Q.connect(DB)
    try:
        def value(sql: str):
            return con.execute(sql).fetchone()[0]

        tests = {
            "fact.row_count": value(
                "SELECT count(*) FROM mart.fct_order_line"
            ) == 17665,
            "fact.order_line_key_unique": value("""
                SELECT count(*) FROM (
                    SELECT order_id, line_no
                    FROM mart.fct_order_line
                    GROUP BY order_id, line_no
                    HAVING count(*) > 1
                )
            """) == 0,
            "dim_customer.key_unique": value("""
                SELECT count(*) - count(DISTINCT customer_id)
                FROM mart.dim_customer
            """) == 0,
            "dim_product.key_unique": value("""
                SELECT count(*) - count(DISTINCT product_id)
                FROM mart.dim_product
            """) == 0,
            "dim_supplier.key_unique": value("""
                SELECT count(*) - count(DISTINCT supplier_key)
                FROM mart.dim_supplier
            """) == 0,
            "fact.customer_relationship": value("""
                SELECT count(*)
                FROM mart.fct_order_line f
                LEFT JOIN mart.dim_customer c USING (customer_id)
                WHERE c.customer_id IS NULL
            """) == 0,
            "fact.product_relationship": value("""
                SELECT count(*)
                FROM mart.fct_order_line f
                LEFT JOIN mart.dim_product p USING (product_id)
                WHERE p.product_id IS NULL
            """) == 0,
            "fact.supplier_relationship": value("""
                SELECT count(*)
                FROM mart.fct_order_line f
                LEFT JOIN mart.dim_supplier s USING (supplier_key)
                WHERE s.supplier_key IS NULL
            """) == 0,
            "supplier_history.no_overlaps": value("""
                WITH ordered AS (
                    SELECT valid_from,
                           lag(valid_to) OVER (
                               PARTITION BY supplier_id ORDER BY valid_from
                           ) AS previous_valid_to
                    FROM raw.supplier_history
                )
                SELECT count(*)
                FROM ordered
                WHERE previous_valid_to > valid_from
            """) == 0,
            "freight.allocated_once": abs(
                value("SELECT round(sum(freight)) FROM mart.fct_order_line")
                - value("SELECT round(sum(freight_sar)) FROM stg.shipments")
            ) < 2,
        }

        base = """
            FROM mart.fct_order_line f
            JOIN mart.dim_customer c USING (customer_id)
            JOIN mart.dim_product p USING (product_id)
            LEFT JOIN mart.dim_supplier s USING (supplier_key)
        """
        measures = """
            round(sum(f.revenue), 2) AS revenue,
            round(sum(f.cost), 2) AS cost,
            round(sum(f.revenue) - sum(f.cost), 2) AS margin,
            round(
                100 * (sum(f.revenue) - sum(f.cost)) / sum(f.revenue),
                2
            ) AS margin_pct
        """

        questions = {
            "q1_monthly": f"""
                SELECT strftime(f.order_date, '%Y-%m') AS month, {measures}
                {base} GROUP BY 1
            """,
            "q2_type_city": f"""
                SELECT c.customer_type, c.city, {measures}
                {base} GROUP BY 1, 2
            """,
            "q3_country_at_order": f"""
                SELECT coalesce(s.country, 'Unknown') AS country, {measures}
                {base} GROUP BY 1
            """,
            "q4_category_month": f"""
                SELECT p.category,
                       strftime(f.order_date, '%Y-%m') AS month, {measures}
                {base} GROUP BY 1, 2
            """,
            "q5_city_after_freight": f"""
                SELECT c.city, {measures},
                       round(sum(f.freight), 2) AS freight,
                       round(
                           sum(f.revenue) - sum(f.cost) - sum(f.freight),
                           2
                       ) AS margin_after_freight
                {base} GROUP BY 1
            """,
        }

        finance = Q.reference("finance_answers")
        metric_names = {
            "revenue", "cost", "margin", "margin_pct",
            "freight", "margin_after_freight",
        }
        money_names = {
            "revenue", "cost", "margin",
            "freight", "margin_after_freight",
        }
        reconciliation = {}

        for name, query in questions.items():
            cursor = con.execute(query)
            columns = [item[0] for item in cursor.description]
            actual_rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
            expected_rows = finance[name]

            keys = [
                column for column in expected_rows[0]
                if column not in metric_names
            ]
            actual = {
                tuple(row[key] for key in keys): row
                for row in actual_rows
            }
            expected = {
                tuple(row[key] for key in keys): row
                for row in expected_rows
            }
            shared = actual.keys() & expected.keys()

            money_fields = [
                field for field in expected_rows[0]
                if field in money_names
            ]
            largest_money_difference = max(
                (
                    abs(float(actual[key][field]) - float(expected[key][field]))
                    for key in shared
                    for field in money_fields
                ),
                default=float("inf"),
            )
            largest_percentage_difference = max(
                (
                    abs(
                        float(actual[key]["margin_pct"])
                        - float(expected[key]["margin_pct"])
                    )
                    for key in shared
                ),
                default=float("inf"),
            )

            tests[f"finance.{name}"] = (
                actual.keys() == expected.keys()
                and largest_money_difference < 5
                and largest_percentage_difference <= 0.05
            )
            reconciliation[name] = {
                "expected_groups": len(expected),
                "matched_groups": len(shared),
                "largest_money_difference_sar": round(
                    largest_money_difference, 2
                ),
                "largest_margin_pct_difference": round(
                    largest_percentage_difference, 2
                ),
            }

        REPORT["tests"].update(tests)
        REPORT["finance_reconciliation"] = reconciliation
        return tests
    finally:
        con.close()

@step
def write_iceberg(backfill_month: str | None = None) -> int:
    """Publish the order-line mart as month-partitioned Iceberg."""
    import duckdb
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.transforms import MonthTransform

    warehouse = OUT / "iceberg"
    warehouse.mkdir(parents=True, exist_ok=True)

    catalog = SqlCatalog(
        "qafila",
        uri=f"sqlite:///{Q.posix(warehouse)}/catalog.db",
        warehouse=Q.posix(warehouse),
    )
    if ("mart",) not in catalog.list_namespaces():
        catalog.create_namespace("mart")

    con = Q.connect(DB)
    try:
        mart = con.sql("""
            SELECT f.order_id, f.line_no, f.order_date,
                   strftime(f.order_date, '%Y-%m') AS month,
                   c.city, c.customer_type, p.category, f.product_id,
                   coalesce(s.country, 'Unknown') AS supplier_country,
                   f.qty_pieces, f.revenue, f.cost,
                   f.revenue - f.cost AS margin, f.freight
            FROM mart.fct_order_line f
            JOIN mart.dim_customer c USING (customer_id)
            JOIN mart.dim_product p USING (product_id)
            LEFT JOIN mart.dim_supplier s USING (supplier_key)
            ORDER BY f.order_id, f.line_no
        """).to_arrow_table()
    finally:
        con.close()

    mart = mart.cast(pa.schema([
        pa.field(
            field.name,
            pa.float64() if pa.types.is_decimal(field.type) else field.type,
        )
        for field in mart.schema
    ]))

    try:
        table = catalog.load_table("mart.margin_lines")
    except NoSuchTableError:
        table = catalog.create_table(
            "mart.margin_lines", schema=mart.schema
        )
        with table.update_spec() as spec:
            spec.add_field("order_date", MonthTransform(), "order_month")

        table.append(mart.filter(pc.less(mart["month"], "2026-10")))
        table.append(
            mart.filter(pc.greater_equal(mart["month"], "2026-10"))
        )
    else:
        if backfill_month:
            start = datetime.strptime(backfill_month, "%Y-%m").date()
            end = (
                start.replace(day=28) + timedelta(days=4)
            ).replace(day=1)
            selected = mart.filter(
                pc.equal(mart["month"], backfill_month)
            )
            table.overwrite(
                selected,
                overwrite_filter=(
                    f"order_date >= '{start}' "
                    f"AND order_date < '{end}'"
                ),
            )
        else:
            table.overwrite(mart)

    table = catalog.load_table("mart.margin_lines")
    first_snapshot = table.metadata.snapshots[0].snapshot_id
    current_snapshot = table.current_snapshot().snapshot_id
    metadata = table.metadata_location.split("://", 1)[-1]

    reader = duckdb.connect()
    try:
        reader.execute("INSTALL iceberg")
        reader.execute("LOAD iceberg")

        current_rows = reader.execute(
            f"SELECT count(*) FROM iceberg_scan('{metadata}')"
        ).fetchone()[0]
        earlier_rows = reader.execute(
            f"SELECT count(*) FROM iceberg_scan("
            f"'{metadata}', snapshot_from_id = {first_snapshot})"
        ).fetchone()[0]
        monthly = reader.execute(
            f"SELECT month, round(sum(revenue), 2), "
            f"round(sum(cost), 2) "
            f"FROM iceberg_scan('{metadata}') "
            f"GROUP BY month ORDER BY month"
        ).fetchall()
        earlier_months = reader.execute(
            f"SELECT DISTINCT month FROM iceberg_scan("
            f"'{metadata}', snapshot_from_id = {first_snapshot}) "
            f"ORDER BY month"
        ).fetchall()
    finally:
        reader.close()

    finance_monthly = {
        row["month"]: row
        for row in Q.reference("finance_answers")["q1_monthly"]
    }

    REPORT["tests"]["iceberg.second_engine_rows"] = (
        current_rows == mart.num_rows
    )
    REPORT["tests"]["iceberg.earlier_snapshot"] = (
        earlier_rows < current_rows
    )
    REPORT["tests"]["iceberg.finance_monthly"] = (
        {month for month, _, _ in monthly} == set(finance_monthly)
        and all(
            abs(float(revenue) - finance_monthly[month]["revenue"]) < 1
            and abs(float(cost) - finance_monthly[month]["cost"]) < 1
            for month, revenue, cost in monthly
        )
    )
    REPORT["tests"]["iceberg.earlier_months"] = [
        month for (month,) in earlier_months
    ] == ["2026-08", "2026-09"]

    REPORT["iceberg"] = {
        "current_snapshot": current_snapshot,
        "earlier_snapshot": first_snapshot,
        "current_rows": current_rows,
        "earlier_rows": earlier_rows,
    }
    print(
        f"  Iceberg {current_rows} rows; "
        f"earlier snapshot {earlier_rows} rows"
    )
    return current_rows


@step
def govern() -> dict:
    """Classify, minimise, mask, and test analyst access (Lab 4.4)."""
    import duckdb

    register_path = Path(__file__).parent / "classification_register.json"
    register = json.loads(register_path.read_text(encoding="utf-8"))
    analyst_path = OUT / "analyst.duckdb"
    tests = {}

    con = Q.connect(DB)
    try:
        # The lab uses the current supplier snapshot for classification.
        supplier_file = Q.RAW / "suppliers" / "suppliers_2026-10-31.csv"
        con.execute(f"""
            CREATE OR REPLACE TABLE raw.suppliers AS
            SELECT * FROM read_csv('{Q.posix(supplier_file)}', all_varchar = true)
        """)

        # 1. Classification register: cover every source field.
        fields = {
            f"{table}.{column}"
            for table in ("customers", "suppliers")
            for (column,) in con.execute(
                f"SELECT column_name FROM (DESCRIBE raw.{table})"
            ).fetchall()
        }
        entries = register["fields"]
        tests["governance.register_complete"] = set(entries) == fields
        tests["governance.valid_levels"] = all(
            item["level"] in ("Public", "Restricted", "Secret", "Top Secret")
            for item in entries.values()
        )
        tests["governance.personal_not_public"] = all(
            item["level"] != "Public"
            for item in entries.values()
            if item["personal"]
        )
        tests["governance.reasons_recorded"] = all(
            bool(item["reason"].strip()) for item in entries.values()
        )

        if not all(tests.values()):
            REPORT["tests"].update(tests)
            return tests

        # 2. Minimise: finance needs only customer ID, type, and city.
        con.execute("""
            CREATE OR REPLACE TABLE mart.dim_customer_min AS
            SELECT customer_id, customer_type, city
            FROM mart.dim_customer
        """)
        minimal_columns = {
            row[0] for row in con.execute(
                "SELECT column_name FROM (DESCRIBE mart.dim_customer_min)"
            ).fetchall()
        }
        tests["governance.customer_minimised"] = minimal_columns == {
            "customer_id", "customer_type", "city"
        }

        # 3. Give the analyst a separate database containing masked data.
        con.execute(f"ATTACH '{Q.posix(analyst_path)}' AS analyst")
        try:
            con.execute(r"""
                CREATE OR REPLACE TABLE analyst.customers AS
                SELECT customer_id, name, customer_type, city,
                       regexp_replace(contact_name, '(\w)\w*', '\1.', 'g')
                           AS contact_name,
                       left(mobile, 4)
                           || repeat('*', greatest(length(mobile) - 6, 0))
                           || right(mobile, 2) AS mobile,
                       regexp_replace(email, '^[^@]+', '***') AS email
                FROM raw.customers
            """)
            con.execute(r"""
                CREATE OR REPLACE TABLE analyst.suppliers AS
                SELECT supplier_id, name_en, name_ar, country, currency,
                       regexp_replace(contact_name, '(\w)\w*', '\1.', 'g')
                           AS contact_name,
                       '****' || right(iban, 4) AS iban,
                       '***' AS contract_ref
                FROM raw.suppliers
            """)
            con.execute("""
                CREATE OR REPLACE TABLE analyst.margin_lines AS
                SELECT f.order_id, f.line_no, f.order_date,
                       c.customer_type, c.city, p.category,
                       f.qty_pieces, f.revenue, f.cost, f.freight
                FROM mart.fct_order_line f
                JOIN mart.dim_customer_min c USING (customer_id)
                JOIN mart.dim_product p USING (product_id)
            """)
        finally:
            con.execute("DETACH analyst")
    finally:
        con.close()

    # 4. Test through the same read-only file the analyst receives.
    analyst = duckdb.connect(str(analyst_path), read_only=True)
    try:
        for table in ("customers", "suppliers"):
            try:
                analyst.execute(f"SELECT * FROM raw.{table} LIMIT 1")
                tests[f"governance.{table}_raw_blocked"] = False
            except duckdb.Error:
                tests[f"governance.{table}_raw_blocked"] = True

        customer_columns = {
            row[0] for row in analyst.execute(
                "SELECT column_name FROM (DESCRIBE customers)"
            ).fetchall()
        }
        tests["governance.sensitive_columns_removed"] = not (
            {"cr_number", "credit_limit_sar"} & customer_columns
        )

        # Scan every analyst table, as in Lab 4.4.
        values = []
        for schema, table in analyst.execute("""
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_type = 'BASE TABLE'
        """).fetchall():
            for row in analyst.execute(
                f'SELECT * FROM "{schema}"."{table}"'
            ).fetchall():
                values.extend(str(value) for value in row if value is not None)

        tests["governance.no_full_mobile"] = not any(
            re.search(r"\+9665\d{8}", value) for value in values
        )
        tests["governance.no_full_email"] = not any(
            re.search(r"[A-Za-z0-9._-]+@[A-Za-z0-9.-]+", value)
            for value in values
        )

        actual = dict(analyst.execute("""
            SELECT city, round(sum(revenue) - sum(cost), 2)
            FROM margin_lines
            GROUP BY city
        """).fetchall())
        expected = {
            row["city"]: row["margin"]
            for row in Q.reference("finance_answers")["q5_city_after_freight"]
        }
        tests["governance.finance_city_answer"] = (
            actual.keys() == expected.keys()
            and all(
                abs(float(actual[city]) - expected[city]) < 1
                for city in expected
            )
        )
    finally:
        analyst.close()

    REPORT["tests"].update(tests)
    REPORT["analyst_database"] = str(analyst_path)
    return tests


def report():
    with Q.connect(DB) as con:
        for (schema, table) in con.execute("SELECT table_schema, table_name FROM information_schema.tables "
                                            "WHERE table_schema IN ('raw', 'stg', 'mart') ORDER BY 1, 2").fetchall():
            REPORT["row_counts"][f"{schema}.{table}"] = con.execute(f"SELECT count(*) FROM {schema}.{table}").fetchall()[0][0]
    (OUT / "run_report.json").write_text(json.dumps(REPORT, indent=1, default=str), encoding="utf-8")
    passed = sum(1 for v in REPORT["tests"].values() if v)
    print(f"\n{passed} of {len(REPORT['tests'])} tests passed; report: {(OUT / 'run_report.json').relative_to(LABS).as_posix()}")
    for k, v in REPORT["tests"].items():
        print(("PASS " if v else "FAIL ") + k)
    return REPORT


def main(batch: str = "fixed", backfill_month: str | None = None) -> dict:
    t = time.perf_counter()
    land_raw()
    ingest_supplier_api()
    ingest_supplier_changes()
    ok = contract_gate("batch_2026-11-01.jsonl" if batch == "broken" else "batch_2026-11-01_fixed.jsonl")
    if ok is False:
        print("contract failed:", REPORT.get("contract_failed_checks"), "- the mart is not refreshed")
        REPORT["mart_refreshed"] = False
    else:
        build_models()
        if backfill_month:
            backfill(backfill_month)
        run_tests()
        write_iceberg()
        govern()
        REPORT["mart_refreshed"] = True
    REPORT["total_seconds"] = round(time.perf_counter() - t, 2)
    return report()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--batch", choices=["fixed", "broken"], default="fixed")
    p.add_argument("--backfill", metavar="YYYY-MM", help="after a fix: rebuild this month of the monthly mart only")
    args = p.parse_args()
    main(args.batch, args.backfill)
