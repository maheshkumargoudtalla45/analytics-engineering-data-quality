"""
Analytics engineering + data quality — PORTFOLIO PROJECT, SYNTHETIC DATA ONLY.
Not employer work. No real customer/order data is used.

Seeded synthetic raw orders/customers/products with deliberately injected
quality issues -> bronze (raw, as landed) -> silver (cleaned staging) ->
gold (fct_orders, dim_customer, daily_revenue) in SQLite, driven by the
SQL files in sql/. A dbt-style test runner (unique / not_null /
relationships / accepted_values / freshness / reconciliation) runs against
BOTH raw and cleaned layers so the report shows honestly which tests fail
on raw data and pass after cleaning.

Local stand-in: SQLite + plain SQL files. README maps each piece to how it
would run as dbt models/tests on Snowflake in production.

Run:  python3 pipeline.py
Outputs: outputs/data_quality_report.csv, outputs/daily_revenue.csv,
         outputs/warehouse.db (SQLite)
"""
import sqlite3
from pathlib import Path
import numpy as np
import pandas as pd

SEED = 7
BASE = Path(__file__).resolve().parent
OUT = BASE / "outputs"; OUT.mkdir(exist_ok=True)
SQL_DIR = BASE / "sql"
AS_OF = pd.Timestamp("2025-06-30")  # synthetic "today" for freshness checks


def generate_raw(rng):
    n_customers, n_products, n_orders = 500, 50, 5000
    customers = pd.DataFrame({
        "customer_id": range(1, n_customers + 1),
        "customer_name": [f"Customer {i}" for i in range(1, n_customers + 1)],
        "segment": rng.choice(["consumer", "small_business", "enterprise"],
                              n_customers, p=[0.7, 0.2, 0.1]),
        "region": rng.choice(["North", "South", "East", "West"], n_customers),
        "signup_date": pd.date_range("2023-01-01", periods=730, freq="D")[
            rng.integers(0, 730, n_customers)].strftime("%Y-%m-%d"),
    })
    products = pd.DataFrame({
        "product_id": range(1, n_products + 1),
        "product_name": [f"Product {i}" for i in range(1, n_products + 1)],
        "category": rng.choice(["grocery", "beverage", "household", "personal_care"],
                               n_products),
        "unit_price": np.round(rng.uniform(2, 80, n_products), 2),
    })
    order_dates = pd.date_range("2025-01-01", "2025-06-29", freq="D")
    orders = pd.DataFrame({
        "order_id": range(100001, 100001 + n_orders),
        "customer_id": rng.integers(1, n_customers + 1, n_orders),
        "product_id": rng.integers(1, n_products + 1, n_orders),
        "order_date": order_dates[rng.integers(0, len(order_dates), n_orders)].strftime("%Y-%m-%d"),
        "quantity": rng.integers(1, 6, n_orders),
        "status": rng.choice(["completed", "cancelled", "refunded"], n_orders,
                             p=[0.85, 0.10, 0.05]),
    })
    orders = orders.merge(products[["product_id", "unit_price"]], on="product_id")
    orders["amount"] = np.round(orders.quantity * orders.unit_price, 2)
    orders = orders.drop(columns="unit_price")
    orders["loaded_at"] = (pd.to_datetime(orders.order_date)
                           + pd.Timedelta(days=1)).dt.strftime("%Y-%m-%d")

    # ---- Inject deliberate quality issues (counts printed + in README) ----
    injected = {}
    dupes = orders.sample(60, random_state=SEED)                      # duplicate rows
    orders = pd.concat([orders, dupes], ignore_index=True)
    injected["duplicate_order_rows"] = 60
    idx = rng.choice(orders.index, 40, replace=False)
    orders.loc[idx, "customer_id"] = np.nan                           # null FKs
    injected["null_customer_id"] = 40
    idx = rng.choice(orders.index, 25, replace=False)
    orders.loc[idx, "amount"] = -orders.loc[idx, "amount"].abs()      # negative amounts
    injected["negative_amount"] = 25
    idx = rng.choice(orders.index, 30, replace=False)
    orders.loc[idx, "customer_id"] = rng.integers(9001, 9100, 30)     # orphan FKs
    injected["orphan_customer_id"] = 30
    idx = rng.choice(orders.index, 20, replace=False)
    orders.loc[idx, "status"] = rng.choice(["COMPLETE", "done", "pending_review"], 20)
    injected["invalid_status"] = 20
    idx = rng.choice(orders.index, 35, replace=False)                 # late-arriving rows
    orders.loc[idx, "loaded_at"] = (pd.to_datetime(orders.loc[idx, "order_date"])
                                    + pd.Timedelta(days=21)).dt.strftime("%Y-%m-%d")
    injected["late_arriving_21d"] = 35
    # a few null emails-equivalent: null segment on customers
    cidx = rng.choice(customers.index, 15, replace=False)
    customers.loc[cidx, "segment"] = None
    injected["null_customer_segment"] = 15
    return customers, products, orders.sample(frac=1, random_state=SEED).reset_index(drop=True), injected


def run_sql_file(conn, name):
    sql = (SQL_DIR / name).read_text()
    conn.executescript(sql)


def q(conn, sql):
    return conn.execute(sql).fetchone()[0]


def run_tests(conn):
    """dbt-style tests on raw (bronze) vs cleaned (silver/gold). Each test
    returns a failing-row count; PASS iff 0 (freshness/reconciliation have
    their own pass logic noted in `detail`)."""
    tests = []
    def add(layer, name, table, failing, detail=""):
        tests.append(dict(layer=layer, test=name, table=table,
                          failing_rows=int(failing),
                          status="PASS" if failing == 0 else "FAIL", detail=detail))
    # --- raw / bronze ---
    add("bronze_raw", "unique_order_id", "raw_orders",
        q(conn, "SELECT COUNT(*) FROM (SELECT order_id FROM raw_orders GROUP BY 1 HAVING COUNT(*)>1)"))
    add("bronze_raw", "not_null_customer_id", "raw_orders",
        q(conn, "SELECT COUNT(*) FROM raw_orders WHERE customer_id IS NULL"))
    add("bronze_raw", "relationships_customer_id", "raw_orders",
        q(conn, """SELECT COUNT(*) FROM raw_orders o LEFT JOIN raw_customers c
                   ON o.customer_id=c.customer_id
                   WHERE o.customer_id IS NOT NULL AND c.customer_id IS NULL"""))
    add("bronze_raw", "accepted_values_status", "raw_orders",
        q(conn, "SELECT COUNT(*) FROM raw_orders WHERE status NOT IN ('completed','cancelled','refunded')"))
    add("bronze_raw", "amount_non_negative", "raw_orders",
        q(conn, "SELECT COUNT(*) FROM raw_orders WHERE amount < 0"))
    add("bronze_raw", "not_null_segment", "raw_customers",
        q(conn, "SELECT COUNT(*) FROM raw_customers WHERE segment IS NULL"))
    late = q(conn, "SELECT COUNT(*) FROM raw_orders WHERE julianday(loaded_at)-julianday(order_date) > 7")
    add("bronze_raw", "freshness_loaded_within_7d", "raw_orders", late,
        "rows loaded >7 days after order_date (late-arriving)")
    # --- silver / gold (after cleaning) ---
    add("silver_gold", "unique_order_id", "fct_orders",
        q(conn, "SELECT COUNT(*) FROM (SELECT order_id FROM fct_orders GROUP BY 1 HAVING COUNT(*)>1)"))
    add("silver_gold", "not_null_customer_id", "fct_orders",
        q(conn, "SELECT COUNT(*) FROM fct_orders WHERE customer_id IS NULL"))
    add("silver_gold", "relationships_customer_id", "fct_orders",
        q(conn, """SELECT COUNT(*) FROM fct_orders o LEFT JOIN dim_customer c
                   ON o.customer_id=c.customer_id WHERE c.customer_id IS NULL"""))
    add("silver_gold", "accepted_values_status", "fct_orders",
        q(conn, "SELECT COUNT(*) FROM fct_orders WHERE status NOT IN ('completed','cancelled','refunded')"))
    add("silver_gold", "amount_non_negative", "fct_orders",
        q(conn, "SELECT COUNT(*) FROM fct_orders WHERE amount < 0"))
    add("silver_gold", "not_null_segment", "dim_customer",
        q(conn, "SELECT COUNT(*) FROM dim_customer WHERE segment IS NULL"))
    # Freshness of gold: latest order_date within 2 days of AS_OF
    max_date = q(conn, "SELECT MAX(order_date) FROM fct_orders")
    lag = (AS_OF - pd.Timestamp(max_date)).days
    add("silver_gold", "freshness_max_order_date", "fct_orders",
        0 if lag <= 2 else 1, f"max order_date={max_date}, lag vs {AS_OF.date()} = {lag}d (threshold 2d)")
    # Reconciliation: gold completed revenue == silver completed revenue,
    # and every excluded bronze row is accounted for in the quarantine count.
    gold_rev = q(conn, "SELECT ROUND(SUM(amount),2) FROM fct_orders WHERE status='completed'")
    silver_rev = q(conn, "SELECT ROUND(SUM(amount),2) FROM stg_orders WHERE status='completed'")
    add("silver_gold", "reconciliation_silver_vs_gold_revenue", "fct_orders",
        0 if abs(gold_rev - silver_rev) < 0.01 else 1,
        f"silver completed revenue={silver_rev}, gold={gold_rev}")
    bronze_n = q(conn, "SELECT COUNT(*) FROM raw_orders")
    gold_n = q(conn, "SELECT COUNT(*) FROM fct_orders")
    quarantined = q(conn, "SELECT COUNT(*) FROM quarantine_orders")
    add("silver_gold", "reconciliation_row_accounting", "fct_orders",
        0 if bronze_n == gold_n + quarantined else 1,
        f"bronze rows={bronze_n} = gold {gold_n} + quarantined {quarantined}")
    return pd.DataFrame(tests)


def main():
    rng = np.random.default_rng(SEED)
    customers, products, orders, injected = generate_raw(rng)
    db_path = OUT / "warehouse.db"
    if db_path.exists():
        db_path.unlink()
    conn = sqlite3.connect(db_path)
    # Bronze: land raw exactly as generated (no cleaning)
    customers.to_sql("raw_customers", conn, index=False)
    products.to_sql("raw_products", conn, index=False)
    orders.to_sql("raw_orders", conn, index=False)
    # Silver + gold from SQL files
    for f in ["01_staging.sql", "02_marts.sql"]:
        run_sql_file(conn, f)
    conn.commit()

    report = run_tests(conn)
    report.to_csv(OUT / "data_quality_report.csv", index=False)
    daily = pd.read_sql("SELECT * FROM daily_revenue ORDER BY order_date", conn)
    daily.to_csv(OUT / "daily_revenue.csv", index=False)

    print("=== Analytics engineering / data quality (SYNTHETIC portfolio data) ===")
    print(f"Injected quality issues: {injected}")
    for tbl in ["raw_orders", "raw_customers", "raw_products", "stg_orders",
                "quarantine_orders", "fct_orders", "dim_customer", "daily_revenue"]:
        print(f"  {tbl}: {q(conn, f'SELECT COUNT(*) FROM {tbl}')} rows")
    print("\nData-quality tests (raw should FAIL, cleaned should PASS):")
    print(report.to_string(index=False))
    for layer, g in report.groupby("layer"):
        print(f"{layer}: {(g.status=='PASS').sum()}/{len(g)} PASS, {(g.status=='FAIL').sum()} FAIL")
    print(f"\ndaily_revenue: {len(daily)} days, total completed revenue "
          f"${daily.completed_revenue.sum():,.2f}, total orders {int(daily.order_count.sum())}")
    print(f"Wrote: {OUT}/data_quality_report.csv, daily_revenue.csv, warehouse.db")
    conn.close()


if __name__ == "__main__":
    main()
