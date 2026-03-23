# ============================================================
#  SOLUTION: Branching
# ============================================================


# ── STEP 1 ───────────────────────────────────────────────────
from airflow.sdk import dag, task, Param
from airflow.providers.common.sql.operators.sql import BranchSQLOperator, SQLExecuteQueryOperator
from airflow.operators.empty import EmptyOperator


# ── STEP 2 ───────────────────────────────────────────────────
SUMMARY_QUERY = """
SELECT
    region,
    COUNT(*)              AS num_sales,
    SUM(sale_amount)      AS total_sales
FROM sales
WHERE sale_date BETWEEN '{{ params.start_date }}' AND '{{ params.end_date }}'
GROUP BY region
"""

DETAIL_QUERY = """
SELECT
    id,
    sale_date,
    region,
    sale_amount,
    tax_amount
FROM sales
WHERE sale_date BETWEEN '{{ params.start_date }}' AND '{{ params.end_date }}'
ORDER BY sale_date
"""


# ── STEP 3 ───────────────────────────────────────────────────
@dag(
    params={
        "start_date":  Param("2024-01-01", type="string", format="date-time"),
        "end_date":    Param("2024-03-31", type="string", format="date-time"),
        "report_type": Param("summary", type="string", enum=["summary", "detail"]),
    },
)
def sales_branch():

    # ── STEP 4 ─────────────────────────────────────────────
    check_data = BranchSQLOperator(
        task_id="check_data",
        conn_id="sales_db",
        sql="""
            SELECT COUNT(*)
            FROM sales
            WHERE sale_date BETWEEN '{{ params.start_date }}' AND '{{ params.end_date }}'
        """,
        follow_task_ids_if_true=["choose_report_type"],
        follow_task_ids_if_false=["no_data"],
    )

    # ── STEP 5 ─────────────────────────────────────────────
    @task.branch
    def choose_report_type(report_type: str):
        if report_type == "summary":
            return "summary_query"
        return "detail_query"

    # ── STEP 6 ─────────────────────────────────────────────
    summary_query = SQLExecuteQueryOperator(
        task_id="summary_query",
        conn_id="sales_db",
        sql=SUMMARY_QUERY,
    )

    detail_query = SQLExecuteQueryOperator(
        task_id="detail_query",
        conn_id="sales_db",
        sql=DETAIL_QUERY,
    )

    no_data = EmptyOperator(task_id="no_data")

    done = EmptyOperator(
        task_id="done",
        trigger_rule="none_failed_min_one_success",
    )

    # ── STEP 7 ─────────────────────────────────────────────
    branch = choose_report_type("{{ params.report_type }}")

    check_data >> branch >> [summary_query, detail_query] >> done
    check_data >> no_data


sales_branch()