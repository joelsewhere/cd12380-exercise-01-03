# ============================================================
#  EXERCISE: Branching
# ============================================================
#
#  In this exercise you will build a DAG that uses two forms
#  of branching to conditionally route execution:
#
#    1. BranchSQLOperator — checks whether data exists for
#       the requested date range before doing any work
#
#    2. @task.branch       — inspects a DAG param at runtime
#       and routes to either a summary or a detail query
#
#  Full pipeline:
#
#    check_data ──► choose_report_type ──► summary_query ──► done
#         │                           └──► detail_query  ──► done
#         └──────────────────────────────► no_data
#
#  You will practice:
#    - Reading and extending a BranchSQLOperator
#    - Writing a @task.branch function that returns a task ID
#    - Using EmptyOperator as a convergence point
#    - Setting dependencies across branching paths
# ============================================================


# ── STEP 1 ───────────────────────────────────────────────────
# Import the following:
#   - dag, task               
#   - Param                   
#   - BranchSQLOperator       
#   - SQLExecuteQueryOperator  
#   - EmptyOperator            
#   - datetime                 
#### YOUR CODE HERE


# ── STEP 2 ───────────────────────────────────────────────────
# Read through the two pre-written query strings below.
# Note which one aggregates by region only, and which adds
# a per-sale breakdown.  Both are templated with params.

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
# Define the DAG using the @dag decorator.
#
# Include the following params:
#
#   start_date   → Param("2024-01-01", type="string", format="date-time")
#   end_date     → Param("2024-03-31", type="string", format="date-time")
#   report_type  → Param("summary", type="string", enum=["summary", "detail"])
#### YOUR CODE HERE
def sales_branch():

    # ── STEP 4 ─────────────────────────────────────────────
    # Read through the pre-written check_data task below.
    # Note which task IDs it routes to — you will need to use
    # those exact IDs when you define the downstream tasks.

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
    # Define the choose_report_type task using @task.branch.
    #
    # A @task.branch function must return the task_id (as a
    # string) of the downstream task that should run next.
    # All other downstream tasks are skipped automatically.
    #
    # This function receives the rendered value of
    # params.report_type via a templated argument.  Return
    # "summary_query" if the value is "summary", otherwise
    # return "detail_query".
    #### YOUR CODE HERE


    # ── STEP 6 ─────────────────────────────────────────────
    # Instantiate the following four tasks:
    #
    #   summary_query  — SQLExecuteQueryOperator using SUMMARY_QUERY
    #   detail_query   — SQLExecuteQueryOperator using DETAIL_QUERY
    #   no_data        — EmptyOperator (reached when COUNT(*) = 0)
    #   done           — EmptyOperator (convergence point after
    #                    summary_query or detail_query completes)
    #
    # For `done`, set trigger_rule="none_failed_min_one_success"
    # so it runs once either SQL branch completes.
    #### YOUR CODE HERE


    # ── STEP 7 ─────────────────────────────────────────────
    # Wire the dependencies to match this flow:
    #
    #   check_data >> choose_report_type >> summary_query >> done
    #                                   >> detail_query  >> done
    #   check_data >> no_data
    #### YOUR CODE HERE


sales_branch()