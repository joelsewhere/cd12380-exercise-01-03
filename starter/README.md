# Exercise: Branching

In this exercise you will build a DAG that uses two forms of branching to conditionally route execution at runtime.

---

## Files

| File | Description |
|---|---|
| `branching_exercise.py` | Your working file — fill in the blanks |

---

## Pipeline

```
check_data ──► choose_report_type ──► summary_query ──► done
     │                           └──► detail_query  ──► done
     └──────────────────────────────► no_data
```

`check_data` uses a `BranchSQLOperator` to verify that rows exist for the requested date range before doing any work. If the count is zero the DAG routes to `no_data` and stops. If rows are found, `choose_report_type` inspects the `report_type` param and routes to either `summary_query` or `detail_query`. Both SQL branches converge at `done`.

---

## Instructions

1. Open `branching_exercise.py` and work through each numbered step, replacing every `#### YOUR CODE HERE` block with real code.

2. Before writing anything, read through the pre-written `SUMMARY_QUERY` and `DETAIL_QUERY` in **Step 2** and trace how the params flow through each one.

3. In **Step 4**, the `BranchSQLOperator` evaluates a `COUNT(*)` query. Think about what a count of zero versus a count greater than zero means for the two `follow_task_ids` arguments.

4. In **Step 5**, your `@task.branch` function must return a **task ID string**, not the task object itself. The returned ID tells Airflow which downstream task to run; all others are automatically skipped.

5. In **Step 6**, pay attention to the `trigger_rule` on `done`. The default trigger rule requires all upstream tasks to succeed — but in a branching DAG, skipped tasks would cause `done` to never run. `none_failed_min_one_success` handles this correctly.

---

## Key Concepts

**BranchSQLOperator** evaluates a SQL expression and routes to one of two task lists based on whether the result is truthy.

**@task.branch** is a Python callable that returns the `task_id` of the next task to execute. It is the decorator-syntax equivalent of `BranchPythonOperator`.

**trigger_rule** controls when a task is allowed to run relative to its upstream tasks. The default is `all_success`, which will block a convergence task if any upstream branch was skipped.