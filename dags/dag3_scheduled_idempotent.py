from datetime import datetime, timedelta
from pathlib import Path
import csv
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "dag3"

def generate_daily_cve_metrics(ds: str):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    # Idempotent filename tied strictly to logical date (ds)
    metrics_file = DATA_DIR / f"cve_metrics_{ds}.csv"
    records = [
        {"date": ds, "severity": "CRITICAL", "count": 2},
        {"date": ds, "severity": "HIGH", "count": 5},
        {"date": ds, "severity": "MEDIUM", "count": 11},
    ]
    # Writing with mode 'w' guarantees re-running the same logical date overwrites cleanly
    with open(metrics_file, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["date", "severity", "count"])
        writer.writeheader()
        writer.writerows(records)
    print(f"Wrote idempotent metrics file: {metrics_file}")

def build_daily_audit_summary(ds: str):
    metrics_file = DATA_DIR / f"cve_metrics_{ds}.csv"
    report_file = DATA_DIR / f"daily_security_digest_{ds}.txt"
    total = 0
    with open(metrics_file, "r") as f:
        for row in csv.DictReader(f):
            total += int(row["count"])
    report_file.write_text(
        f"Security Audit Digest for Logical Date: {ds}\n"
        f"Total Vulnerabilities Logged: {total}\n"
        f"Status: Idempotent write completed.\n"
    )
    print(f"Overwrote daily digest at {report_file}")

with DAG(
    dag_id="secops_scheduled_idempotent_daily_digest",
    description="Scheduled daily security digest using BashOperator and logical-date idempotent outputs",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",  # Runs daily at 02:00 UTC
    catchup=False,  # Deliberately disabled to prevent backfilling historical runs on startup
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["sen337", "assignment3", "scheduled", "idempotent"],
) as dag:

    t_prep_dir = BashOperator(
        task_id="prepare_output_workspace",
        bash_command=f"mkdir -p {DATA_DIR} && echo 'Workspace ready for logical date {{{{ ds }}}}'",
    )

    t_metrics = PythonOperator(
        task_id="compute_daily_cve_metrics",
        python_callable=generate_daily_cve_metrics,
        op_kwargs={"ds": "{{ ds }}"},
    )

    t_digest = PythonOperator(
        task_id="write_idempotent_digest",
        python_callable=build_daily_audit_summary,
        op_kwargs={"ds": "{{ ds }}"},
    )

    t_verify = BashOperator(
        task_id="verify_idempotent_output",
        bash_command=f"ls -lh {DATA_DIR}/daily_security_digest_{{{{ ds }}}}.txt && cat {DATA_DIR}/daily_security_digest_{{{{ ds }}}}.txt",
    )

    t_prep_dir >> t_metrics >> t_digest >> t_verify