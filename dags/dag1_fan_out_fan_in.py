from datetime import datetime, timedelta
from pathlib import Path
import csv
import json
from airflow import DAG
from airflow.operators.python import PythonOperator

# Dynamic relative paths (no hardcoded machine paths)
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "dag1"

default_args = {
    "owner": "M. Taha Siddiqui",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

def generate_firewall_logs():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    log_file = DATA_DIR / "firewall_events.csv"
    rows = [
        {"ip": "192.168.1.45", "port": 22, "attempts": 18, "payload_hash": "clean"},
        {"ip": "10.0.0.99", "port": 445, "attempts": 2, "payload_hash": "suspicious_md5"},
        {"ip": "172.16.4.12", "port": 8080, "attempts": 1, "payload_hash": "clean"},
        {"ip": "45.33.32.156", "port": 22, "attempts": 42, "payload_hash": "clean"},
    ]
    with open(log_file, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["ip", "port", "attempts", "payload_hash"])
        writer.writeheader()
        writer.writerows(rows)
    print(f"Generated {len(rows)} firewall events at {log_file}")

def check_brute_force():
    log_file = DATA_DIR / "firewall_events.csv"
    flagged = []
    with open(log_file, "r") as f:
        for row in csv.DictReader(f):
            if int(row["attempts"]) > 10:
                flagged.append(row["ip"])
    (DATA_DIR / "brute_force.json").write_text(json.dumps({"brute_force_ips": flagged}))
    print(f"Brute force check complete: {flagged}")

def check_port_scans():
    log_file = DATA_DIR / "firewall_events.csv"
    flagged = []
    with open(log_file, "r") as f:
        for row in csv.DictReader(f):
            if int(row["port"]) in (445, 3389, 23):
                flagged.append(row["ip"])
    (DATA_DIR / "port_scans.json").write_text(json.dumps({"port_scan_ips": flagged}))
    print(f"Port scan check complete: {flagged}")

def check_malware_hashes():
    log_file = DATA_DIR / "firewall_events.csv"
    flagged = []
    with open(log_file, "r") as f:
        for row in csv.DictReader(f):
            if row["payload_hash"] != "clean":
                flagged.append(row["ip"])
    (DATA_DIR / "malware.json").write_text(json.dumps({"malware_ips": flagged}))
    print(f"Malware hash check complete: {flagged}")

def compile_threat_report():
    report = {}
    for fname in ["brute_force.json", "port_scans.json", "malware.json"]:
        fpath = DATA_DIR / fname
        if fpath.exists():
            report.update(json.loads(fpath.read_text()))
    summary_path = DATA_DIR / "consolidated_threat_report.json"
    summary_path.write_text(json.dumps(report, indent=2))
    print(f"Compiled threat report: {report}")

with DAG(
    dag_id="secops_fan_out_fan_in_threat_scan",
    description="Parallel security log scanning pipeline demonstrating fan-out/fan-in and all_done trigger rule",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["sen337", "assignment3", "fan-out"],
) as dag:

    t_ingest = PythonOperator(
        task_id="ingest_firewall_logs",
        python_callable=generate_firewall_logs,
    )

    t_brute = PythonOperator(
        task_id="scan_brute_force_attempts",
        python_callable=check_brute_force,
    )

    t_ports = PythonOperator(
        task_id="scan_high_risk_ports",
        python_callable=check_port_scans,
    )

    t_malware = PythonOperator(
        task_id="scan_payload_hashes",
        python_callable=check_malware_hashes,
    )

    t_report = PythonOperator(
        task_id="compile_consolidated_report",
        python_callable=compile_threat_report,
        trigger_rule="all_done",  # Non-default trigger rule: runs even if an upstream scanner fails
    )

    # Explicit fan-out and fan-in dependencies
    t_ingest >> [t_brute, t_ports, t_malware] >> t_report