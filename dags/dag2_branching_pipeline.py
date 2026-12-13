from datetime import datetime, timedelta
from pathlib import Path
import csv
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "dag2"

def ingest_traffic_features():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    raw_path = DATA_DIR / "network_features.csv"
    samples = [
        {"packet_rate": 120, "label": 0},
        {"packet_rate": 980, "label": 1},
        {"packet_rate": 850, "label": 1},
        {"packet_rate": 140, "label": 0},
        {"packet_rate": 910, "label": 1},
    ]
    with open(raw_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["packet_rate", "label"])
        writer.writeheader()
        writer.writerows(samples)
    return str(raw_path)

def validate_dataset(ti):
    raw_path = Path(ti.xcom_pull(task_ids="ingest_traffic_features"))
    with open(raw_path, "r") as f:
        rows = list(csv.DictReader(f))
    if len(rows) < 3:
        raise ValueError("Dataset too small for anomaly scoring")
    clean_path = DATA_DIR / "validated_features.csv"
    clean_path.write_text(raw_path.read_text())
    return len(rows)

def score_anomaly_detector(ti):
    row_count = ti.xcom_pull(task_ids="validate_dataset")
    clean_path = DATA_DIR / "validated_features.csv"
    correct = 0
    with open(clean_path, "r") as f:
        for row in csv.DictReader(f):
            pred = 1 if int(row["packet_rate"]) > 500 else 0
            if pred == int(row["label"]):
                correct += 1
    accuracy = round(correct / row_count, 4)
    # Push metric explicitly via XCom
    ti.xcom_push(key="model_accuracy", value=accuracy)
    print(f"Scored {row_count} records with accuracy={accuracy}")

def evaluate_threshold(ti):
    accuracy = ti.xcom_pull(task_ids="score_anomaly_detector", key="model_accuracy")
    passed = accuracy >= 0.85
    ti.xcom_push(key="evaluation_passed", value=passed)
    print(f"Evaluation status: accuracy={accuracy}, passed={passed}")

def choose_deployment_branch(ti):
    passed = ti.xcom_pull(task_ids="evaluate_threshold", key="evaluation_passed")
    if passed:
        return "promote_model_to_prod"
    return "reject_model_and_alert"

def promote_model(ti):
    accuracy = ti.xcom_pull(task_ids="score_anomaly_detector", key="model_accuracy")
    out = DATA_DIR / "production_registry.txt"
    out.write_text(f"PROMOTED: AnomalyDetector v1.0 | Accuracy={accuracy}\n")
    print(f"Model promoted with accuracy {accuracy}")

def reject_model(ti):
    accuracy = ti.xcom_pull(task_ids="score_anomaly_detector", key="model_accuracy")
    out = DATA_DIR / "rejection_log.txt"
    out.write_text(f"REJECTED: AnomalyDetector v1.0 | Accuracy={accuracy} below 0.85\n")
    print(f"Model rejected with accuracy {accuracy}")

with DAG(
    dag_id="secops_branching_anomaly_model_pipeline",
    description="ML anomaly scoring pipeline with XCom metric passing, task retries, and conditional branching",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["sen337", "assignment3", "branching", "xcom"],
) as dag:

    t_ingest = PythonOperator(
        task_id="ingest_traffic_features",
        python_callable=ingest_traffic_features,
    )

    t_validate = PythonOperator(
        task_id="validate_dataset",
        python_callable=validate_dataset,
    )

    t_score = PythonOperator(
        task_id="score_anomaly_detector",
        python_callable=score_anomaly_detector,
        retries=2,
        retry_delay=timedelta(seconds=15),
    )

    t_evaluate = PythonOperator(
        task_id="evaluate_threshold",
        python_callable=evaluate_threshold,
    )

    t_branch = BranchPythonOperator(
        task_id="branch_on_accuracy",
        python_callable=choose_deployment_branch,
    )

    t_promote = PythonOperator(
        task_id="promote_model_to_prod",
        python_callable=promote_model,
    )

    t_reject = PythonOperator(
        task_id="reject_model_and_alert",
        python_callable=reject_model,
    )

    t_ingest >> t_validate >> t_score >> t_evaluate >> t_branch >> [t_promote, t_reject]