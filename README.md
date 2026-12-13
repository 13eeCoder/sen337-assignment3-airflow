# SEN 337 Assignment 3: Working Apache Airflow DAGs

- **Name:** M. Taha Siddiqui
- **Enrollment Number:** 02-131232-061
- **Course:** SEN 337 – Introduction to ML Ops

## What These DAGs Do

### 1. `dag1_fan_out_fan_in.py` (`secops_fan_out_fan_in_threat_scan`)
This pipeline creates a small sample file of firewall logs, splits into three tasks that run at the same time (checking for brute-force logins, risky ports, and bad file hashes), and then combines the results into one final report. It uses explicit `>>` arrows for task order and sets `trigger_rule="all_done"` on the last task so the final report still runs even if one of the checks fails.

### 2. `dag2_branching_pipeline.py` (`secops_branching_anomaly_model_pipeline`)
This pipeline tests a simple network anomaly detector across six steps: loading traffic data, checking row counts, scoring the model, checking if accuracy is at least 0.85, choosing a path with `BranchPythonOperator`, and either promoting or rejecting the model. It passes the accuracy score between tasks using **XCom** and uses `retries=2` with a `retry_delay` so the scoring step automatically tries again if it fails.

### 3. `dag3_scheduled_idempotent.py` (`secops_scheduled_idempotent_daily_digest`)
This pipeline runs every day at 2:00 AM (`0 2 * * *`) using `BashOperator` and `PythonOperator` to set up folders, count daily security vulnerabilities, and save a daily summary report. **Catchup policy:** `catchup=False` is set on purpose so Airflow does not try to run past dates all at once when the DAG is turned on. Each report file includes the run's logical date (`{{ ds }}`) and overwrites the old file for that date, so re-running a date never creates duplicate files.

## How to Set Up and Run

- **Airflow Version:** Apache Airflow 2.9.3 (Python 3.12, runs locally on CPU)

1. **Clone the repository:**
   ```bash
   git clone https://github.com/13eeCoder/sen337-assignment3-airflow.git
   cd sen337-assignment3-airflow 
   ```

2. **Install Apache Airflow (Linux / WSL2):**
   ```bash
   pip install apache-airflow==2.9.3 pandas
   ```
   *(Alternatively, on Windows with Docker Desktop, run the official `apache/airflow:2.9.3` image mounting `./dags` to `/opt/airflow/dags`.)*

3. **Set the DAGs folder and start Airflow:**
   ```bash
   export AIRFLOW_HOME=$(pwd)/airflow_home
   export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
   export AIRFLOW__CORE__LOAD_EXAMPLES=False
   airflow standalone
   ```

4. **Open the Airflow UI:**
   Go to `http://localhost:8080` in your browser, log in, turn on the three DAGs, and trigger them.

## Execution Screenshots

### DAG 1: Fan-Out and Fan-In
![DAG 1 Graph](screenshots/dag1_graph.png)
![DAG 1 Successful Run](screenshots/dag1_run.png)

### DAG 2: Branching Pipeline
![DAG 2 Graph](screenshots/dag2_graph.png)
![DAG 2 Successful Run](screenshots/dag2_run.png)

### DAG 3: Scheduled and Idempotent
![DAG 3 Graph](screenshots/dag3_graph.png)
![DAG 3 Successful Run](screenshots/dag3_run.png)