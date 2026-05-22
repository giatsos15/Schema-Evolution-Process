"""Minimal diagnostic DAG — prints the file tree around the DAG."""
import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


def show_tree():
    dag_dir = os.path.dirname(os.path.abspath(__file__))
    repo_root = os.path.dirname(dag_dir)

    print(f"DAG file   : {__file__}")
    print(f"DAG_DIR    : {dag_dir}")
    print(f"REPO_ROOT  : {repo_root}")

    for target in ["/opt/airflow", repo_root]:
        print(f"\n===== Tree of {target} =====")
        for root, dirs, files in os.walk(target):
            depth = root.replace(target, "").count(os.sep)
            if depth > 3:
                dirs[:] = []
                continue
            indent = "  " * depth
            print(f"{indent}{os.path.basename(root) or root}/")
            for f in files:
                print(f"{indent}  {f}")


with DAG(
    dag_id="zz_diagnostic_tree",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["diagnostic"],
) as dag:
    PythonOperator(task_id="show_tree", python_callable=show_tree)