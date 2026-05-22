from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
}

REQUIRED_ODBC_DRIVERS = [
    "ODBC Driver 17 for SQL Server",
]

# mapping: display name -> actual import name
REQUIRED_PYTHON_PACKAGES = {
    "pandas": "pandas",
    "pyodbc": "pyodbc",
    "python-dotenv": "dotenv",
    "sqlalchemy": "sqlalchemy",
    "azure-storage-blob": "azure.storage.blob",
    "openpyxl": "openpyxl",
    "pyarrow": "pyarrow",
    "fastparquet": "fastparquet",
}


def check_odbc_drivers():
    print("=" * 60)
    print("CHECKING ODBC DRIVERS")
    print("=" * 60)

    all_found = True

    try:
        import pyodbc
        print("  [OK] pyodbc imported successfully (unixodbc is working)")
    except ImportError as e:
        print(f"  [MISSING] pyodbc failed to import (unixodbc-dev likely missing): {e}")
        return False

    available_drivers = pyodbc.drivers()
    print(f"  Available drivers: {available_drivers}")

    for driver in REQUIRED_ODBC_DRIVERS:
        if driver in available_drivers:
            print(f"  [OK] {driver}")
        else:
            print(f"  [MISSING] {driver}")
            all_found = False

    return all_found


def check_python_packages():
    from importlib import import_module

    print("=" * 60)
    print("CHECKING PYTHON PACKAGES")
    print("=" * 60)

    all_found = True

    for package_name, import_name in REQUIRED_PYTHON_PACKAGES.items():
        try:
            import_module(import_name)
            print(f"  [OK] {package_name}")
        except ImportError:
            print(f"  [MISSING] {package_name}")
            all_found = False

    return all_found


def print_summary(**context):
    ti = context["ti"]
    drivers_ok = ti.xcom_pull(task_ids="check_odbc_drivers")
    packages_ok = ti.xcom_pull(task_ids="check_python_packages")

    print("=" * 60)
    print("SUMMARY")
    print("=" * 60)
    print(f"  ODBC drivers     : {'ALL FOUND' if drivers_ok else 'SOME MISSING'}")
    print(f"  Python packages  : {'ALL FOUND' if packages_ok else 'SOME MISSING'}")

    if not drivers_ok or not packages_ok:
        raise Exception("One or more dependencies are missing. Check task logs for details.")

    print("All dependencies satisfied.")


with DAG(
    dag_id="check_installed_dependencies",
    default_args=default_args,
    description="Checks whether required ODBC drivers and Python packages are installed",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["utilities", "dependencies"],
) as dag:

    check_drivers_task = PythonOperator(
        task_id="check_odbc_drivers",
        python_callable=check_odbc_drivers,
    )

    check_packages_task = PythonOperator(
        task_id="check_python_packages",
        python_callable=check_python_packages,
    )

    summary_task = PythonOperator(
        task_id="print_summary",
        python_callable=print_summary,
    )

    check_drivers_task >> check_packages_task >> summary_task