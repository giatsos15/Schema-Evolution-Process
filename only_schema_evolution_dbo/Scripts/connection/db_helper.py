import os
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
import pyodbc


def get_db_env_params(
    username=None, 
    password=None, 
    server=None,
    database=None,
    driver=None,
    env_prefix="DB_"
) -> dict:
    server = server or os.environ.get(f"{env_prefix}SERVER")
    database = database or os.environ.get(f"{env_prefix}DATABASE")
    driver = driver or os.environ.get(f"{env_prefix}DRIVER")
    username = username or os.environ.get(f"{env_prefix}USER")
    password = password or os.environ.get(f"{env_prefix}PASSWORD")
    return {
        "server": server,
        "database": database,
        "driver": driver,
        "username": username,
        "password": password,
    }


def get_sqlalchemy_connection(params=None, *, for_experiment=False):
    if params is None:
        params = get_db_env_params()
    required = ["server", "database", "driver", "username", "password"]
    for field in required:
        if not params.get(field):
            raise ValueError(f"Missing required parameter: {field}")
    
    conn_str = (
        f"mssql+pyodbc://{params['username']}:{params['password']}"
        f"@{params['server']}/{params['database']}"
        f"?driver={params['driver']}&charset=utf8"
    )
    if for_experiment:
        print(f"Connecting with: {conn_str.split('@')[0]}...@...")

    try:
        engine = create_engine(conn_str)
        conn = engine.connect()
        if for_experiment:
            print("Connection successful!")
        return conn
    except OperationalError as e:
        print("Connection failed. Please check your username and password.")
        print(f"Error details: {e}")
        raise


def get_pyodbc_connection(params=None, *, for_experiment=False):
    if params is None:
        params = get_db_env_params()
    required = ["server", "database", "driver", "username", "password"]
    for field in required:
        if not params.get(field):
            raise ValueError(f"Missing required parameter: {field}")

    conn_str = (
        f"DRIVER={{{params['driver']}}};"
        f"SERVER={params['server']};"
        f"DATABASE={params['database']};"
        f"UID={params['username']};"
        f"PWD={params['password']};"
        f"TrustServerCertificate=yes;"
    )
    if for_experiment:
        print(f"Connecting with: {conn_str.rsplit('PWD=', 1)[0]}...")

    try:
        return pyodbc.connect(conn_str)
    except Exception as e:
        print("PyODBC connection failed. Please check your parameters.")
        print(f"Error details: {e}")
        raise
