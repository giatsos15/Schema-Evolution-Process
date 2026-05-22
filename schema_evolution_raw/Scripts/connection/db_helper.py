import logging
import os
from urllib.parse import quote_plus

import pyodbc
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError, SQLAlchemyError

logger = logging.getLogger(__name__)


def get_db_env_params(
    username=None,
    password=None,
    server=None,
    database=None,
    driver=None,
    env_prefix="DB_",
) -> dict:
    server = server or os.environ.get(f"{env_prefix}SERVER")
    database = database or os.environ.get(f"{env_prefix}DATABASE")
    driver = driver or os.environ.get(f"{env_prefix}DRIVER")

    username = (
        username
        or os.environ.get(f"{env_prefix}USER")
        or os.environ.get(f"{env_prefix}USERNAME")
    )
    password = password or os.environ.get(f"{env_prefix}PASSWORD")

    return {
        "server": server,
        "database": database,
        "driver": driver,
        "username": username,
        "password": password,
    }


def log_db_diagnostics(params):
    logger.info("Database connection diagnostics:")
    logger.info("  server: %s", params.get("server"))
    logger.info("  database: %s", params.get("database"))
    logger.info("  driver: %s", params.get("driver"))
    logger.info("  username: %s", params.get("username"))
    logger.info("  password set: %s", bool(params.get("password")))

    try:
        logger.info("  available ODBC drivers: %s", pyodbc.drivers())
    except Exception:
        logger.exception("Could not list ODBC drivers")


def validate_required_params(params):
    required = ["server", "database", "driver", "username", "password"]
    missing = [field for field in required if not params.get(field)]

    if missing:
        log_db_diagnostics(params)
        raise ValueError(f"Missing required database parameter(s): {', '.join(missing)}")


def build_odbc_conn_str(params):
    return (
        f"DRIVER={{{params['driver']}}};"
        f"SERVER={params['server']};"
        f"DATABASE={params['database']};"
        f"UID={params['username']};"
        f"PWD={params['password']};"
        f"Encrypt=yes;"
        f"TrustServerCertificate=yes;"
        f"Connection Timeout=30;"
    )


def mask_secret(value: str, secret: str) -> str:
    if not secret:
        return value
    return value.replace(secret, "***")


def get_sqlalchemy_connection(params=None, *, for_experiment=False):
    if params is None:
        params = get_db_env_params()

    validate_required_params(params)

    if for_experiment:
        log_db_diagnostics(params)

    odbc_conn_str = build_odbc_conn_str(params)
    sqlalchemy_conn_str = "mssql+pyodbc:///?odbc_connect=" + quote_plus(odbc_conn_str)

    if for_experiment:
        logger.info(
            "SQLAlchemy ODBC connection string: %s",
            mask_secret(odbc_conn_str, params["password"]),
        )

    try:
        engine = create_engine(sqlalchemy_conn_str)
        conn = engine.connect()

        if for_experiment:
            logger.info("SQLAlchemy connection opened successfully.")
            result = conn.execute(text("SELECT DB_NAME(), SUSER_SNAME(), CURRENT_USER"))
            row = result.fetchone()
            logger.info("Connection test result: %s", row)

        return conn

    except OperationalError as e:
        logger.exception(
            "SQLAlchemy OperationalError: database connection failed. "
            "This is often caused by server, firewall, driver, credentials, "
            "database name, or encryption settings."
        )
        raise

    except SQLAlchemyError:
        logger.exception("SQLAlchemy error occurred.")
        raise

    except Exception:
        logger.exception("Unexpected error during SQLAlchemy connection.")
        raise


def get_pyodbc_connection(params=None, *, for_experiment=False):
    if params is None:
        params = get_db_env_params()

    validate_required_params(params)

    if for_experiment:
        log_db_diagnostics(params)

    conn_str = build_odbc_conn_str(params)

    if for_experiment:
        logger.info(
            "PyODBC connection string: %s",
            mask_secret(conn_str, params["password"]),
        )

    try:
        conn = pyodbc.connect(conn_str)

        if for_experiment:
            logger.info("PyODBC connection opened successfully.")
            cursor = conn.cursor()
            cursor.execute("SELECT DB_NAME(), SUSER_SNAME(), CURRENT_USER")
            row = cursor.fetchone()
            logger.info("Connection test result: %s", row)

        return conn

    except pyodbc.Error as e:
        logger.exception("PyODBC connection failed. Error args: %s", e.args)
        raise

    except Exception:
        logger.exception("Unexpected error during PyODBC connection.")
        raise