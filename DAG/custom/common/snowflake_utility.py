import json
import boto3
import snowflake.connector as conn
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from sqlalchemy.engine import create_engine
from snowflake.sqlalchemy import URL as SF_URL
from airflow.models import Variable


def create_conn_params_for_key_pair_auth(connect_args):
    """
    Load user-to-private-key path mapping from a centralized SSM parameter.
    Automatically handles decoding of private key if present.
    """
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')

    try:
        credential_map_str = Variable.get("snowflake_user_key_map")
        credential_map = json.loads(credential_map_str)
    except Exception as e:
        print(f"Failed to retrieve credential map: {e}")
        return connect_args  # Fallback to password-based login

    target_user = connect_args.get("user")

    if target_user in credential_map:
        paths = credential_map[target_user]

        try:
            private_key_bytes = ssm_client.get_parameter(
                Name=paths["private_key_param"], WithDecryption=True
            )["Parameter"]["Value"].encode('utf-8')

            private_key_password = ssm_client.get_parameter(
                Name=paths["private_key_password_param"], WithDecryption=True
            )["Parameter"]["Value"].encode('utf-8')

            p_key = serialization.load_pem_private_key(
                private_key_bytes,
                password=private_key_password,
                backend=default_backend()
            )

            private_key = p_key.private_bytes(
                encoding=serialization.Encoding.DER,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption()
            )

            connect_args["private_key"] = private_key
        except Exception as e:
            print(f"[ERROR] Failed to load private key for {target_user}: {e}")

    return connect_args


def get_snowflake_engine(conn_params):
    """
    Returns a SQLAlchemy engine using private key authentication from SSM if available,
    otherwise uses password-based authentication.
    """

    connect_args = {
        "user": conn_params["snowflake_user"],
        "account": conn_params["account"],
        "warehouse": conn_params["warehouse"],
        "database": conn_params["database"],
        "schema": conn_params["schema"],
        "role": conn_params["snowflake_role"]
    }

    connect_args = create_conn_params_for_key_pair_auth(connect_args)

    if "private_key" in connect_args:
        return create_engine(
            SF_URL(
                user=connect_args["user"],
                account=connect_args["account"],
                warehouse=connect_args["warehouse"],
                database=connect_args["database"],
                schema=connect_args["schema"],
                role=connect_args["role"],
            ),
            connect_args={"private_key": connect_args["private_key"]}
        )
    else:
        return create_engine(
            SF_URL(
                user=connect_args["user"],
                password=conn_params["password"],
                account=connect_args["account"],
                warehouse=connect_args["warehouse"],
                database=connect_args["database"],
                schema=connect_args["schema"],
                role=connect_args["snowflake_role"],
            )
        )


class SnowflakeCursor:

    def __init__(self, conn_params):
        self.conn = None

        connect_args = {
            "user": conn_params["snowflake_user"],
            "account": conn_params["account"],
            "warehouse": conn_params["warehouse"],
            "database": conn_params["database"],
            "schema": conn_params["schema"],
            "role": conn_params["snowflake_role"]
        }

        connect_args = create_conn_params_for_key_pair_auth(connect_args)

        if "private_key" in connect_args:
            self.conn = conn.connect(**connect_args)
        else:
            connect_args["password"] = conn_params["password"]
            self.conn = conn.connect(**connect_args)

        self.cur = self.conn.cursor()

    def execute(self, sql):
        """Execute an sql statement"""
        self.cur.execute(sql)

    def execute_block(self, sql_commands):
        """Execute a list of sql statements in a transaction block"""
        self.begin()
        for sql in sql_commands:
            self.execute(sql)
        self.commit()

    def rowcount(self):
        """Get the row count of the previously executed statement from the cursor"""
        return self.cur.rowcount

    def begin(self):
        """Begin a transaction"""
        print("Beginning Transaction")
        self.cur.execute("BEGIN")

    def commit(self):
        """Commit the transaction"""
        print("Committing transaction")
        self.cur.execute("COMMIT")

    def rollback(self):
        """Rollback the transaction"""
        print("Rolling back transaction")
        self.cur.execute("ROLLBACK")

    def close(self):
        """Close the connection"""
        print("Closing connection")
        self.conn.close()

    def raise_execution_exception(self, exc):
        """Raise the exception, rollback the current transaction, and close the connection"""
        print("[ERROR] - Query execution Failed")
        try:
            self.rollback()
        except Exception:
            pass
        self.close()
        raise exc

    def fetch_single_element(self):
        """Return element one from row one
        This is used for things like `SELECT COUNT(*)`
        where only a single value is expected.
        This method should not be confused with the common DB-API function `fetchone`.
        """
        results = self.cur.fetchone()
        if results:
            return results[0]
        else:
            raise ValueError("Could not fetch single element from results: {}".format(results))

    def fetchall(self):
        """Fetch all results from the cursor"""
        return self.cur.fetchall()

    def fetchone(self):
        return self.cur.fetchone()

    def description(self):
        return self.cur.description
