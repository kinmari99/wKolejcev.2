import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

load_dotenv()


def get_engine():

    connection_url = URL.create(
        "mssql+pyodbc",
        host=os.environ["DB_SERVER"],
        database=os.environ["DB_DATABASE"],
        query={
            "driver": os.environ["DB_DRIVER"],
            "Trusted_Connection": "yes",
            "TrustServerCertificate": "yes"
        }
    )

    engine = create_engine(
        connection_url,
        fast_executemany=True,
        pool_pre_ping=True
    )

    return engine