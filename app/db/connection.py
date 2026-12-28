import os

import psycopg
from psycopg.rows import dict_row


def get_connection() -> psycopg.Connection:
    """Create a PostgreSQL connection using DATABASE_URL."""

    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError("DATABASE_URL environment variable is not set")

    return psycopg.connect(
        database_url,
        row_factory=dict_row,
    )
