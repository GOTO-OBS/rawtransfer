import logging
from contextlib import contextmanager, closing
from functools import wraps

import psycopg2 as psycopg2


def with_db_conn():
    """
    Decorator to create connection from dictionary as needed

    The underyling function signature
    """

    def wrap(func):
        @wraps(func)
        def wrapper(db_conn, *args, **kwargs):
            if isinstance(db_conn, dict):
                logging.info("Setting up database connection")
                db_conn = psycopg2.connect(**db_conn)
            with closing(db_conn) as db_conn_:
                return func(db_conn_, *args, **kwargs)

        return wrapper

    return wrap


@contextmanager
def db_curs(db_conn):
    """Return a committing database cursor."""
    with closing(db_conn.cursor()) as cursor:
        yield cursor
    db_conn.commit()
