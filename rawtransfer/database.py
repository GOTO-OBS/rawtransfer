import inspect
import logging
from contextlib import contextmanager, closing
from functools import wraps

import psycopg2

from rawtransfer.utils import TransferError

logger = logging.getLogger(__name__)


def with_db_conn():
    """
    Decorator to create connection from dictionary as needed

    The underyling function signature
    """

    def wrap(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            sig = inspect.signature(func)
            if "db_conn" not in sig.parameters:
                raise ValueError(
                    "Decorator with_db_conn only works on functions with a db_conn argument"
                )
            bound_args = sig.bind(*args, **kwargs)
            bound_args.apply_defaults()
            db_conn = bound_args.arguments["db_conn"]
            if db_conn is None:
                # i.e. we are not using a db connection at all
                return func(*bound_args.args, **bound_args.kwargs)

            if isinstance(db_conn, dict):
                logger.debug("Setting up database connection")
                db_conn = psycopg2.connect(**db_conn)
            with closing(db_conn) as db_conn_:
                bound_args.arguments["db_conn"] = db_conn_
                try:
                    ret = func(*bound_args.args, **bound_args.kwargs)
                except psycopg2.OperationalError:
                    message = "Encountered OperationalError during database connection"
                    logger.exception(message)
                    # Re-raise as TransferError as it is most likely due to dropped connection
                    raise TransferError(message)
                db_conn.commit()
                return ret

        return wrapper

    return wrap


@contextmanager
def db_curs(db_conn):
    """Return a committing database cursor."""
    with closing(db_conn.cursor()) as cursor:
        yield cursor
