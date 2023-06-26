import json
import logging
import os
import shutil
import subprocess
import traceback
from datetime import datetime, timedelta
from typing import Union, Sequence

import psycopg2
import requests as requests
from psycopg2 import sql
from psycopg2.extras import execute_values

from rawtransfer.database import with_db_conn, db_curs

logger = logging.getLogger(__name__)


class FITSFileError(Exception):
    pass


class DatabaseError(Exception):
    pass


class TransferError(Exception):
    pass


class RemotePermissionError(Exception):
    pass


class EmptyError(Exception):
    """Never raised, but used to fill in the dynamic exception type when run in backfill-only mode."""

    pass


def check_binaries(binaries):
    """Raises error if any of the binaries in the list are not found."""
    for binary in binaries:
        if shutil.which(binary) is None:
            raise RuntimeError(
                f"Command `{binary}` was not found - ensure it is "
                f"installed and in the system PATH"
            )


def stringify_signature(task_fn, args=None, kwargs=None):
    """Return a human-readable string of a function call."""
    args = args or ()
    kwargs = kwargs or {}
    task_str = getattr(task_fn, "__name__", "[unknown_callable]")
    args_str = ", ".join(map(str, args))
    join_str = ", " if (args_str and kwargs) else ""
    kwargs_str = ", ".join(f"{name}={value}" for name, value in kwargs.items())
    return f"{task_str}({args_str}{join_str}{kwargs_str})"


def ssh_command(controlmaster):
    """Return list of arguments to call ssh, including controlmaster as required"""
    if not controlmaster:
        return ["ssh"]
    return [
        "ssh",
        "-o",
        "ControlMaster=auto",
        "-o",
        "ControlPersist=5m",
        "-o",
        "ControlPath=/tmp/%r@%h:%p",
    ]


def subprocess_run(subproc_args, timeout=None, full=False):
    """Return the return code from a subprocess call and handle error logging."""
    logger.debug(f"Making subprocess call with args {subproc_args}")
    r = subprocess.run(
        subproc_args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout
    )
    if r.returncode:
        logger.error(f"Subprocess call with args {subproc_args} returned code {r.returncode}")
        logger.error(f"Subprocess stdout: {r.stdout.decode()}")
        logger.error(f"Subprocess stderr: {r.stderr.decode()}")
    if full:
        return r
    return r.returncode


def split_destination_host(destination):
    """Splits a ssh-like destination into a host and directory."""
    if ":" in destination:
        destination_host, destination_directory = destination.split(":")
    else:
        destination_host, destination_directory = False, destination
    logger.debug(
        f"Found destination host = {destination_host} and directory = {destination_directory}"
    )
    return destination_host, destination_directory


def ensure_host_reachable(host, ssh_controlmaster=True, timeout=5):
    """Raises error if ssh-link cannot be made to host."""
    logger.debug("Checking host is reachable")
    retcode = subprocess_run(
        ssh_command(ssh_controlmaster) + ["-o", f"ConnectTimeout={timeout}", host, "exit"]
    )
    if retcode:
        raise TransferError(f"Failed to make ssh connection to host {host}")
    logger.debug("SSH link connection established")


@with_db_conn()
def ensure_database_reachable(db_conn):
    logger.debug("Checking database connection")
    with db_curs(db_conn) as cursor:
        cursor.execute("select 1")
        logger.debug("Database connection established")


def canary_func(host=None, db_conn=None):
    """A canary function that will raise errors if remote resource(s) fail"""
    if host:
        # Explicitly do not use ssh controlmaster here since we do not connect
        # using a lingering, interrupted connection - this affects ConnectTimeout
        # being triggered
        ensure_host_reachable(host, ssh_controlmaster=False)
    if db_conn is not None:
        ensure_database_reachable(db_conn)
    logger.debug("Canary passed successfully")


def overwrite_unpacked_func(source_directory, since_hours_ago, recency_window_seconds):
    """
    Replace original source files with packed versions in a time window.

    Parameters
    ----------
    source_directory : str
        Directory in which to search for files.
    since_hours_ago : float
        The number of hours to search back from the current time.
    recency_window_seconds : int
        Only files last modified at least this many seconds ago will be
        found.
    """

    now = datetime.utcnow()
    start_time = now - timedelta(hours=since_hours_ago)
    end_time = now - timedelta(seconds=recency_window_seconds)
    logger.debug(
        f"Searching for copied files last modified between {start_time} and " f"{end_time} (UTC)"
    )

    search_args = [
        "find",
        source_directory,
        "-name",
        "*.copied",
        "-newermt",
        f"{start_time}+00:00",
        "-not",
        "-newermt",
        f"{end_time}+00:00",
    ]
    try:
        r = subprocess_run(search_args, timeout=60, full=True)
    except subprocess.TimeoutExpired:
        logger.warning("Timed out while searching for files to overwrite unpacked")
        return
    filepaths_copied = r.stdout.decode().split()
    logger.info(f"Found {len(filepaths_copied)} to overwrite")
    for filepath_copied in filepaths_copied:
        filepath_unpacked = filepath_copied[: -len(".copied")]
        filepath_packed = f"{filepath_unpacked}.fz"
        try:
            shutil.move(filepath_packed, filepath_unpacked)
        except FileNotFoundError:
            logger.warning(f"Tried to move non-existant file {filepath_packed}")
        else:
            os.remove(filepath_copied)


@with_db_conn()
def not_transferred(
    source_directory: str,
    patterns: Sequence[str],
    since_hours_ago: float,
    recency_window_seconds: int,
    db_conn: Union[psycopg2.extensions.connection, dict],
    db_table: str,
):
    """
    Return filepaths missing from transfer database in a time window.

    The time window runs from 12 hours ago to `BACKFILL_RECENCY_WINDOW`
    seconds ago. Files with modification times within this window are found
    from the `source_directory` and cross-checked with the transfer database.
    Any files not found in the database have their filepaths returned.

    Parameters
    ----------
    source_directory : str
        Directory in which to search for files.
    patterns : Sequence
        Glob-style file pattern(s) matching for raw data.
    since_hours_ago : float
        The number of hours to search back from the current time.
    recency_window_seconds : int
        Only files last modified at least this many seconds ago will be
        found.
    db_conn : psycopg2.extensions.connection or dict
        The raw transfer database connection or a dictionary of database
        connection information to create one from. The @with_db_conn will
        generate the connection (if needed) and close it at the end.
    db_table : str
        Name of table in database in which to search for existing transfers.

    Returns
    -------
    filepaths : list
        A list of filepaths that do not exist in the transfer database. Will be
        empty list if none are found.
    """
    now = datetime.utcnow()
    start_time = now - timedelta(hours=since_hours_ago)
    end_time = now - timedelta(seconds=recency_window_seconds)
    logger.debug(
        f"Searching for missing transfer of files last modified between {start_time} and "
        f"{end_time} (UTC)"
    )

    tocheck_filepaths = []
    for pattern in patterns:
        search_args = [
            "find",
            source_directory,
            "-name",
            pattern,
            "-newermt",
            f"{start_time}+00:00",
            "-not",
            "-newermt",
            f"{end_time}+00:00",
        ]

        try:
            r = subprocess_run(search_args, timeout=60, full=True)
        except subprocess.TimeoutExpired:
            logger.warning("Timed out while searching for files to backfill")
            return []
        tocheck_filepaths.extend(r.stdout.decode().split())
    logger.info(f"Found {len(tocheck_filepaths)} files to check for missing transfers")

    if not len(tocheck_filepaths):
        return []

    with db_curs(db_conn) as cursor:
        # Store the filepaths to check in a temporary table to quickly
        # find those missing from the transfer database
        logger.debug("Generating temporary table of filepaths to check")
        cursor.execute("create temp table tocheck (source_filepath text primary key)")
        execute_values(
            cursor,
            "insert into tocheck (source_filepath) values %s",
            [(f,) for f in tocheck_filepaths],
            page_size=1000,
        )
        logger.debug("Checking for filepaths not in transfer database")
        query = sql.SQL(
            "select source_filepath from tocheck "
            "where not exists "
            "(select from {db_table} where source_filepath = tocheck.source_filepath)"
        ).format(db_table=sql.Identifier(db_table))
        query_as_str = "  ".join(str(cursor.mogrify(query)).split())
        logger.debug(f"Running SQL query: {query_as_str}")
        cursor.execute(query)
        not_transferred_filepaths = [r[0] for r in cursor.fetchall()]
    logger.info(
        f"Found {len(not_transferred_filepaths)} filepaths without entries in transfer database"
    )

    return not_transferred_filepaths


def slack_notify_canary(webhook_url, duration, exception):
    """Send a slack alert indicated the canary has revived"""
    logger.debug("Sending Slack notification about canary")
    slack_payload = {
        "blocks": [
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": "  :heavy_exclamation_mark: Canary has been revived :hatched_chick:",
                },
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"At least one remote resource has been inaccessible since approximately {duration} .",
                },
            },
            # A section desscribing the initial exception raised
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"The initial exception was:\n```{exception}```",
                },
            },
        ]
    }
    response = requests.post(
        webhook_url, data=json.dumps(slack_payload), headers={"Content-Type": "application/json"}
    )
    if response.status_code != 200:
        logger.exception(
            f"Sending slack notification failed with status code: {response.status_code}, error message:"
            f" {response.text}"
        )


def slack_notify_exception_func(message, exception, webhook_url):
    """Sends a slack notification of an exception"""
    logger.debug("Sending Slack notification about exception")
    try:
        exception = "".join(
            traceback.format_exception(
                etype=type(exception), value=exception, tb=exception.__traceback__
            )
        ).strip()
    except AttributeError:
        exception = str(exception)
    slack_payload = {
        "blocks": [
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": " :red_circle: An exception has occured while processing",
                },
            },
            {"type": "divider"},
            {"type": "section", "text": {"type": "mrkdwn", "text": f"*Message:*\n{message}"}},
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*Exception traceback:*\n```{exception}```"},
            },
        ]
    }
    response = requests.post(
        webhook_url, data=json.dumps(slack_payload), headers={"Content-Type": "application/json"}
    )
    if response.status_code != 200:
        logger.exception(
            f"Sending slack notification failed with status code: {response.status_code}, error message:"
            f" {response.text}"
        )
