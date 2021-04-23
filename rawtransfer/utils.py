import json
import logging
import os
import shutil
import subprocess
import traceback

import requests as requests

from rawtransfer.database import with_db_conn, db_curs

logger = logging.getLogger(__name__)


class FITSFileError(Exception):
    pass


class DatabaseError(Exception):
    pass


class TransferError(Exception):
    pass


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


def subprocess_run(subproc_args, timeout=None):
    """Return the return code from a subprocess call and handle error logging."""
    logger.debug(f"Making subprocess call with args {subproc_args}")
    r = subprocess.run(
        subproc_args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout
    )
    if r.returncode:
        logger.error(f"Subprocess call with args {subproc_args} returned code {r.returncode}")
        logger.error(f"Subprocess stdout: {r.stdout.decode()}")
        logger.info(f"Subprocess stderr: {r.stderr.decode()}")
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
    logger.debug("Link connection established")


@with_db_conn()
def ensure_database_reachable(db_conn):
    logger.debug("Checking database connection")
    with db_curs(db_conn) as cursor:
        cursor.execute("select 1")


def canary_func(host=None, db_conn=None, ssh_controlmaster=True):
    """A canary function that will raise errors if remote resource(s) fail"""
    if host:
        ensure_host_reachable(host, ssh_controlmaster=ssh_controlmaster)
    if db_conn is not None:
        ensure_database_reachable(db_conn)
    logger.debug("Canary passed successfully")


def overwrite_unpacked_func(source_directory, delaysec):
    """Replaces the original source files with packed versions after a delay."""
    search_command = f"find {source_directory} -name '*fits.copied' -mmin +{delaysec/60}"
    try:
        r = subprocess.run(search_command, shell=True, stdout=subprocess.PIPE, timeout=30)
    except subprocess.TimeoutExpired:
        logger.warning("Timed out while searching for files to overwrite unpacked")
        return
    copied_filepaths = r.stdout.decode().split()
    logger.info(f"Found {len(copied_filepaths)} to overwrite")
    for copied_filepath in copied_filepaths:
        unpacked_filepath = copied_filepath.rstrip(".copied")
        packed_filepath = f"{unpacked_filepath}.fz"
        try:
            shutil.move(packed_filepath, unpacked_filepath)
        except FileNotFoundError:
            logger.warning(f"Tried to move non-existant file {packed_filepath}")
        else:
            os.remove(copied_filepath)


def slack_notify_canary(webhook_url, duration):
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
