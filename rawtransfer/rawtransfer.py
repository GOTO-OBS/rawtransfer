"""
rawtransfer - a package to handle transfer of raw data to a data centre

This module should be run as a service, or similar, to continuously
monitor for new files and initate their transfer.
"""
import argparse
import functools
import logging
import subprocess
import sys
from logging import handlers

import psycopg2

import rawtransfer.utils
from rawtransfer import utils, transfer
from rawtransfer.utils import TransferError, EmptyError
from rawtransfer.watcher import TaskQueue, RawDataTransferEventHandler, Watcher

logger = logging.getLogger("rawtransfer")


def main(args=None):
    """
    Start a looping watcher to perform raw transfer

    Linked via the console script `raw-transfer`, which is
    available upon installation of the package.
    """
    # Check that the find, fitscheck and fpack binaries are available
    utils.check_binaries(("find", "fitscheck", "fpack"))

    parser = argparse.ArgumentParser(
        description="Raw data transfer manager.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument(
        "source_directory",
        type=str,
        help="Absolute path to local directory to watch recursively for new raw data.",
    )
    parser.add_argument(
        "destination",
        type=str,
        help="Absolute path to directory to transfer raw data into. This can be remote by "
        "giving an `ssh`-style destination (e.g. user@host:/path/to/destination). "
        "The presence of a ':' will trigger remote actions. Avoid ':' in this value, "
        "except where being used to indicate a remote host.",
    )
    parser.add_argument(
        "--backfill-only",
        "--bo",
        action="store_true",
        help="Only perform a single backfill operation to complete missed transfers."
        "This will prevent starting the watcher mode.",
    )
    parser.add_argument(
        "--patterns",
        "-p",
        type=str,
        nargs="+",
        default=["*.fits"],
        help="Glob-style file pattern(s) used for matching raw data to be transferred. "
        "Files created in or moved into the directory structure of `source_directory` "
        "will be matched against these patterns.",
    )
    parser.add_argument(
        "--metadata-regex",
        "--mr",
        type=str,
        default=None,
        help="Regex used for extracting meta-data from the filenames when using a database "
        "to store transfers. This regex should include named groups via the Python-specific "
        "regex extension to capture meta-data values which will be stored in the transfer "
        "database. These groups *must* be used to capture integers only and there *must* be "
        "a column in the transfer database table matching each named group. "
        r"E.g. 'r(?P<run>\d+).fits' will capture the 'run' number from file names looking "
        "something like 'r0123.fits' and store it as an int in the run column of the "
        "database. If None, no meta-data capture is attempted.",
    )
    parser.add_argument(
        "--header-card",
        "-hc",
        type=str,
        default="DATE-OBS",
        help="Name of the header card in the raw data containing the datetime"
        " (in ISO format) to use when orgranising the file into a YYYY-MM-DD "
        "sub-directory sturcture at `destination`. FITS extensions will be "
        "read in ascending order and the first instance of this card will be "
        "used.",
    )
    parser.add_argument("--db-host", type=str, default=None, help="Hostname of transfer database.")
    parser.add_argument("--db-name", type=str, default=None, help="Name of transfer database.")
    parser.add_argument("--db-user", type=str, default=None, help="User of transfer database.")
    parser.add_argument("--db-port", type=int, default=None, help="Port of transfer database.")
    parser.add_argument(
        "--db-table", type=str, default=None, help="Table name to use in the transfer database."
    )
    parser.add_argument(
        "--copy-timeout",
        "-ct",
        type=int,
        default=30,
        help="Time in seconds to allow for the file copy to take place before raising an error.",
    )
    parser.add_argument(
        "--workers",
        "-w",
        type=int,
        default=8,
        help="Number of threads used for processing raw data.",
    )
    parser.add_argument(
        "--ssh-controlmaster",
        "-sshcm",
        action="store_true",
        help="Whether to use ssh ControlMaster to multiplex the connection "
        "for short operations. The scp call to copy the files will not "
        "use multiplexing even if this option is set - a single "
        "connection may be rate-limited and higher throughput can be "
        "achieved with multiple connections. If you wish to use "
        "multiplexing for all connections, please specify it in your "
        "~/.ssh/config file instead.",
    )
    parser.add_argument(
        "--canary-interval",
        "-ci",
        type=int,
        default=15,
        help="Interval in seconds at which to run canary for checking remote "
        "resources are accessible. Set to <=0 to turn off checking resources.",
    )
    parser.add_argument(
        "--backfill-interval",
        "-bi",
        type=int,
        default=1200,
        help="Interval in seconds at which to run regular back-filling of "
        "missed transfers. This requires the use of a database. The "
        "backfill will look back 12 hours for file created that have "
        "not been transferred. A short recency window is added to "
        "prevent attempting duplicate processing for files currently "
        "being transferred. Set to <=0 to turn off regular "
        "back-filling. (Note this is separate to the --backfill-only "
        "option, which will run back-filling once. This setting is "
        "to ensure continuous back-filling occurs whilst in watcher "
        "mode in case of resource downtime.)",
    )
    parser.add_argument(
        "--backfill-hours",
        "--bh",
        type=float,
        default=12.0,
        help="Number of hours ago to search for files during any backfill "
        "(either a single backfill or during a full run of the watcher).",
    )
    parser.add_argument(
        "--backfill-recency-window",
        "--brw",
        type=float,
        default=600,
        help="Only files older than this many seconds will be found during"
        " any backfill (either a single backfill or during a full run "
        "of the watcher).",
    )
    parser.add_argument(
        "--overwrite-unpacked-interval",
        "-oi",
        type=int,
        default=1200,
        help="Interval in seconds at which to overwrite a source raw "
        "data file with its compressed, packed version. Set to <= 0 "
        "turn off overwriting.",
    )
    parser.add_argument(
        "--overwrite-unpacked-hours",
        "--oh",
        type=float,
        default=12.0,
        help="Number of hours ago to search for files during overwrite.",
    )
    parser.add_argument(
        "--overwrite-unpacked-recency-window",
        "--orw",
        type=float,
        default=600,
        help="Only files older than this many seconds will be found during" " overwrite.",
    )
    parser.add_argument(
        "--patience",
        type=float,
        default=0.02,
        help="If a newly-created file in `source_directory` does not change"
        "in size after this many seconds, it is assumed that the file "
        "has finished being written. This is to prevent processing "
        "before file completion. The better method is to create raw "
        "data atomically via a `mv`-like command.",
    )
    parser.add_argument(
        "--logfile",
        "-l",
        type=str,
        default=None,
        help="Base filepath of a rotating set of log files. Logs roll over"
        "at midnight UTC and are kept for 10 days. The logfile will always "
        "have DEBUG verbosity.",
    )
    parser.add_argument(
        "--slack-webhook-url",
        type=str,
        default=None,
        help="A Slack webhook url which is used to post notifications"
        "about exceptions and problems with remote resources.",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="count",
        default=0,
        help="Increase the verbosity of console/stream logging. `-v` for "
        "INFO messages, `-vv` for DEBUG. Default is WARNING.",
    )

    args_dict = vars(parser.parse_args(args))

    # Set up logging
    log_levels = [logging.WARNING, logging.INFO, logging.DEBUG]
    log_level = log_levels[min(len(log_levels) - 1, args_dict["verbose"])]
    fmt = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(threadName)s - %(message)s")

    logger.setLevel(logging.DEBUG if args_dict["logfile"] else log_level)
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    sh.setLevel(log_level)
    logger.addHandler(sh)

    if args_dict["logfile"] is not None:
        fh = handlers.TimedRotatingFileHandler(
            args_dict["logfile"],
            when="d",
            interval=1,
            backupCount=9,
            utc=True,
        )
        fh.setFormatter(fmt)
        fh.setLevel(logging.DEBUG)
        logger.addHandler(fh)

    # Set up and test transfer database connection if needed
    host = args_dict["db_host"]
    dbname = args_dict["db_name"]
    user = args_dict["db_user"]
    port = args_dict["db_port"]
    if any((host, dbname, user, port)):
        if not args_dict["db_table"]:
            raise ValueError("Must specify a table name (`--db-table`) if using a database.")
        db_conn_info = dict(host=host, dbname=dbname, user=user, port=port)
        logger.info(f"Using transfer database connection {db_conn_info}")
    else:
        logger.warning("Not using a transfer database - use of a database is STRONGLY recommended")
        db_conn_info = None

    # Create a partial signature to the processing function, by filling in
    # fixed arguments here. This is passed to the event handler and simplifies
    # passing arguments around.
    partial_kwargs = dict(
        destination=args_dict["destination"],
        header_card=args_dict["header_card"],
        copy_timeout=args_dict["copy_timeout"],
        metadata_regex=args_dict["metadata_regex"],
        db_conn=db_conn_info,
        db_table=args_dict["db_table"],
        ssh_controlmaster=args_dict["ssh_controlmaster"],
    )
    str_sig = utils.stringify_signature(transfer.transfer_file, kwargs=partial_kwargs)
    logger.info(f"Generating partial transfer file function with signature {str_sig}")
    transfer_file_partial = functools.update_wrapper(
        functools.partial(transfer.transfer_file, **partial_kwargs), transfer.transfer_file
    )

    # Create a partial function to notify exceptions over slack if a webhook url is provided
    slack_webhook_url = args_dict["slack_webhook_url"]
    if slack_webhook_url:
        logger.info("Generating processing exception callback function")
        exception_callback = functools.update_wrapper(
            functools.partial(utils.slack_notify_exception_func, webhook_url=slack_webhook_url),
            utils.slack_notify_exception_func,
        )
    else:
        logger.info("Skipping generation of processing exception callback function")
        exception_callback = None

    # Create a partial canary function to check remote resources reachable, as required
    destination_host, _ = utils.split_destination_host(args_dict["destination"])
    if (destination_host or db_conn_info is not None) and args_dict["canary_interval"] > 0:
        logger.info("Generating canary function")
        canary_f = functools.update_wrapper(
            functools.partial(
                utils.canary_func,
                host=destination_host,
                db_conn=db_conn_info,
            ),
            utils.canary_func,
        )
    else:
        logger.info("Skipping generation of canary function")
        canary_f = None

    # Create a function to replaced uncompressed source files with the compressed
    if args_dict["overwrite_unpacked_interval"] >= 0:
        logger.info("Generating overwrite unpacking function")
        overwrite_unpacked_f = functools.update_wrapper(
            functools.partial(
                utils.overwrite_unpacked_func,
                source_directory=args_dict["source_directory"],
                since_hours_ago=args_dict["overwrite_unpacked_hours"],
                recency_window_seconds=args_dict["overwrite_unpacked_recency_window"],
            ),
            utils.overwrite_unpacked_func,
        )
    else:
        logger.info("Skipping generation of overwrite unpacking function")
        overwrite_unpacked_f = None

    # Create a partial function to get file paths for back-filling of the transfers.
    # This requires the use of the database.
    if db_conn_info is not None and args_dict["backfill_interval"] > 0:
        backfill_f = functools.update_wrapper(
            functools.partial(
                rawtransfer.utils.not_transferred,
                source_directory=args_dict["source_directory"],
                patterns=args_dict["patterns"],
                since_hours_ago=args_dict["backfill_hours"],
                recency_window_seconds=args_dict["backfill_recency_window"],
                db_conn=db_conn_info,
                db_table=args_dict["db_table"],
            ),
            rawtransfer.utils.not_transferred,
        )
        logger.info("Generating back-filling function")
    else:
        logger.info("Skipping generation of back-filling function")
        backfill_f = None

    # When back-filling, there is no watcher to revive the task-queue after
    # a pause, so we must resort to retrying immediately. Added this to gotchas.
    if args_dict["backfill_only"]:
        pause_on = (EmptyError,)
        retry_on = (
            (
                TransferError,
                psycopg2.OperationalError,
                subprocess.TimeoutExpired,
            ),
        )
    else:
        pause_on = (TransferError, psycopg2.OperationalError)
        retry_on = (subprocess.TimeoutExpired,)
    q = TaskQueue(
        num_workers=args_dict["workers"],
        pause_on=pause_on,
        retry_on=retry_on,
        exception_callback=exception_callback,
        exception_callback_on_retry=True,
    )
    e = RawDataTransferEventHandler(
        patterns=args_dict["patterns"],
        func=transfer_file_partial,
        patience=args_dict["patience"],
        task_queue=q,
    )

    if args_dict["backfill_only"]:
        logger.info("Starting single back-filling operation")
        not_transferred_filepaths = backfill_f()
        for not_transferred_filepath in not_transferred_filepaths:
            e.process(not_transferred_filepath)
        e.task_queue.join()
        logger.info("Back-filling operation complete")
        return

    w = Watcher(
        directory=args_dict["source_directory"],
        event_handler=e,
        canary=canary_f,
        canary_interval=args_dict["canary_interval"],
        overwrite_unpacked=overwrite_unpacked_f,
        overwrite_unpacked_interval=args_dict["overwrite_unpacked_interval"],
        backfill=backfill_f,
        backfill_interval=args_dict["backfill_interval"],
        slack_webhook_url=args_dict["slack_webhook_url"],
    )
    # Starts an infinite loop to monitor the directory
    w.run()


if __name__ == "__main__":
    main(sys.argv[1:])
