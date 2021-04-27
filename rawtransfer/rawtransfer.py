"""
rawtransfer - a package to handle transfer of raw data to a data centre

This module should be run as a service, or similar, to continuously
monitor for new files and initate their transfer.
"""
import argparse
import functools
import logging
import sys
from logging import handlers

from rawtransfer import utils, transfer
from rawtransfer.watcher import TaskQueue, RawDataTransferEventHandler, Watcher

logger = logging.getLogger("rawtransfer")


def main(args=None):

    parser = argparse.ArgumentParser(
        description="Raw data transfer manager.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument(
        "source_directory", type=str, help="Local directory to watch recursively for new raw data."
    )
    parser.add_argument(
        "destination",
        type=str,
        help="Parent directory to transfer raw data to. This can be remote by "
        "giving an `ssh`-style destination (e.g. "
        "user@host:/path/to/destination). The presence of a ':' will "
        "trigger remote actions. Avoid ':' in this value, except where "
        "being used to indicate a remote host.",
    )
    parser.add_argument(
        "--pattern",
        "-p",
        type=str,
        nargs="+",
        default="*.fits",
        help="Glob-style file pattern matching for raw data.",
    )
    parser.add_argument(
        "--suffix",
        "-s",
        type=str,
        default=None,
        help="Suffix of files used to denote the presence of an actual raw "
        "data file of interest. This can prevent issues due to "
        "processing a file while it is still being written, by having "
        "the programme creating the raw data perform touch a file of the "
        "same name with this suffix once the file is finished with. "
        "If None then this step is ignored.",
    )
    parser.add_argument(
        "--header-card",
        "-hc",
        type=str,
        default="DATE-OBS",
        help="Name of the header card in the raw data containing the datetime"
        " (in ISO format) to use when orgranising the file into a YYYY/MM/DD "
        "sub-directory sturcture at `destination`. FITS extensions will be "
        "read in ascending order and the first instance of this card will be "
        "used.",
    )
    parser.add_argument("--db-host", type=str, default=None, help="Hostname of transfer database.")
    parser.add_argument("--db-name", type=str, default=None, help="Name of transfer database.")
    parser.add_argument("--db-user", type=str, default=None, help="User of transfer database.")
    parser.add_argument("--db-port", type=int, default=None, help="Port of transfer database.")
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
        help="Interval at which to run canary for checking remote resources" "are accessible.",
    )

    parser.add_argument(
        "--overwrite-delay",
        "-od",
        type=int,
        default=300,
        help="Minimum time in seconds after which to overwrite a source raw "
        "data file with its compressed, packed version. Set to < 0 to skip.",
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
            args_dict["logfile"], when="d", interval=1, backupCount=9, utc=True,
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
        db_conn=db_conn_info,
        ssh_controlmaster=args_dict["ssh_controlmaster"],
    )
    str_sig = utils.stringify_signature(transfer.transfer_file, kwargs=partial_kwargs)
    logger.info(f"Generating partial transfer file function with signature {str_sig}")
    transfer_file_partial = functools.update_wrapper(
        functools.partial(transfer.transfer_file, **partial_kwargs), transfer.transfer_file
    )

    # Create a function to notify exceptions over slack if a webhook url is provided
    slack_webhook_url = args_dict["slack_webhook_url"]
    if slack_webhook_url:
        exception_callback = functools.update_wrapper(
            functools.partial(utils.slack_notify_exception_func, webhook_url=slack_webhook_url),
            utils.slack_notify_exception_func,
        )
    else:
        exception_callback = None

    # Create a canary function to check remote resources reachable, as required
    destination_host, _ = utils.split_destination_host(args_dict["destination"])
    if destination_host or db_conn_info is not None:
        canary = functools.update_wrapper(
            functools.partial(
                utils.canary_func,
                host=destination_host,
                db_conn=db_conn_info,
                ssh_controlmaster=args_dict["ssh_controlmaster"],
            ),
            utils.canary_func,
        )
    else:
        canary = None

    # Create a function to replaced uncompressed source files with the compressed
    overwrite_unpacked_deplay = args_dict["overwrite_delay"]
    if overwrite_unpacked_deplay >= 0:
        overwrite_unpacked = functools.update_wrapper(
            functools.partial(
                utils.overwrite_unpacked_func,
                source_directory=args_dict["source_directory"],
                delaysec=args_dict["overwrite_delay"],
            ),
            utils.overwrite_unpacked_func,
        )
    else:
        overwrite_unpacked = None

    q = TaskQueue(num_workers=args_dict["workers"], exception_callback=exception_callback)
    e = RawDataTransferEventHandler(
        pattern=args_dict["pattern"],
        func=transfer_file_partial,
        suffix=args_dict["suffix"],
        task_queue=q,
    )
    w = Watcher(
        directory=args_dict["source_directory"],
        event_handler=e,
        canary=canary,
        canary_interval=args_dict["canary_interval"],
        overwrite_unpacked=overwrite_unpacked,
        slack_webhook_url=args_dict["slack_webhook_url"],
    )
    # Starts an infinite loop to monitor the directory
    w.run()


if __name__ == "__main__":
    main(sys.argv[1:])
