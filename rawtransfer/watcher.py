"""
rawtransfer - a package to handle transfer of raw data to a data centre

This module should be run as a service, or similar, to continuously
monitor for new files and initate their transfer.
"""
import argparse
import functools
import logging
import os
import queue
import sys
import threading
import time
from logging import handlers
from typing import Optional

import humanize as humanize
from watchdog.events import PatternMatchingEventHandler
from watchdog.observers.polling import PollingObserver

from rawtransfer import transfer
from rawtransfer import utils
from rawtransfer.utils import TransferError

logger = logging.getLogger("rawtransfer")

SLEEP_INTERVAL = 3


class TaskQueue(queue.Queue):
    """
    A little class to hold workers and pass them threaded tasks with specific arguments.

    Based on
    https://medium.com/@shashwat_ds/a-tiny-multi-threaded-job-queue-in-30-lines-of-python-a344c3f3f7f0

    Parameters
    ----------
    num_workers : int
        Number of threaded workers to use for processing the queue
    exception_callback : callable, optional
        Callable to be invoked when any exception is raised during the
        processing of a task. Should have the following call signature:
        `exception_callback(message, exception)`.
    """

    def __init__(self, num_workers: int, exception_callback: Optional[callable] = None):
        super().__init__()
        logger.info(f"Starting TaskQueue with {num_workers} workers")
        self.num_workers = num_workers
        self.exception_callback = exception_callback

        self._is_paused = False

        self.start_workers()

    def pause(self):
        if not self._is_paused:
            logger.info("Pausing task queue")
            self._is_paused = True

    def resume(self):
        if self._is_paused:
            logger.info("Resuming task queue")
            self._is_paused = False

    def wait_for_resume(self):
        while self._is_paused:
            time.sleep(SLEEP_INTERVAL)

    def add_task(self, task, *args, **kwargs):
        args = args or ()
        kwargs = kwargs or {}
        self.put((task, args, kwargs))

    def start_workers(self):
        for i in range(self.num_workers):
            self.spawn_thread()

    def spawn_thread(self):
        logger.info(f"Starting thread")
        t = threading.Thread(target=self.worker)
        t.daemon = True
        t.start()

    def worker(self):
        logger.info("Thread started")
        while True:
            self.wait_for_resume()
            try:
                # Purposefully timeout so that we have a chance to return to the
                # start of the while-loop, and thus check if the queue has been
                # paused.
                task_fn, args, kwargs = self.get(timeout=SLEEP_INTERVAL)
            except queue.Empty:
                continue
            logger.info(f"Calling {utils.stringify_signature(task_fn, args, kwargs)}")
            # noinspection PyBroadException
            try:
                task_fn(*args, **kwargs)
            except TransferError:
                logger.error("Got TransferError from task - cautiously pausing the task queue")
                self.pause()
                logger.info("Re-adding task to queue")
                self.add_task(task_fn, args, kwargs)
            except Exception as exception:
                message = f"Got an exception while running {utils.stringify_signature(task_fn, args, kwargs)}"
                logger.exception(message)
                self.exception_callback(message, exception)
            finally:
                self.task_done()


class RawDataTransferEventHandler(PatternMatchingEventHandler):
    """
    Performs raw data transfer to a remote data centre.

    Parameters
    ----------
    pattern : Sequence
        A sequence of filename patterns to match in the directory
        (e.g. ["*.fits"])
    func : callable
        A callable to be invoked for processing each file that is found.
        Must take a single argument - the filepath of the file.
    suffix : str, optional
        A suffix used to denote the existance and sucessful creation of
        a large file. If not `None`, `suffix` is appended to all `pattern`s
        to form the actual file patterns used when monitoring for new files.
        If not provided the event handler enters a loop to continually check
        until the file size is not longer changing, before processing.
    task_queue : TaskQueue
        The queue used to manage processing tasks in threads. If `None` then
        a TaskQueue with one thread will be created.
    """

    def __init__(self, pattern, func, suffix=None, task_queue=None):
        logger.info(
            f"Starting RawDataTransferEventHandler with {pattern} patterns and {suffix} suffix"
        )

        self.pattern = pattern
        self.func = func
        self.suffix = suffix
        if self.suffix is not None:
            self.patterns_suffix = [f"*/{p}{self.suffix}" for p in self.pattern]
        else:
            self.patterns_suffix = [f"*/{p}" for p in self.pattern]
        self.task_queue = task_queue or TaskQueue(1)

        super().__init__(
            patterns=self.patterns_suffix, ignore_directories=True,
        )

    def on_created(self, event):
        logger.info(f"File {event.src_path} was created")
        if self.suffix is None:
            # File creation signal could be sent before transfer is complete
            file_size = -1
            new_file_size = os.path.getsize(event.src_path)
            while file_size != new_file_size:
                file_size = new_file_size
                time.sleep(0.05)
            logger.info(f"File {event.src_path} transfer appears to be complete")
        self.process(event.src_path)

    def process(self, filepath):
        # Obtain the filepath of the actual file of interest, in case using a suffix
        filepath = filepath.rstrip(self.suffix or "")
        logger.info(f"Adding processing of {filepath} to task queue")
        self.task_queue.add_task(
            self.func, filepath,
        )


class Watcher:
    """
    Monitors a directory for new files and initiates an event handler.

    Encapsulates some `watchdog` boilerplate and uses a TaskQueue to
    handle the events in a multi-threaded manner. As well as the
    EventHandler adding tasks to the queue based on filesystem events
    such as created files, the Watcher will also schedule other tasks
    such as checking external resources via a canary and clean-up.

    Parameters
    ----------
    directory : str
        The directory to watch for new files.
    event_handler : FileSystemEventHandler
        The event handler to use for processing new files.
    canary : callable, optional
        A function to be called on an interval that can raise
        errors, which will pause the processing queue until it next
        passes without error. Should take no arguments.
    canary_interval : int
        The interval, in seconds, to run `canary` on. Accuracy
        of this being enforced is limited by SLEEP_INTERVAL.
    overwrite_unpacked : callable, optional
        A function called on an interval that will replace unpacked
        original source files with their packed versions after a
        delay. Should take no arguments.
    overwrite_unpacked_interval : int
        The interval, in seconds, to run `overwrite_unpacked` on.
        Accuracy of this being enforced is limited by SLEEP_INTERVAL.
    slack_webhook_url : str, optional
        A Slack webhook url used to post notifications about any
        exceptions encountered.

    Example
    -------
    >>> event_handler = RawDataTransferEventHandler(pattern=("*.fits",))
    >>> watcher = Watcher("/path/to/dir", event_handler)
    >>> watcher.run()
    """

    def __init__(
        self,
        directory,
        event_handler,
        canary=None,
        canary_interval=15,
        overwrite_unpacked=None,
        overwrite_unpacked_interval=300,
        slack_webhook_url=None,
    ):
        logger.info(f"Starting Watcher with directory {directory}")
        self.directory = directory
        self.event_handler = event_handler
        self.task_queue = self.event_handler.task_queue
        self.canary = canary
        self.canary_interval = canary_interval
        self.overwrite_unpacked = overwrite_unpacked
        self.overwrite_unpacked_interval = overwrite_unpacked_interval
        self.slack_webhook_url = slack_webhook_url

        self._canary_success = True
        self._canary_status_time = time.time()

        self.__event_observer = PollingObserver()

    @property
    def canary_status_duration(self):
        return humanize.naturaltime(time.time() - self._canary_status_time)

    @property
    def canary_success(self):
        return self._canary_success

    @canary_success.setter
    def canary_success(self, val):
        if val == self._canary_success:
            return
        else:
            self._canary_status_time = time.time()
            self._canary_success = val

    def run(self):
        self.__start()
        self.run_canary()
        try:
            canary_time = time.time()
            overwrite_unpacked_time = canary_time
            while True:
                now_time = time.time()
                if now_time - canary_time > self.canary_interval:
                    self.run_canary()
                    canary_time = now_time
                if now_time - overwrite_unpacked_time > self.overwrite_unpacked_interval:
                    self.run_overwrite_unpacked()
                    overwrite_unpacked_time = now_time
                time.sleep(SLEEP_INTERVAL)
        except KeyboardInterrupt:
            pass
        finally:
            self.__stop()

    def __start(self):
        logger.info(
            f"Watching {self.directory} for new files matching {self.event_handler.patterns_suffix}"
        )
        self.__event_observer.schedule(self.event_handler, self.directory, recursive=True)
        self.__event_observer.start()

    def __stop(self):
        logger.info(
            f"Stopping watching {self.directory} for new files matching {self.event_handler.patterns_suffix}"
        )
        self.__event_observer.stop()
        self.__event_observer.join()

    def run_canary(self):
        """Start a canary thread to check external resources."""
        if self.canary is None:
            return
        logger.debug("Running canary")
        # noinspection PyBroadException
        try:
            self.canary()
        except Exception:  # as exc
            logger.exception("Canary raised exception")
            self.task_queue.pause()
            # Assume no access to outside world so no point trying to notify
            self.canary_success = False
        else:
            logger.debug("Canary passed successfully")
            self.task_queue.resume()
            if not self.canary_success:  # i.e. newly successful
                if self.slack_webhook_url:
                    utils.slack_notify_canary(self.slack_webhook_url, self.canary_status_duration)
            self.canary_success = True

    def run_overwrite_unpacked(self):
        """Start a thread to replace uncompressed files with compressed."""
        if self.overwrite_unpacked is None:
            return
        logger.info("Running overwrite_unpacked")
        self.overwrite_unpacked()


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
        logger.info("Not using a transfer database")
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
