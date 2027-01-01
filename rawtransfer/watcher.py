import json
import logging
import random
import os
import queue
import threading
import time
from collections import OrderedDict
from typing import Optional, Callable, Sequence

import humanize as humanize
from watchdog.events import PatternMatchingEventHandler, FileMovedEvent, FileCreatedEvent
from watchdog.observers import Observer
from watchdog.utils.patterns import match_any_paths

from rawtransfer import utils

logger = logging.getLogger(__name__)

SLEEP_INTERVAL = 1


class TaskQueue(queue.Queue):
    """
    A little class to hold workers and pass them threaded tasks with specific arguments.

    Based on
    https://medium.com/@shashwat_ds/a-tiny-multi-threaded-job-queue-in-30-lines-of-python-a344c3f3f7f0
    with additional functionality to pause and resume the queue, and retry tasks based
    on expected exceptions.

    Parameters
    ----------
    num_workers : int
        Number of threaded workers to use for processing the queue
    pause_on : tuple, optional
        A tuple of exception types that, if raised during a task's running
        will pause the queue and cause that task to be re-added to the queue.
        It is the reponsibility of the actor invoking TaskQueue to resume the
        queue once the issue is resolved.
    retry_on : tuple, optional
        A tuple of exception types that, if raised during a task's running
        will cause the task to be re-added to the queue immediately.
    exception_callback : callable, optional
        Callable to be invoked when an unexpected exception is raised during
        the running of a task (i.e. an exception that is not in `retry_on`).
        Should have the following call signature:
        `exception_callback(message, exception)`.
    exception_callback_on_retry : bool
        Whether to call `exception_callback` whenever a `retry_on` exception
        is captured.
    """

    def __init__(
        self,
        num_workers: int,
        pause_on: Optional[tuple] = None,
        retry_on: Optional[tuple] = None,
        exception_callback: Optional[callable] = None,
        exception_callback_on_retry: bool = True,
    ):
        super().__init__()
        logger.info(f"Starting TaskQueue with {num_workers} workers")
        self.num_workers = num_workers
        self.retry_on = pause_on
        self.retry_on_immediate = retry_on
        self.exception_callback = exception_callback
        self.exception_callback_on_retry = exception_callback_on_retry

        self._is_paused = False

        self.start_workers()

    def _init(self, maxsize):
        """Keep pending tasks unique and in insertion order."""
        self.queue = OrderedDict()

    def _put(self, item):
        if item in self.queue:
            # Queue.put increments this after _put, even for a duplicate.
            self.unfinished_tasks -= 1
        else:
            self.queue[item] = None

    def _get(self):
        return self.queue.popitem(last=False)[0]

    def start_workers(self):
        for i in range(self.num_workers):
            self.spawn_thread()

    def spawn_thread(self):
        logger.info("Starting thread")
        t = threading.Thread(target=self.worker)
        t.daemon = True
        t.start()

    def pause(self):
        if not self._is_paused:
            self._is_paused = True
            logger.info("Paused task queue")
        else:
            logger.debug("Task queue already paused")

    def resume(self):
        if self._is_paused:
            self._is_paused = False
            logger.info("Resumed task queue")
        else:
            logger.debug("Task queue already running")

    def wait_for_resume(self):
        while self._is_paused:
            time.sleep(SLEEP_INTERVAL)

    def add_task(self, task, *args, **kwargs):
        args = args or ()
        kwargs = kwargs or {}
        self.put((task, args, json.dumps(kwargs)))

    def run_task(self, task_func, args, kwargs):
        str_signature = utils.stringify_signature(task_func, args, kwargs)
        logger.info(f"Running task {str_signature}")
        # noinspection PyBroadException
        try:
            task_func(*args, **kwargs)
        except self.retry_on as exception:
            logger.info(f"Got an expected exception {type(exception)} from task")
            logger.debug("", exc_info=True)
            logger.info("Ensuring task queue is paused")
            self.pause()
            time.sleep(SLEEP_INTERVAL + 0.1)  # Give other threads a chance to see the pause
            logger.info("Re-adding task to queue")
            self.add_task(task_func, *args, **kwargs)
        except self.retry_on_immediate as exception:
            message = f"Got an exception {type(exception)} from task - re-adding to queue"
            logger.info(message)
            logger.debug("", exc_info=True)
            if self.exception_callback is not None and self.exception_callback_on_retry:
                self.exception_callback(message, exception)
            self.add_task(task_func, *args, **kwargs)
        except Exception as exception:
            message = f"Got an unexpected exception while running {str_signature}"
            logger.exception(message)
            if self.exception_callback is not None:
                self.exception_callback(message, exception)
        finally:
            self.task_done()

    def worker(self):
        logger.info("Thread started")
        while True:
            # Always sleep for an interval to minimise cpu usage and jitter the
            # sleep interval to avoid pile-up
            time.sleep(SLEEP_INTERVAL * random.uniform(0.9, 1.1))
            self.wait_for_resume()
            try:
                # Purposefully timeout immediately so that we have a chance to return
                # to the start of the while-loop, and thus check if the queue has been
                # paused. This minimises runnning tasks while the queue is paused.
                task_func, args, kwargs = self.get(timeout=0)
            except queue.Empty:
                continue
            # Convert the kwargs back from a str to dict (see self.add_task())
            self.run_task(task_func, args, json.loads(kwargs))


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
    patience : float, optional
        If a created file's size is unchanged after this many seconds, it is
        assumed that the file has finished being written.
    task_queue : TaskQueue
        The queue used to manage processing tasks in threads. If `None` then
        a TaskQueue with one thread will be created.
    """

    def __init__(
        self,
        patterns: Sequence[str],
        func: Callable,
        patience: float = 0.02,
        task_queue: TaskQueue = None,
    ):
        logger.info(f"Starting RawDataTransferEventHandler with patterns '{patterns}'")
        self.patience = patience
        self.func = func
        self.task_queue = task_queue or TaskQueue(1)

        super().__init__(
            patterns=patterns,
            ignore_directories=True,
        )

    def on_moved(self, event: FileMovedEvent):
        """Called whenever a file is moved to or from a matching pattern"""
        # Move operations are also made by the overwrite_unpacked operation - here we
        # ignore them
        if event.src_path.endswith(".fz"):
            return
        # Only files moved *to* a matching pattern should be processed
        if match_any_paths(
            [event.dest_path],
            included_patterns=self.patterns,
            excluded_patterns=self.ignore_patterns,
            case_sensitive=self.case_sensitive,
        ):
            logger.info(f"File {event.src_path} was moved to {event.dest_path}")
            self.process(event.dest_path)

    def on_created(self, event: FileCreatedEvent):
        """Called whenever a file matching the pattern is created"""
        logger.info(f"File {event.src_path} was created")
        if self.patience:
            # File creation signal could be sent before transfer is complete
            file_size = -1
            while file_size != os.path.getsize(event.src_path):
                file_size = os.path.getsize(event.src_path)
                time.sleep(self.patience)
            logger.info(f"File {event.src_path} writing appears to be complete")
        self.process(event.src_path)

    def process(self, filepath):
        logger.info(f"Adding processing of {filepath} to task queue")
        self.task_queue.add_task(
            self.func,
            filepath,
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
    backfill : callable, optional
        A function to be called on an interval that will return a list
        of filepaths that do not exist in the transfer database and
        which require processing. Should take no arguments.
    backfill_interval : int
        The interval, in seconds, to run `backfill` on. Accuracy
        of this being enforced is limited by SLEEP_INTERVAL.

    slack_webhook_url : str, optional
        A Slack webhook url used to post notifications about any
        exceptions encountered.

    Example
    -------
    >>> event_handler = RawDataTransferEventHandler(patterns=["*.fits",])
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
        overwrite_unpacked_interval=600,
        backfill=None,
        backfill_interval=1200,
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
        self.backfill = backfill
        self.backfill_interval = backfill_interval
        self.slack_webhook_url = slack_webhook_url

        self._canary_success = True
        self._canary_exception = None
        self._canary_status_time = time.time()

        self.__event_observer = Observer()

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

    @property
    def canary_exception(self):
        return self._canary_exception

    @canary_exception.setter
    def canary_exception(self, val):
        if val is None:
            self._canary_exception = None
        # Only update canary exception once per failure-block
        elif self._canary_exception is None:
            self._canary_exception = val

    def run(self):
        self.__start()
        self.run_canary()
        try:
            canary_time = overwrite_unpacked_time = backfill_time = time.time()
            while True:
                now_time = time.time()
                if now_time - canary_time > self.canary_interval:
                    self.run_canary()
                    canary_time = now_time
                if now_time - overwrite_unpacked_time > self.overwrite_unpacked_interval:
                    self.run_overwrite_unpacked()
                    overwrite_unpacked_time = now_time
                if now_time - backfill_time > self.backfill_interval:
                    self.run_backfill()
                    backfill_time = now_time
                time.sleep(SLEEP_INTERVAL)
        except KeyboardInterrupt:
            pass
        finally:
            self.__stop()

    def __start(self):
        logger.info(
            f"Watching {self.directory} for new files matching {self.event_handler.patterns}"
        )
        self.__event_observer.schedule(self.event_handler, self.directory, recursive=True)
        self.__event_observer.start()

    def __stop(self):
        logger.info(
            f"Stopping watching {self.directory} for new files matching {self.event_handler.patterns}"
        )
        self.__event_observer.stop()
        self.__event_observer.join()

    def run_canary(self):
        """Call the canary function to check external resources."""
        if self.canary is None:
            return
        logger.debug("Running canary")
        # Canary function must fail twice in a row to avoid stopping the queue for transient glitches
        # noinspection PyBroadException
        try:
            self.canary()
        except Exception:
            logger.exception("Canary raised exception, double-checking")
            time.sleep(0.25)  # A little wait, just to allow things to straighten out
            try:
                self.canary()
            except Exception as e:
                logger.exception("Canary raised exception again, pausing queue")
                self.task_queue.pause()
                # Assume no access to outside world so no point trying to notify
                self.canary_success = False
                self.canary_exception = e
                return

        logger.debug("Canary passed successfully")
        logger.debug("Ensuring task queue is running")
        self.task_queue.resume()
        if not self.canary_success:  # i.e. newly successful
            if self.slack_webhook_url:
                utils.slack_notify_canary(
                    self.slack_webhook_url, self.canary_status_duration, self.canary_exception
                )
        self.canary_success = True
        self.canary_exception = None

    def run_overwrite_unpacked(self):
        """Call the function to replace uncompressed files with compressed."""
        if self.overwrite_unpacked is None:
            return
        logger.info("Running overwrite_unpacked function")
        self.overwrite_unpacked()
        logger.info("Finished overwrite_unpacked function")

    def run_backfill(self):
        """Process any missing transfers."""
        if self.backfill is None:
            return
        if not self.canary_success:
            logger.debug("Skipping backfill since canary is failing")
            return
        logger.info("Running backfill function")
        # noinspection PyBroadException
        try:
            not_transferred_filepaths = self.backfill()
        except Exception:
            logger.exception("Skipping backfill due to raised exception")
        else:
            for not_transferred_filepath in not_transferred_filepaths:
                self.event_handler.process(not_transferred_filepath)
        logger.info("Finished backfill function")
