import logging
import os
import queue
import threading
import time
from typing import Optional

import humanize as humanize
from watchdog.events import PatternMatchingEventHandler
from watchdog.observers.polling import PollingObserver

from rawtransfer import utils
from rawtransfer.utils import TransferError

logger = logging.getLogger(__name__)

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
                if self.exception_callback is not None:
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
