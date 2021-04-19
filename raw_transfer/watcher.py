"""
raw_transfer - a package to handle transfer of raw data to a data centre

This module should be run as a service, or similar, to continuously
monitor for new files and initate their transfer.
"""

import logging
import os
import threading
import time
from queue import Queue
from typing import Optional

from watchdog.events import PatternMatchingEventHandler
from watchdog.observers.polling import PollingObserver

from raw_transfer import transfer, settings

fmt = "%(asctime)s - %(name)s - %(levelname)s - %(threadName)s - %(message)s"
logging.basicConfig(format=fmt, level=logging.INFO)

DB_CONN_INFO = dict(
    host=settings.db_host, port=settings.db_port, dbname=settings.db_name, user=settings.db_user,
)


def stringify_signature(task_fn, args, kwargs):
    task_str = getattr(task_fn, "__name__", "[unknown_callable]")
    args_str = ", ".join(map(str, args))
    kwargs_str = ", ".join(f"{name}={value}" for name, value in kwargs.items())
    return f"{task_str}({args_str}, {kwargs_str})"


class TaskQueue(Queue):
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
        self.num_workers = num_workers
        self.exception_callback = exception_callback

        self.start_workers()

    def add_task(self, task, *args, **kwargs):
        args = args or ()
        kwargs = kwargs or {}
        self.put((task, args, kwargs))

    def start_workers(self):
        for i in range(self.num_workers):
            self.spawn_thread()

    def spawn_thread(self):
        logging.info(f"Starting thread")
        t = threading.Thread(target=self.worker)
        t.daemon = True
        t.start()

    def worker(self):
        logging.info("Thread started")
        while True:
            task_fn, args, kwargs = self.get()
            logging.info(f"Calling {stringify_signature(task_fn, args, kwargs)}")
            # noinspection PyBroadException
            try:
                task_fn(*args, **kwargs)
            except Exception as exception:
                message = (
                    f"Got an exception while running {stringify_signature(task_fn, args, kwargs)}"
                )
                logging.exception(message)
                # TODO self.exception_callback(message, exception)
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
    suffix : str, optional
        A suffix used to denote the existance and sucessful creation of
        a large file. If not `None`, `suffix` is appended to all `pattern`s
        to form the actual file patterns used when monitoring for new files.
        If not provided the event handler enters a loop to continually check
        until the file size is not longer changing, before processing.
    queue : TaskQueue
        The queue used to manage processing tasks in threads. If `None` then
        a TaskQueue with one thread will be created.
    """

    def __init__(self, pattern, suffix=None, queue=None):
        self.pattern = pattern

        self.suffix = suffix
        if self.suffix is not None:
            self.patterns_suffix = [f"*/{p}{self.suffix}" for p in self.pattern]
        else:
            self.patterns_suffix = [f"*/{p}" for p in self.pattern]

        self.queue = queue or TaskQueue(1)

        super().__init__(
            patterns=self.patterns_suffix, ignore_directories=True,
        )

    def on_created(self, event):
        logging.info(f"File {event.src_path} was created")
        if self.suffix is None:
            # File creation signal could be sent before transfer is complete
            file_size = -1
            new_file_size = os.path.getsize(event.src_path)
            while file_size != new_file_size:
                file_size = new_file_size
                time.sleep(0.005)
            logging.info(f"File {event.src_path} transfer appears to be complete")
        self.process(event)

    def process(self, event):
        # Obtain the filepath of the actual file of interest, in case using a suffix
        filepath = event.src_path.rstrip(self.suffix or "")
        logging.info(f"Adding processing of {filepath} to task queue")
        self.queue.add_task(
            transfer.transfer_file,
            DB_CONN_INFO,
            filepath,
            destination_directory=settings.destination_raw_directory,
            header_card=settings.header_card,
            header_ext=settings.header_ext,
        )


class Watcher:
    """
    Monitors a directory for new files and initiates an event handler.

    Encapsulates some `watchdog` boilerplate and uses a TaskQueue to
    handle the events in a multi-threaded manner.

    Parameters
    ----------
    directory : str
        The directory to watch for new files.
    event_handler : FileSystemEventHandler
        The event handler to use for processing new files.

    Example
    -------
    >>> event_handler = RawDataTransferEventHandler(pattern=("*.fits",))
    >>> watcher = Watcher("/path/to/dir", e)
    >>> watcher.run()
    """

    def __init__(self, directory, event_handler):
        self.directory = directory
        self.event_handler = event_handler
        self.__event_observer = PollingObserver()

    def run(self):
        self.__start()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
        finally:
            self.__stop()

    def __start(self):
        logging.info(
            f"Watching {self.directory} for new files matching {self.event_handler.patterns_suffix}"
        )
        self.__event_observer.schedule(self.event_handler, self.directory, recursive=True)
        self.__event_observer.start()

    def __stop(self):
        logging.info(
            f"Stopping watching {self.directory} for new files matching {self.event_handler.patterns_suffix}"
        )
        self.__event_observer.stop()
        self.__event_observer.join()


if __name__ == "__main__":
    q = TaskQueue(num_workers=settings.workers)
    e = RawDataTransferEventHandler(
        pattern=settings.raw_file_pattern, suffix=settings.raw_file_suffix, queue=q
    )
    w = Watcher(directory=settings.source_raw_directory, event_handler=e)
    # Starts an infinite loop to monitor the directory
    w.run()
