# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.7.0]
 - Change destination directory structure to `YYYY/MM/DD` instead of `YYYY-MM-DD`

## [0.6.5] - 2023-07
 - Removed the 12-hour timedelta when calculating the YYYY-MM-DD destination directory 
   structure.   

## [0.6.4] - 2023-06
 - Fix another bug in `--backfill-only` mode when an immediate exception was raised.

## [0.6.3] - 2023-06
 - Fix bug in `--backfill-only` mode when an exception was raised.

## [0.6.2] - 2023-06
 - The task queue is no longer permitted to pause during `--backfill-only`. This is a gotcha
   and has been added to the readme.

## [0.6.1] - 2023-06
 - Code-linting and corrections to README

## [0.6.0] - 2023-06
 - Fix potential bug when removing `"*.copied"` files after a transfer
 - Parameterise meta data extraction from filenames as a configurable regex argument
 - Allow the table name to use in the database to be specified as a command line argument
 - Some improvement in type-hinting completion
 - If a transfer fails to create the remote directories, an unexpected RemotePermissionError
   is now raised, which will cause it to not be retried (and raise a Slack notification 
   if configured)
 - Minimum Python version is now 3.7

## [0.5.2] - 2023-05
 - The workers now forcfully sleep each iteration to avoid CPU hogging - this issue
   arose due to the changes in 0.5.1. The position of this sleep maintains the 
   improvement 0.5.1 brought.

## [0.5.1] - 2023-04
 - Set `timeout` to zero when trying to get a task from the queue and delay reinsertion
   of tasks after an exception by `SLEEP_INTERVAL`. This alleviates threads picking up 
   tasks when the queue has been paused too often.

## [0.5.0] - 2023-02
 - Require the canary function to fail twice in succession before sending an alert and
   pausing the task queue.

## [0.4.1] - 2022-10
 - Added nature of exception to canary notification of revival
 - Improved clarity of logging

## [0.4.0] - 2022-07
 - The call to `fpack` will now use the `-C` argument to not update checksums in the
   headers. Previously this would cause a different sha1sum for the file if it ended up
   in the queue more than once (e.g. overlapping backfill) since the timestamp were changing. 
   Because of this, it was possible to ransfer the same file multiple times.
 - Additionally, the `fpack` argument `-qt 4` is given o enforce repeatable random seeds in
   the case of floating point data being transferred.
 - Exposed recency windows for both backfilling and overwrite operations so that they can be 
   passed as arguments

## [0.3.4] - 2022-06
 - Canary function will not use ssh ControlMaster options ever since this can cause delays
   in determining the status of the connection to the same length as ControlPersist (curently 
   5min), instead of ConnectTimeout (5 sec).

## [0.3.3] - 2022-05
 - Will now automatically reinsert any copy timeout tasks immdiately back into the queue

## [0.3.2] - 2022-05
 - Fix bug where `--backfill-only` would not wait for tasks to finish before exiting.

## [0.3.1] - 2022-05
 - Service will now first ensure `find`, `fitscheck` and `fpack` binaries are available 
   on the PATH

## [0.3.0] - 2022-05
 - Added option to perform single backfilling operation via `--backfill-only` argument
 - Added `--backfill-hours` argument to control length of any backfilling operation

## [0.2.2] - 2021-05
 - Changelog added!
 - Bug fix: Backfill will now actually skip when canary is failing
 - Bug fix: Wrapped backfill call inside try/except to allow it to be skipped instead 
   of killing the service  
 - Minor: Corrected usage of logging handlers to stop duplicate entries