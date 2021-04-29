# Raw transfer

Service to transfer raw telescope data from a local filesystem to a remote data centre.


## Installation

Install and setup a python (3.6+) virtual environment at your favourite place:

    ```bash
    python -m venv .venv
    source .venv/bin/activate
    pip install --upgrade pip
    ```

Clone the repo and install requirements:

    ```bash
    git clone https://github.com/GOTO-OBS/rawtransfer
    cd rawtransfer 
    pip install .
    ```

This will create the `raw-transfer` console script accessible when your `.venv` is active.
It can be run directly but is better suited as a service. To get help on all possible 
arguments run `raw-transfer -h`.

### Set up systemd service

Create the file `/etc/systemd/system/rawtransfer.service` with the below contents.
You will need to replace the placeholder entries given in `{}`.
:

```
[Unit]
Description=Raw data transfer
After=network.target postgresql.service
Wants=postgresql.service

[Service]
User={user}
Environment=PYTHONUNBUFFERED=1
Type=simple
ExecStart=/bin/bash -ac '. {/path/to/}.venv/bin/activate && raw-transfer {arguments}'
Restart=always
RestartSec=5s

[Install]
WantedBy=multi-user.target
```

As an example:

```
[Unit]
Description=Raw data transfer
After=network.target postgresql.service
Wants=postgresql.service

[Service]
User=goto
Environment=PYTHONUNBUFFERED=1
Type=simple
ExecStart=/home/goto/rawtransfer/.venv/bin/raw-transfer /data/images_dev goto@gotohead:/export/gotodata2/raw \
                 --pattern "t*_r*_ut*.fits" \
                 --suffix .done \
                 --header-card DATE-OBS
                 --db-host gotohead \
                 --db-user goto \
                 --db-name raw \
                 --db-port 5432 \
                 --workers 8 \
                 --ssh-controlmaster \
                 --canary-interval 15 \
                 --overwrite-unpacked-interval 600 \
                 --backfill-interval 1200 \
                 --logfile /var/log/rawtransfer/rawtransfer.log \
                 --slack-webhook-url "https://hooks.slack.com/services/super/secret" \
                 --verbose
Restart=always
RestartSec=5s

[Install]
WantedBy=multi-user.target
```

*(Note you may need to set up the logfile directory with correct permissions)*

Now enable and start the systemd service:

```bash
sudo systemctl enable rawtransfer
sudo systemctl start rawtransfer
```
  
Check things are running smoothly with:

```bash
sudo systemctl status rawtransfer
```

Follow the stream logging with:

```bash
sudo journalctl -fu rawtransfer
```

## Requirements

Alongside python requirements (`requirements.txt`), the following binaries must
be available on the local machine.

`find` (must be `GNU` and version `>=4.3.3`)

`fpack`

`fitscheck` (this is installed as part of `astropy` and so should be available anyway)

## Description

In plain-English the steps of the programme are given below, the example arguments from
the above example systemd service file are added in parentheses to highlight their purpose.

Once running (as a service or otherwise), `raw-transfer` performs the following actions:

* Sets up a task queue with multiple thread workers (`--workers 8`) to hold and perform the processing tasks. 
* Sets up a [watchdog](https://github.com/gorakhargosh/watchdog) observer to
  monitor the source directory (`/data/images`) for new files matching some glob-style pattern 
  (`--pattern "t*_r*_ut*.fits"`). Since there can be race conditions between the writing of the newly created 
  file and initiating transfer, there are two options:
  * If a file suffix is provided (`--suffix .done`) the observer is *actually* looking for files matching
    `[pattern][suffix]` (i.e. in the example case: `"t*_r*_ut*.fits.done"`), once such a file
    exists it assumes the file without this suffix is ready for processing. (Your raw data
    creation programme could `touch` this suffix'ed file once it has finished writing.)
  * The event handler, upon seeing a new file, will check the size of the file with small sleeps
    between. Once the file size is not increasing, it assumes writing is complete.
  The latter option has much more potential to backfire, as well as slowing the overall processing 
  due to checking each new file size sequentially. The former option, using the `--suffix/-s`
  argument, is therefore strongly encouraged.  
* A task to process the file and transfer it to a remote location (`goto@gotohead:/export/gotodata2/raw`)
  is passed to the task queue. Once a thread is available it will start processing the file
  * If the transfer relies on remote resources of a host (`goto@gotohead`) and/or database 
    (`--db-host goto` etc.), it will check these are available.
  * The file is checked for integrity and packed (compressed)
  * If a database is being used to store transfers, a sha1 hash for the packed file is calculated
    and inserted into the database. This effectively "locks" that hash
    and would prevent any concurrent processing of the file.
  * The remote sub-directories are created if needed, following a `YYYY-MM-DD` structure. The 
    location of a file within this structure is determined by the value of the datetime stamp in
    its header card (`--header-card DATE-OBS`) - 12 hours.
  * A `scp` call is made to transfer the source file to the remote destination.
  * If a database is being used to store transfers, the row matching the sha1 hash of the file
    is updated using some extra information from the filepath, as well as time stamps for the
    file creation and transfer.
* If the task fails due to the inability to access any remote resource (e.g. a link goes down
  to the host/database), then it is reinserted into the task queue, and the task queue is paused
  until the [Canary](#Canary) returns successfully.
* On an interval (`--backfill-interval 1200`) a back-filling function is called that will check for
  files in the source directory that have a modification time in the previous 12 hour window which
  do not have an entry in the transfer database (based on a search for matchin `source_filepath`
  entries). Any found to be missing will be added for processing. The use of this **requires** the
  use of a [database](#Database).
  

### Canary

On an interval (`--canary-interval 15`) a [canary](https://en.wikipedia.org/wiki/Sentinel_species) function
is called to check that remote resources are accessible. Upon failure it raises an exception that
triggers the pausing of the task queue until it next runs without exception.

### Database

A database is used as the central truth of all transfers that occur. Its presence is not required,
but it is **strongly** encouraged as it is used to verify successful transfers and prevent collisions
in processing. The database operations were written with PostgreSQL in mind, but given the simple
nature of the queries should work with other major (SQL) database flavours with little to no
amendments.

The database given by the connection arguments (`--db-host`,`--db-user`, `--db-name`, `--db-port`) 
must have a table `transfer` in the public schema. This table should be defined as follows 
(or equivalently for whatever database flavour is being used):

```
create table transfer(
sha1_hash varchar(40) primary key,                            -- sha1sum of raw data file
source_filepath text,                                         -- filepath to original raw data file
file_created_at timestamp without time zone,                  -- UTC time that original file was created
file_transferred_at timestamp without time zone,              -- UTC time that file transfer completed
filepath text,                                                -- filepath to transferred raw data file
tel smallint,                                                 -- tel number of raw data scraped from filename
run int,                                                      -- run number of raw data scraped from filename
ut smallint,                                                  -- ut number of raw data scraped from filename
created_at timestamp without time zone default now() not null -- UTC time that database record was created
);
create index on transfer (source_filepath);                   -- Not necessary, but wise
create index on transfer (file_transferred_at);               -- Not necessary, but wise
```