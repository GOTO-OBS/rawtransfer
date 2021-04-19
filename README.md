# GOTO raw transfer

Scripts to be installed at each site and run on a cron-tab schedule to transfer raw telescope data to the data centre.


## Installation

TBW

## Requirements

Alongside python requirements (`requirements.txt`), the following binaries must
be available in the respective `PATH`s of the local and destination machines.

*(Versions of the binaries are given for those used in development, practically 
they most likely have quite some freedom so long as the main behaviour is unchanged.)*

### On the local machine

`cfitsio == 3.370`

`fpack == 1.7.0`

`fitsverify == 4.16`


### On the destination machine

`sha1sum == 8.31`

## Database

A database is used as the central truth of all transfers that occur. The connection settings
should be given in the `.env` file. The programme was written with `postgresql` in 
mind but can be adapted trivially as needed.

The database must have a table `transfer` in the public schema, defined as follows (or
equivalently for whatever database flavour is being used):

```
create table transfer(
sha1_hash varchar(40) primary key,                            -- sha1sum of raw data file
file_created_at timestamp without time zone,                  -- UTC time that original file was created
file_transferred_at timestamp without time zone,              -- UTC time that file transfer completed
filepath text,                                                -- filepath to raw data file
tel smallint,                                                 -- tel number of raw data scraped from filename
run int,                                                      -- run number of raw data scraped from filename
ut smallint,                                                  -- ut number of raw data scraped from filename
created_at timestamp without time zone default now() not null -- UTC time that database record was created
);
create index on transfer (file_transferred_at);               -- Not necessary, but wise for later querying
```