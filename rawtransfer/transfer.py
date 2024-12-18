import hashlib
import logging
import os
import re
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Union, Optional

import psycopg2
from astropy.io import fits
from psycopg2 import sql

from rawtransfer.database import db_curs, with_db_conn
from rawtransfer.utils import (
    subprocess_run,
    split_destination_host,
    ensure_host_reachable,
    FITSFileError,
    TransferError,
    RemotePermissionError,
    DatabaseError,
    ssh_command,
)

logger = logging.getLogger(__name__)


def get_mtime_as_datetime(filepath):
    """Ronseal."""
    mtime = os.path.getmtime(filepath)
    return datetime.utcfromtimestamp(mtime)


def sha1sum(filepath, blocksize=65536 * 10):
    """Reproduce sha1sum unix command."""
    _hash = hashlib.sha1()
    with open(filepath, "rb") as f:
        for block in iter(lambda: f.read(blocksize), b""):
            _hash.update(block)
    sha1hash = _hash.hexdigest()
    logger.debug(f"{filepath} sha1_hash = {sha1hash}")
    return sha1hash


def verify_and_pack_fits(filepath):
    """
    Check fits file integrity and compress.

    Returns
    -------
    filepath_packed : str
        Newly-packed fits filepath.
    """
    filepath_packed = f"{filepath}.fz"
    # Remove any potentially left-over existing packed file
    cleanup_file(False, filepath_packed)

    for executable, action in (
        [["fitscheck", "-i"], "verifying"],
        [["fpack", "-C", "-qt", "4"], "packing"],
    ):
        logger.info(f"{action.capitalize()} fits file {filepath}")
        retcode = subprocess_run([*executable, filepath])
        if retcode:
            filepath_fail = f"{filepath}.fail"
            logger.info(f"Moving {filepath} to {filepath_fail}")
            shutil.move(filepath, filepath_fail)
            raise FITSFileError(f"FITS {action} failed for {filepath}")

    # Maintain the same atime, mtime, permission etc. on the compressed file
    shutil.copystat(filepath, filepath_packed)
    logger.debug(f"{filepath} packed to {filepath_packed}")
    return filepath_packed


def ensure_transfer_not_exists(
    db_conn: psycopg2.extensions.connection, db_table: str, sha1hash: str
):
    """Try insert the hash into database which will raise error if it already exists."""
    query = sql.SQL("insert into {db_table} (sha1_hash) values (%s)").format(
        db_table=sql.Identifier(db_table)
    )
    params = (sha1hash,)
    try:
        with db_curs(db_conn) as cursor:
            query_as_str = "  ".join(str(cursor.mogrify(query, params)).split())
            logger.debug(f"Running SQL query: {query_as_str}")
            cursor.execute(query, params)
    except psycopg2.IntegrityError:
        logger.error(f"Existing transfer found in database for sha1 hash '{sha1hash}'")
        raise DatabaseError("Found an existing transfer database entry")
    else:
        logger.debug(f"Inserted row for transfer with sha1 hash '{sha1hash}'")


def setup_destination(
    source_filepath, destination_host, destination_directory, header_card, ssh_controlmaster=True
):
    """
    Return the full filepath destination and create directories as needed.

    Data are transferred following a YYYY/MM/DD sub-directory structure
    at the destination. The value of `header card` is used to assign files
    locations within this structure.
    """
    filename = os.path.basename(source_filepath)
    ext = 0
    while True:
        try:
            logger.debug(f"Reading header from extension {ext}")
            file_header = fits.getheader(source_filepath, ext)
            file_header_card = None
        except IndexError:
            logger.exception(f"Could not find '{header_card}' in any header")
            raise
        try:
            file_header_card = file_header[header_card]
        except KeyError:
            ext += 1
            continue  # Check the next ext if it isn't found in this one
        break

    file_date = datetime.strptime(file_header_card, "%Y-%m-%dT%H:%M:%S.%f")

    logger.debug(f"Set source file date as {file_date}")
    destination_directory_full = os.path.join(
        destination_directory,
        file_date.strftime("%Y"),
        file_date.strftime("%m"),
        file_date.strftime("%d"),
    )
    logger.debug(f"Set full destination directory as {destination_directory_full}")

    if destination_host:
        logger.debug(f"Making remote directories for {destination_directory_full}")
        retcode = subprocess_run(
            ssh_command(ssh_controlmaster)
            + [destination_host, "mkdir", "-p", destination_directory_full]
        )
        if retcode:
            raise RemotePermissionError(
                f"Failed to make remote directories {destination_directory_full} "
                f"on host {destination_host}"
            )
    else:
        logger.debug(f"Making local directories for {destination_directory_full}")
        os.makedirs(destination_directory_full, exist_ok=True)

    return os.path.join(destination_directory_full, filename)


def get_regex_group_dict(filename: str, regex: str = None) -> dict:
    """Return a dictionary of matched regex groups in a filename"""
    match = re.search(regex, filename)
    if not match:
        # This should never happen as the filename is checked before this function is called
        raise TransferError(f"Could not parse filename {filename} with regex {regex}")

    # Find the names of the capture groups in the regex
    group_dict = match.groupdict()
    # For now, we only support integer values matched in the regex
    try:
        group_dict = {k: int(v) for k, v in sorted(group_dict.items())}
    except ValueError:
        raise TransferError(
            f"Could not extract origin values from filename {filename}" f" using regex {regex}"
        )
    # Convert dictionary to nice string for logging
    origin_values_str = ", ".join([f"{k}={v}" for k, v in group_dict.items()])
    logger.debug(f"Found {origin_values_str} for {filename} ")
    return group_dict


def cleanup_file(host, filepath, ssh_controlmaster=True):
    """Remove a (perhaps non-existant) file, locally or over ssh."""
    logger.debug("Attempting clean up of any existing file")
    ssh_cmd = ssh_command(ssh_controlmaster)
    if host:
        file_not_exists = subprocess.call(ssh_cmd + [host, f"[[ -f {filepath} ]]"])
        if not file_not_exists:  # double the fun
            logger.info(f"Cleaning up file {filepath} on host {host}")
            for ssh_args in (
                ssh_cmd + [host, "chmod", "+w", filepath],
                ssh_cmd + [host, "rm", filepath],
            ):
                retcode = subprocess_run(ssh_args)
                if retcode:
                    raise TransferError(f"Failed to clean up file {filepath} on host {host}")
    else:
        try:
            os.chmod(filepath, 0o664)
            os.remove(filepath)
        except FileNotFoundError:
            pass


def copy_file(source, destination_host, destination_filepath, copy_timeout):
    """Perform an `scp` copy of a file and attempt to clean up on failure."""

    if destination_host:
        destination = ":".join([destination_host, destination_filepath])
    else:
        destination = destination_filepath

    # The database has already been checked for existing transfers so any
    # file existing at the destination can be safely cleaned up as it does
    # not represent a successful transfer.
    cleanup_file(destination_host, destination_filepath)

    logger.info(f"Copying {source} to {destination}")
    retcode = subprocess_run(["scp", "-p", source, destination], timeout=copy_timeout)
    if retcode:
        cleanup_file(destination_host, destination_filepath)
        raise TransferError(f"Failed to scp {source} to {destination}")
    file_transferred_at = datetime.utcnow()

    return file_transferred_at


def write_to_database(
    db_conn: psycopg2.extensions.connection,
    db_table: str,
    sha1hash: str,
    source_filepath: str,
    file_created_at: datetime,
    file_transferred_at: datetime,
    filepath_destination: str,
    extra_db_data: Optional[dict] = None,
):
    """Updates the empty database row with all column entries"""
    extra_db_keys, extra_db_values = extra_db_data.keys(), tuple(extra_db_data.values())
    extra_db_info_sql = sql.SQL(", ").join([sql.SQL(f"{k} = %s") for k in extra_db_keys])
    query = sql.SQL(
        """
        update {db_table}
        set
        source_filepath = %s,
        file_created_at = %s,
        file_transferred_at = %s,
        filepath = %s,
        {extra_db_info_sql}
        where sha1_hash = %s
        returning filepath
        """
    ).format(db_table=sql.Identifier(db_table), extra_db_info_sql=extra_db_info_sql)
    params = (
        (
            source_filepath,
            file_created_at,
            file_transferred_at,
            filepath_destination,
        )
        + extra_db_values
        + (sha1hash,)
    )
    with db_curs(db_conn) as cursor:
        query_as_str = "  ".join(str(cursor.mogrify(query, params)).split())
        logger.debug(f"Running SQL query: {query_as_str}")
        cursor.execute(query, params)
        fetched = cursor.fetchone()
    if fetched:
        logger.info(f"Updated {sha1hash} as file {fetched[0]} in database")
    else:
        logger.error(f"SQL query did not return a value as expected: {query_as_str}")
        raise DatabaseError("No data returned after attempted update")


@with_db_conn()
def transfer_file(
    source_filepath: str,
    destination: str,
    header_card: str,
    copy_timeout: int,
    metadata_regex: str = None,
    db_conn: Union[psycopg2.extensions.connection, dict] = None,
    db_table: str = None,
    ssh_controlmaster: bool = True,
) -> None:
    """
    Transfer a file to a destination and populates a database record.

    Parameters
    ----------
    source_filepath : str
        Filepath of file to transfer. This must be locally accessible.
    destination : str
        Destination directory of transfer. Can be an scp-like destination,
        e.g. `user@host:/path/to/destination`. The presence of ":" is used to
        indicate the destination is remote - ensure no other ":" characters
        are in the path, for example. `source` will be transferred into a
        sub-directory `/path/to/destination/YYYY/MM/DD` based on the datetime
        stamp of the header card specified by `header_card`.
    header_card : str
        Name of the header card containing the datetime to use to organise
        `source` into a sub-directory. FITS extensions will be read in
        ascending order until this card is found.
    copy_timeout : int
        Time, in seconds, to allow for scp file copying to take place, if
        exceeded an error is raised.
    metadata_regex : str, optional
        Regex to use to extract metadata from the filename.
    db_conn : psycopg2.extensions.connection or dict, optional
        The raw transfer database connection or a dictionary of database
        connection information to create one from. The @with_db_conn will
        generate the connection (if needed) and close it at the end. If
        `None`, no database actions are performed.
    db_table : str, optional
        Name of the database table to use. Requires `db_conn` to be set.
    ssh_controlmaster : boolean
        Whether to multiplex a connection for use by short remote operations.

    Returns
    -------
    None

    Raises
    ------
    FITSFileError
        Raised when there is a problem verifying or packing the fits file.
    TransferError
        Raised when there is an issue with the connection to the destination,
        if an existing transfer matching the hash of the file is found, or if
        any ssh commands raise unexpected return codes.
    """
    logger.info(f"Processing {source_filepath} for transfer")

    # Determine if we have a remote destination - this dictates the
    # behaviour of various filesystem operations
    destination_host, destination_directory = split_destination_host(destination)
    if destination_host:
        ensure_host_reachable(destination_host, ssh_controlmaster)

    # Source files are be checked for being valid, and compressed.
    source_filepath_packed = verify_and_pack_fits(source_filepath)

    if db_conn is not None:
        # sha1 hashes are the unique signature of a file in the database -
        # ensure here no existing transfer matches the source file's hash
        # (i.e. to prevent duplicating)
        sha1hash = sha1sum(source_filepath_packed)
        ensure_transfer_not_exists(db_conn, db_table, sha1hash)
    else:
        sha1hash = None  # this is not needed without a database
        logger.debug("Skipping checking database for existing transfer")

    # Determine the full filepath on the destination file system.
    # source_filepath (not source_filepath_packed) is passed here as we
    # do not want the packed extension adding to the destination file
    destination_filepath = setup_destination(
        source_filepath, destination_host, destination_directory, header_card, ssh_controlmaster
    )

    # Perform the actual copy of the (packed) source file to the destination
    # This should not leave any lingering partial files - either the
    # copy is successful or it fails and cleans up
    file_transferred_at = copy_file(
        source_filepath_packed, destination_host, destination_filepath, copy_timeout
    )

    if db_conn is not None:
        # Determine some relevant values to be stored in the database.
        file_created_at = get_mtime_as_datetime(source_filepath)
        extra_db_data = get_regex_group_dict(os.path.basename(source_filepath), metadata_regex)
        write_to_database(
            db_conn,
            db_table,
            sha1hash,
            source_filepath,
            file_created_at,
            file_transferred_at,
            destination_filepath,
            extra_db_data,
        )
    else:
        logger.debug("Skipping insertion of transfer into database")
    source_filepath_copied = f"{source_filepath}.copied"
    logger.info(f"Touching {source_filepath_copied} to signify transfer complete")
    Path(source_filepath_copied).touch()
