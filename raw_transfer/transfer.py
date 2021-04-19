import hashlib
import logging
import os
import re
import shutil
import subprocess
from datetime import datetime

import psycopg2 as psycopg2
from astropy.io import fits
from psycopg2 import sql

from raw_transfer.database import db_curs, with_db_conn

FILE_PATTERN = r"t(?P<tel>\d+)_r(?P<run>\d+)_ut(?P<ut>\d+).fits"


class FITSFileError(Exception):
    pass


class TransferError(Exception):
    pass


def ensure_remote_link(destination_directory, timeout=10):
    """Raise error if link cannot be made to remote"""
    # FIXME This if ":".... is very DRY througohut,
    # FIXME Need to split off remote and dest directory early in transfer_file
    # FIXME Then can pass around remote host as needed to functions
    # FIXME probably worth a little helper function to do subprocess calls and raise error as needed w/ logging etc.
    if ":" in destination_directory:
        host, filepath_remote = destination_directory.split(":")
        ssh_args = ["ssh", "-o", f"ConnectTimeout={timeout}", host, "exit"]
        logging.debug(f"Checking link is possible with call: {' '.join(ssh_args)}")
        r = subprocess.run(ssh_args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if r.returncode:
            logging.error(f"ssh call to check link returned code {r.returncode}")
            logging.error(r.stdout.decode())
            logging.info(r.stderr.decode())
            raise TransferError(f"Failed to make ssh connection to host {host}")
        logging.debug("Link connection established")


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
    logging.debug(f"{filepath} sha1_hash = {sha1hash}")
    return sha1hash


def verify_and_pack_fits(filepath):
    """
    Check fits file integrity and compress.

    Returns
    -------
    filepath_packed : str
        Newly-packed fits filepath.
    """
    # FIXME
    # for executable, action in (["fitsverify", "verifying"], ["fpack", "packing"]):
    for executable, action in (["fitscheck", "verifying"], ["fpack", "packing"]):
        logging.info(f"{action.capitalize()} fits file {filepath}")
        logging.debug(f"Making call: {[executable, filepath]}")
        r = subprocess.run([executable, filepath], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if r.returncode:
        logging.error(f"{executable} call returned code {r.returncode}")
        logging.error(r.stdout.decode())
        logging.error(r.stderr.decode())
        raise FITSFileError(f"FITS {action} failed for {filepath}")

    filepath_packed = f"{filepath}.fz"
    # Maintain the same atime, mtime, permission etc. on the compressed file
    shutil.copystat(filepath, filepath_packed)
    logging.debug(f"{filepath} packed to {filepath_packed}")
    return filepath_packed


def ensure_transfer_not_exists(db_conn, sha1hash):
    """Raise error if a transfer already exists in database"""
    with db_curs(db_conn) as cursor:
        cursor.execute("select * from transfer where sha1_hash=%s", (sha1hash,))
        r = cursor.fetchone()
        if r is not None:
            logging.error(f"Existing transfer entry found in database: {r[0]}")
            raise TransferError("Found a transfer matching the same sha1 hash value")
    logging.debug(f"No existing transfer found with the sha1 hash {sha1hash}")


def setup_destination(filepath, destination_directory, header_card, header_ext):
    """
    Determine the subfolder at destination and create directories as needed.

    Data are transferred following a YYYY/MM/DD directory structure
    at the destination. The `DATE_OBS` header card is used to
    assign files in this structure.

    Returns
    -------
    filepath_destination : str
        Filepath describing where file will be transferred to.
    """
    filename = os.path.basename(filepath)
    file_header = fits.getheader(filepath, header_ext)
    file_date = datetime.fromisoformat(file_header[header_card])
    logging.debug(f"Found file date of {file_date}")
    filepath_destination = os.path.join(
        destination_directory,
        file_date.strftime("%Y"),
        file_date.strftime("%m"),
        file_date.strftime("%d"),
    )

    if ":" in filepath_destination:
        host, filepath_remote = filepath_destination.split(":")
        ssh_args = ["ssh", host, "mkdir", "-p", filepath_remote]
        logging.debug(f"Making remote directories with call: {' '.join(ssh_args)}")
        r = subprocess.run(ssh_args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if r.returncode:
            logging.error(f"ssh call to make directories returned code {r.returncode}")
            logging.error(r.stdout.decode())
            logging.info(r.stderr.decode())
            raise TransferError(f"Failed to make remote filepath {filepath_remote} on host {host}")
    else:
        logging.debug(f"Making local directories as needed for filepath {filepath_destination}")
        os.makedirs(filepath_destination, exist_ok=True)

    return os.path.join(filepath_destination, filename)


def get_data_origin_values(filepath):
    """Return data origin information based on format of filename"""
    file_created_at = get_mtime_as_datetime(filepath)
    filename = os.path.basename(filepath)
    match = re.search(FILE_PATTERN, filename)
    tel = int(match.group("tel"))
    run = int(match.group("run"))
    ut = int(match.group("ut"))

    logging.debug(
        f"Found file_created_at={file_created_at}, tel={tel}, run={run}, ut={ut} for {filepath}"
    )
    return file_created_at, tel, run, ut


def cleanup_file(filepath):
    """Remove a (perhaps non-existant) file, locally or over ssh."""

    logging.info(f"Attempting to clean up file {filepath}")
    if ":" in filepath:
        host, filepath_remote = filepath.split(":")
        file_not_exists = subprocess.call(["ssh", host, f"[[ -f {filepath_remote} ]]"])
        if not file_not_exists:  # double the fun
            for ssh_args in (
                ["ssh", host, "chmod", "+w", filepath_remote],
                ["ssh", host, "rm", filepath_remote],
            ):
                logging.debug(f"Cleaning up file with call: {' '.join(ssh_args)}")
                r = subprocess.run(ssh_args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                if r.returncode:
                    logging.error(f"Cleanup of file failed")
                    logging.info(r.stdout.decode())
                    logging.info(r.stderr.decode())
                    # FIXME Notify on slack?
                    break
    else:
        try:
            os.chmod(filepath, 0o664)
            os.remove(filepath)
        except FileNotFoundError:
            pass


def write_to_database(
    db_conn, sha1hash, file_created_at, file_transferred_at, filepath_destination, tel, run, ut
):
    with db_curs(db_conn) as cursor:
        query = sql.SQL(
            """
            insert into transfer
            (sha1_hash, file_created_at, file_transferred_at, filepath, tel, run, ut) 
            values (%s, %s, %s, %s, %s, %s, %s) 
            returning filepath
            """
        )
        params = (
            sha1hash,
            file_created_at,
            file_transferred_at,
            filepath_destination,
            tel,
            run,
            ut,
        )
        query_as_str = "  ".join(str(cursor.mogrify(query, params)).split())
        logging.debug(f"Running SQL query: {query_as_str}")
        cursor.execute(query, params)
        fetched = cursor.fetchone()
        if fetched:
            logging.info(f"Inserted {fetched[0]} into database")
        else:
            logging.error(f"SQL query did not behave as expected: {query_as_str}")
            raise psycopg2.DatabaseError("No data returned after attempted insert")


@with_db_conn()
def transfer_file(
    db_conn, filepath, destination_directory, header_card, header_ext, transfer_timeout
):
    """
    Transfers a file to a destination and populates a database record.

    Parameters
    ----------
    filepath : str
        Path of source file to transfer.
    destination_directory : str
        Parent directory to transfer the file to. It will be placed into a
        sub-directory following `YYYY/MM/DD` based on the value of the header
        card specified by `header_card`.
    header_card : str
        Name of the header card containing the datetime to use for the file.
    header_ext : str
        Name of the hdu extension containing the header.
    db_conn : psycopg2.extensions.connection or dict
        The raw transfer database connection or a dictionary of database
        connection information to create one from. The @with_db_conn will
        generate the connection (if needed) and close it at the end.
    transfer_timeout : int
        Time, in seconds, to allow for scp file copying to take place, if
        exceeded an error is raised.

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
    logging.info(f"Processing {filepath} for transfer")

    ensure_remote_link(destination_directory)

    filepath_packed = verify_and_pack_fits(filepath)

    sha1hash = sha1sum(filepath_packed)
    ensure_transfer_not_exists(db_conn, sha1hash)

    # filepath (not filepath_packed) is passed here as we do not
    # want the packed extension adding to the destination file
    filepath_destination = setup_destination(
        filepath, destination_directory, header_card, header_ext
    )

    # The database has been checked for existing transfers at this
    # point. So any file existing at the destination can be cleaned
    # up as it does not represent a successful transfer.
    cleanup_file(filepath_destination)

    logging.info(f"Copying {filepath_packed} to {filepath_destination}")
    scp_args = ["scp", "-p", filepath_packed, filepath_destination]
    logging.debug(f"Making call: {' '.join(scp_args)}")
    scp = subprocess.Popen(scp_args, stdout=subprocess.PIPE)

    file_created_at, tel, run, ut = get_data_origin_values(filepath)

    # Wait for the scp call to finish before trying to hash the destination file
    try:
        stdout, stderr = scp.communicate(timeout=transfer_timeout)
    except subprocess.TimeoutExpired:
        logging.error("scp timed out")
        cleanup_file(filepath_destination)
        raise
    else:
        if scp.returncode:
            logging.error(f"scp call returned code {scp.returncode}")
            logging.error(f"STDOUT: {stdout}")
            logging.error(f"STDERR: {stderr}")
            cleanup_file(filepath_destination)
            raise TransferError(f"Failed to scp {filepath_packed} to {filepath_destination}")
    file_transferred_at = datetime.utcnow()

    if ":" in filepath_destination:
        # Store the database filepath by stripping off any remote connection information
        # such as user of hostname.
        filepath_destination = filepath_destination.split(":")[1]

    write_to_database(
        db_conn, sha1hash, file_created_at, file_transferred_at, filepath_destination, tel, run, ut,
    )
