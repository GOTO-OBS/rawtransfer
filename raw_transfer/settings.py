from environs import Env

env = Env()
env.read_env()

source_raw_directory = env("SOURCE_RAW_DIRECTORY")
raw_file_pattern = env.list("RAW_FILE_PATTERN")
raw_file_suffix = env("RAW_FILE_SUFFIX")
workers = env.int("WORKERS")
destination_raw_directory = env("DESTINATION_RAW_DIRECTORY")
header_card = env("HEADER_CARD")
header_ext = env("HEADER_EXT")
transfer_timeout = env.int("TRANSFER_TIMEOUT")

db_host = env("DB_HOST")
db_port = env.int("DB_PORT")
db_user = env("DB_USER")
db_name = env("DB_NAME")
