import os

METADATA_COMMAND = "__paradime-metadata"
CONTRACT_VERSION = "1.0"


def launched_by_front_door() -> bool:
    return os.path.isabs(os.getenv("PARADIME_CLI", ""))
