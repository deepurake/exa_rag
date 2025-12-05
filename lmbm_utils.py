import lmdbm


DEFAULT_LMDBM_PATH = "default.lmdbm"

def lmdbm_batch_store(db_path=DEFAULT_LMDBM_PATH, items=None):
    """
    Store a batch of key-value pairs in an LMDBM database.

    Args:
        db_path (str): Path to the LMDBM database file.
        items (dict): Dictionary of key-value pairs to store. Keys must be str, values must be bytes.
    """
    if items is None:
        items = {}
    with lmdbm.open(db_path, 'c') as db:
        for k, v in items.items():
            db[k] = v


def lmdbm_get(key, db_path=DEFAULT_LMDBM_PATH):
    """
    Retrieve a value by key from an LMDBM database.

    Args:
        key (str): Key to look up.
        db_path (str): Path to the LMDBM database file.

    Returns:
        bytes or None: The retrieved value, or None if not found.
    """
    with lmdbm.open(db_path, 'r') as db:
        return db.get(key, None)
