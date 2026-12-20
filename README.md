# NeoDB

A small embedded key-value store for Python, with indexing capability.

Values can be any Python object, and records can be indexed by name to find
keys by index value without scanning the collection.

> **Status:** early. In-memory only — records do not persist across restarts yet.

## Installation

```bash
pip install neodb

## Quick start

```python
from neodb.core import NeoDB

db = NeoDB("mydb")
users = db.collection("users")

# store records, optionally with indexes
users.put("user-1", {"name": "Alice", "age": 30}, indexes={"role": "admin"})
users.put("user-2", {"name": "Bob", "age": 25}, indexes={"role": "member"})

# read it back like a dict
users["user-1"]        # {"name": "Alice", "age": 30}
users.get("user-1")    # {"name": "Alice", "age": 30}
"user-1" in users      # True

# find keys by index
users.find_keys("role", "admin")   # {"user-1"}

# delete (indexes are cleaned up automatically)
users.delete("user-2")             # True
```

## Features

- Store key-value pairs with any value type
- Optional indexes on records for fast lookups
- Find keys by index name and value
- Organize data into named collections

## Semantics

`NeoCollection` behaves like a Python `dict`:

- `col[key]` returns the value, or raises `KeyError` if the key is missing
- `key in col` tests for existence, regardless of the stored value
- `col.get(key, default=None)` never raises — like `dict.get`
- `None` is a valid stored value

Because `None` can be stored, `get()` alone cannot tell "missing" from
"stored None". Use `key in col`, or `col[key]` for a `KeyError`.

`put()` is atomic: if a key or index value is unhashable, `TypeError` is
raised before the collection is modified.

## Roadmap

- Declared indexes (`create_index` / `list_indexes` / `drop_index`)
- `keys()`, `items()`, iteration, `len()`
- Persistent storage (append-only log, recovery, compaction)
- Drop-in migration from TinyDB
- Special collection types for set and map 
