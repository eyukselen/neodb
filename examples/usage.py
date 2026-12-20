"""Basic usage of NeoDB.

Run: python examples/usage.py

Note: NeoDB is in-memory for now, so data does not persist between runs.
"""

from neodb.core import NeoDB


def main() -> None:
    db = NeoDB("usage-demo")
    users = db.collection("users")

    # --- store records ---------------------------------------------------
    users.put("user-1", {"name": "Alice", "age": 30}, indexes={"role": "admin"})
    users.put("user-2", {"name": "Bob", "age": 25}, indexes={"role": "member"})
    users.put("user-3", {"name": "Charlie", "age": 35}, indexes={"role": "admin"})

    # --- read like a dict -----------------------------------------------
    print(users["user-1"])            # {'name': 'Alice', 'age': 30}
    print(users.get("user-2"))        # {'name': 'Bob', 'age': 25}
    print("user-3" in users)          # True
    print(users.get("nobody"))        # None   (missing)
    print("nobody" in users)          # False

    # a stored None is different from a missing key
    users.put("user-4", None)
    print(users.get("user-4"))        # None
    print("user-4" in users)          # True
    users.delete("user-4")

    # --- find by index ---------------------------------------------------
    print(users.find_keys("role", "admin"))    # {'user-1', 'user-3'}
    print(users.find_keys("role", "guest"))    # set()

    # --- overwrite replaces index entries --------------------------------
    users.put("user-1", {"name": "Alice", "age": 31}, indexes={"role": "member"})
    print(users.find_keys("role", "admin"))    # {'user-3'}  (user-1 dropped out)
    print(users.find_keys("role", "member"))   # {'user-1', 'user-2'}

    # --- delete cleans up indexes ----------------------------------------
    users.delete("user-2")
    print(users.find_keys("role", "member"))   # {'user-1'}

    # --- collections -----------------------------------------------------
    print(db.list_collections())               # ['users']
    db.collection("logs").put("e1", {"msg": "started"})
    print(db.list_collections())               # ['users', 'logs']
    print(db.drop_collection("logs"))          # True


if __name__ == "__main__":
    main()