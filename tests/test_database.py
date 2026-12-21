from neodb.core import NeoDB, NeoCollection


class TestNeoDB:

    def test_default_dbname(self):
        db = NeoDB()
        assert db.dbname == "neodb"

    def test_custom_dbname(self):
        db = NeoDB("mydb")
        assert db.dbname == "mydb"

    def test_collection_named(self):
        db = NeoDB()
        col = db.collection("users")
        assert isinstance(col, NeoCollection)
        assert col.name == "users"

    def test_collection_returns_existing(self):
        db = NeoDB()
        col1 = db.collection("users")
        col2 = db.collection("users")
        assert col1 is col2

    def test_collection_auto_named(self):
        db = NeoDB()
        col1 = db.collection()
        col2 = db.collection()
        assert col1.name == "Collection_1"
        assert col2.name == "Collection_2"

    def test_list_collections_empty(self):
        db = NeoDB()
        assert db.list_collections() == []

    def test_list_collections(self):
        db = NeoDB()
        db.collection("a")
        db.collection("b")
        assert sorted(db.list_collections()) == ["a", "b"]

    def test_drop_collection_existing(self):
        db = NeoDB()
        db.collection("users")
        assert db.drop_collection("users") is True
        assert "users" not in db.list_collections()

    def test_drop_collection_nonexistent(self):
        db = NeoDB()
        assert db.drop_collection("nope") is False
