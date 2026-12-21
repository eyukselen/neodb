import pytest
from neodb.core import NeoCollection


class TestRecordOps:

    def test_put_and_get(self):
        col = NeoCollection("test")
        col.put("k1", {"name": "Alice"})
        assert col.get("k1") == {"name": "Alice"}

    def test_get_missing_key(self):
        col = NeoCollection("test")
        assert col.get("missing") is None

    def test_put_overwrites(self):
        col = NeoCollection("test")
        col.put("k1", "v1")
        col.put("k1", "v2")
        assert col.get("k1") == "v2"

    def test_delete_existing(self):
        col = NeoCollection("test")
        col.put("k1", "v1")
        assert col.delete("k1") is True
        assert col.get("k1") is None

    def test_delitem_present(self):
        col = NeoCollection("test")
        col.put("k1", "v1")
        del col["k1"]
        assert "k1" not in col

    def test_delete_missing(self):
        col = NeoCollection("test")
        assert col.delete("missing") is False

    def test_put_no_return_value(self):
        col = NeoCollection("test")
        assert col.put("k1", "v1") is None

    # --- dict protocol: None values, missing keys ---

    def test_none_value_roundtrip(self):
        col = NeoCollection("test")
        col.put("k", None)
        assert col["k"] is None          # present, value is None
        assert "k" in col                # membership ignores the value
        assert col.get("k") is None      # ambiguity, same as dict.get
        assert col.delete("k") is True   # exists -> True, even with None value
        assert col.delete("k") is False  # gone now

    def test_getitem_present(self):
        col = NeoCollection("test")
        col.put("k1", {"name": "Alice"})
        assert col["k1"] == {"name": "Alice"}

    def test_getitem_missing_raises(self):
        col = NeoCollection("test")
        with pytest.raises(KeyError):
            _ = col["missing"]

    def test_contains_present(self):
        col = NeoCollection("test")
        col.put("k1", "v1")
        assert "k1" in col

    def test_contains_missing(self):
        col = NeoCollection("test")
        assert "missing" not in col

    def test_contains_with_none_value(self):
        col = NeoCollection("test")
        col.put("k", None)
        assert "k" in col

    def test_get_missing_key_with_default(self):
        col = NeoCollection("test")
        assert col.get("missing", 42) == 42

    def test_delitem_missing_raises(self):
        col = NeoCollection("test")
        with pytest.raises(KeyError):
            del col["missing"]

    def test_delitem_with_none_value(self):
        col = NeoCollection("test")
        col.put("k", None)
        del col["k"]
        assert "k" not in col
