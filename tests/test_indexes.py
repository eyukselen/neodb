from neodb.core import NeoCollection


class TestIndexOps:

    def test_put_with_indexes(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        assert "color" in col.indexes
        assert "red" in col.indexes["color"]
        assert "k1" in col.indexes["color"]["red"]

    def test_put_multiple_keys_same_index(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        col.put("k2", "v2", indexes={"color": "red"})
        assert col.indexes["color"]["red"] == {"k1", "k2"}

    def test_overwrite_updates_indexes(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        col.put("k1", "v2", indexes={"color": "blue"})
        assert "k1" not in col.indexes.get("color", {}).get("red", set())
        assert "k1" in col.indexes["color"]["blue"]

    def test_delete_cleans_indexes(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        col.delete("k1")
        assert col.indexes == {}
        assert col.reverse_indexes == {}

    def test_delete_partial_index_cleanup(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        col.put("k2", "v2", indexes={"color": "red"})
        col.delete("k1")
        assert col.indexes["color"]["red"] == {"k2"}

    def test_put_with_multiple_indexes(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red", "size": "large"})
        assert "k1" in col.indexes["color"]["red"]
        assert "k1" in col.indexes["size"]["large"]

    def test_overwrite_removes_old_indexes_completely(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        col.put("k1", "v2")
        assert col.indexes == {}
        assert col.reverse_indexes == {}

    def test_reverse_indexes_tracked(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red", "size": "large"})
        assert col.reverse_indexes["k1"] == {"color": "red", "size": "large"}

    def test_reverse_indexes_updated_on_overwrite(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        col.put("k1", "v2", indexes={"color": "blue"})
        assert col.reverse_indexes["k1"] == {"color": "blue"}

    def test_find_keys_match(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        col.put("k2", "v2", indexes={"color": "red"})
        assert col.find_keys("color", "red") == {"k1", "k2"}

    def test_find_keys_no_match(self):
        col = NeoCollection("test")
        assert col.find_keys("color", "red") == set()

    def test_find_keys_missing_index_name(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        assert col.find_keys("size", "large") == set()

    def test_find_keys_missing_index_value(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        assert col.find_keys("color", "blue") == set()

    def test_find_keys_after_delete(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        col.delete("k1")
        assert col.find_keys("color", "red") == set()

    def test_find_keys_returns_copy(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        result = col.find_keys("color", "red")
        result.clear()
        assert col.find_keys("color", "red") == {"k1"}   # internal set untouched

    def test_delete_on_missing_does_no_index_work(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        assert col.delete("missing") is False
        assert col.indexes["color"]["red"] == {"k1"}

    def test_delitem_present_cleans_indexes(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        del col["k1"]
        assert "k1" not in col
        assert col.indexes == {}          # indexes cleaned via __delitem__
        assert col.reverse_indexes == {}
