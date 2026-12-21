import pytest
from neodb.core import NeoCollection


class TestAtomicity:

    def test_put_unhashable_index_value_is_atomic(self):
        col = NeoCollection("test")
        col.put("k1", "v1", indexes={"color": "red"})
        with pytest.raises(TypeError):
            col.put("k1", "v2", indexes={"color": ["red"]})
        assert col["k1"] == "v1"
        assert col.indexes == {"color": {"red": {"k1"}}}
        assert col.reverse_indexes == {"k1": {"color": "red"}}

    def test_put_unhashable_key_is_atomic(self):
        col = NeoCollection("test")
        with pytest.raises(TypeError):
            col.put(["bad-key"], "v1", indexes={"color": "red"})
        assert col.records == {}
        assert col.indexes == {}
        assert col.reverse_indexes == {}