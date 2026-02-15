"""
Tests for partial feature materialization.

Tests the ability to materialize individual features independently,
rather than materializing all features in a FeatureView at once.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from unittest.mock import MagicMock, patch

import numpy as np
import pyarrow as pa
import pytest

from feast.entity import Entity
from feast.feature_view import FeatureView
from feast.field import Field
from feast.infra.common.materialization_job import MaterializationTask
from feast.infra.compute_engines.dag.context import ColumnInfo
from feast.infra.offline_stores.file_source import FileSource
from feast.types import Array, Float32, Int64, String
from feast.value_type import ValueType
from feast.utils import _convert_arrow_fv_to_proto


# --- Fixtures ---


def _make_feature_view(name="test_fv", features=None, entities=None):
    """Helper to create a FeatureView for testing."""
    batch_source = FileSource(
        path="/tmp/test.parquet",
        timestamp_field="event_timestamp",
    )
    if features is None:
        features = [
            Field(name="scores_array", dtype=Array(Float32)),
            Field(name="version", dtype=String),
            Field(name="cat", dtype=Int64),
        ]
    if entities is None:
        entities = [
            Entity(name="customer", join_keys=["cid"]),
        ]
    return FeatureView(
        name=name,
        entities=entities,
        schema=features,
        source=batch_source,
        online=True,
    )


def _make_arrow_table(columns, num_rows=5):
    """Helper to create an Arrow table with specified columns."""
    arrays = []
    names = []
    for col_name, col_type in columns:
        names.append(col_name)
        if col_type == "string":
            arrays.append(pa.array([f"val_{i}" for i in range(num_rows)]))
        elif col_type == "int":
            arrays.append(pa.array(list(range(num_rows)), type=pa.int64()))
        elif col_type == "float_array":
            arrays.append(pa.array(
                [[float(j), float(j + 1)] for j in range(num_rows)],
                type=pa.list_(pa.float32()),
            ))
        elif col_type == "timestamp":
            arrays.append(pa.array(
                [datetime(2025, 1, 1)] * num_rows,
                type=pa.timestamp("us"),
            ))
    return pa.table(arrays, names=names)


# --- Tests for MaterializationTask ---


class TestMaterializationTask:
    def test_selected_features_default_none(self):
        """selected_features should default to None."""
        fv = _make_feature_view()
        task = MaterializationTask(
            project="test_project",
            feature_view=fv,
            start_time=datetime(2024, 1, 1),
            end_time=datetime(2025, 1, 1),
        )
        assert task.selected_features is None

    def test_selected_features_set(self):
        """selected_features should be settable."""
        fv = _make_feature_view()
        task = MaterializationTask(
            project="test_project",
            feature_view=fv,
            start_time=datetime(2024, 1, 1),
            end_time=datetime(2025, 1, 1),
            selected_features=["scores_array", "version"],
        )
        assert task.selected_features == ["scores_array", "version"]


# --- Tests for ColumnInfo filtering in FeatureBuilder ---


class TestColumnInfoFiltering:
    def test_get_column_info_no_selection(self):
        """Without selected_features, all feature_cols should be returned."""
        column_info = ColumnInfo(
            join_keys=["cid"],
            feature_cols=["scores_array", "version", "cat"],
            ts_col="event_timestamp",
            created_ts_col=None,
        )
        assert column_info.feature_cols == ["scores_array", "version", "cat"]

    def test_filter_feature_cols_with_selection(self):
        """Simulate what FeatureBuilder.get_column_info does with selected_features."""
        all_feature_cols = ["scores_array", "version", "cat"]
        selected_features = ["scores_array", "version"]

        filtered_cols = [
            col for col in all_feature_cols if col in selected_features
        ]
        assert filtered_cols == ["scores_array", "version"]
        assert "cat" not in filtered_cols

    def test_filter_feature_cols_single_feature(self):
        """Selecting a single feature should return only that feature."""
        all_feature_cols = ["scores_array", "version", "cat"]
        selected_features = ["cat"]

        filtered_cols = [
            col for col in all_feature_cols if col in selected_features
        ]
        assert filtered_cols == ["cat"]

    def test_filter_feature_cols_empty_selection(self):
        """Empty selected_features list should return no features."""
        all_feature_cols = ["scores_array", "version", "cat"]
        selected_features = []

        filtered_cols = [
            col for col in all_feature_cols if col in selected_features
        ]
        assert filtered_cols == []


# --- Tests for _convert_arrow_fv_to_proto with partial features ---


class TestConvertArrowToProtoPartial:
    """Tests use simple types (String, Int64) to focus on partial feature filtering."""

    def _simple_fv(self):
        """FeatureView with simple types only for proto conversion tests."""
        return _make_feature_view(
            name="simple_fv",
            features=[
                Field(name="feat_a", dtype=String),
                Field(name="feat_b", dtype=String),
                Field(name="feat_c", dtype=Int64),
            ],
        )

    def test_full_features(self):
        """All features present in Arrow table — default behavior."""
        fv = self._simple_fv()
        table = _make_arrow_table(
            [
                ("cid", "string"),
                ("feat_a", "string"),
                ("feat_b", "string"),
                ("feat_c", "int"),
                ("event_timestamp", "timestamp"),
            ],
            num_rows=3,
        )
        join_keys = {"cid": ValueType.STRING}
        result = _convert_arrow_fv_to_proto(table, fv, join_keys)

        assert len(result) == 3
        for entity_key, features, ts, created_ts in result:
            assert "feat_a" in features
            assert "feat_b" in features
            assert "feat_c" in features

    def test_partial_features_two_of_three(self):
        """Only 2 of 3 features in Arrow table — should not crash."""
        fv = self._simple_fv()
        table = _make_arrow_table(
            [
                ("cid", "string"),
                ("feat_a", "string"),
                ("feat_b", "string"),
                ("event_timestamp", "timestamp"),
            ],
            num_rows=3,
        )
        join_keys = {"cid": ValueType.STRING}
        result = _convert_arrow_fv_to_proto(table, fv, join_keys)

        assert len(result) == 3
        for entity_key, features, ts, created_ts in result:
            assert "feat_a" in features
            assert "feat_b" in features
            assert "feat_c" not in features

    def test_partial_features_single(self):
        """Only 1 of 3 features in Arrow table."""
        fv = self._simple_fv()
        table = _make_arrow_table(
            [
                ("cid", "string"),
                ("feat_c", "int"),
                ("event_timestamp", "timestamp"),
            ],
            num_rows=3,
        )
        join_keys = {"cid": ValueType.STRING}
        result = _convert_arrow_fv_to_proto(table, fv, join_keys)

        assert len(result) == 3
        for entity_key, features, ts, created_ts in result:
            assert "feat_c" in features
            assert "feat_a" not in features
            assert "feat_b" not in features

    def test_single_row_partial(self):
        """Single row with partial features should work."""
        fv = self._simple_fv()
        table = _make_arrow_table(
            [
                ("cid", "string"),
                ("feat_a", "string"),
                ("event_timestamp", "timestamp"),
            ],
            num_rows=1,
        )
        join_keys = {"cid": ValueType.STRING}
        result = _convert_arrow_fv_to_proto(table, fv, join_keys)
        assert len(result) == 1
        _, features, _, _ = result[0]
        assert "feat_a" in features
        assert "feat_b" not in features
        assert "feat_c" not in features


# --- Tests for FeatureStore.materialize selected_features validation ---


class TestMaterializeValidation:
    @patch("feast.feature_store.FeatureStore.__init__", return_value=None)
    def test_unknown_feature_raises_error(self, mock_init):
        """Requesting unknown features should raise ValueError."""
        from feast.feature_store import FeatureStore

        store = FeatureStore.__new__(FeatureStore)
        fv = _make_feature_view()

        store._get_feature_views_to_materialize = MagicMock(return_value=[fv])
        store.config = MagicMock()
        store.config.online_store.type = "sqlite"

        with pytest.raises(ValueError, match="Unknown features"):
            store.materialize(
                start_date=datetime(2024, 1, 1),
                end_date=datetime(2025, 1, 1),
                selected_features=["nonexistent_feature"],
            )

    @patch("feast.feature_store.FeatureStore.__init__", return_value=None)
    def test_valid_features_no_error(self, mock_init):
        """Requesting valid features should not raise."""
        from feast.feature_store import FeatureStore

        store = FeatureStore.__new__(FeatureStore)
        fv = _make_feature_view()

        store._get_feature_views_to_materialize = MagicMock(return_value=[fv])
        store._get_provider = MagicMock()
        store._registry = MagicMock()
        store.config = MagicMock()
        store.config.online_store.type = "sqlite"

        provider_mock = store._get_provider.return_value
        provider_mock.materialize_single_feature_view = MagicMock()

        with patch.object(type(store), "project", new_callable=lambda: property(lambda self: "test")):
            store.materialize(
                start_date=datetime(2024, 1, 1),
                end_date=datetime(2025, 1, 1),
                selected_features=["scores_array", "version"],
            )

        # Verify provider was called with the correct selected_features
        call_kwargs = provider_mock.materialize_single_feature_view.call_args
        assert call_kwargs.kwargs.get("selected_features") == [
            "scores_array",
            "version",
        ]

    @patch("feast.feature_store.FeatureStore.__init__", return_value=None)
    def test_fv_skipped_when_no_matching_features(self, mock_init):
        """A FeatureView should be skipped if none of its features are selected."""
        from feast.feature_store import FeatureStore

        store = FeatureStore.__new__(FeatureStore)

        fv1 = _make_feature_view(name="fv1", features=[
            Field(name="feat_a", dtype=String),
        ])
        fv2 = _make_feature_view(name="fv2", features=[
            Field(name="feat_b", dtype=String),
        ])

        store._get_feature_views_to_materialize = MagicMock(return_value=[fv1, fv2])
        store._get_provider = MagicMock()
        store._registry = MagicMock()
        store.config = MagicMock()
        store.config.online_store.type = "sqlite"

        provider_mock = store._get_provider.return_value
        provider_mock.materialize_single_feature_view = MagicMock()

        with patch.object(type(store), "project", new_callable=lambda: property(lambda self: "test")):
            store.materialize(
                start_date=datetime(2024, 1, 1),
                end_date=datetime(2025, 1, 1),
                selected_features=["feat_a"],
            )

        # Only fv1 should be materialized, fv2 should be skipped
        assert provider_mock.materialize_single_feature_view.call_count == 1
        call_kwargs = provider_mock.materialize_single_feature_view.call_args
        assert call_kwargs.kwargs.get("selected_features") == ["feat_a"]

    @patch("feast.feature_store.FeatureStore.__init__", return_value=None)
    def test_none_selected_features_materializes_all(self, mock_init):
        """When selected_features is None, all features should be materialized (default)."""
        from feast.feature_store import FeatureStore

        store = FeatureStore.__new__(FeatureStore)
        fv = _make_feature_view()

        store._get_feature_views_to_materialize = MagicMock(return_value=[fv])
        store._get_provider = MagicMock()
        store._registry = MagicMock()
        store.config = MagicMock()
        store.config.online_store.type = "sqlite"

        provider_mock = store._get_provider.return_value
        provider_mock.materialize_single_feature_view = MagicMock()

        with patch.object(type(store), "project", new_callable=lambda: property(lambda self: "test")):
            store.materialize(
                start_date=datetime(2024, 1, 1),
                end_date=datetime(2025, 1, 1),
                selected_features=None,
            )

        call_kwargs = provider_mock.materialize_single_feature_view.call_args
        assert call_kwargs.kwargs.get("selected_features") is None
