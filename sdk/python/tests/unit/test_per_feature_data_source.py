"""
Tests for per-feature data source support.

Tests the ability to assign different data sources to individual features
within a single FeatureView, so that each feature can be materialized
from its own source while sharing the same online store table.
"""
from datetime import datetime
from typing import Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from feast.data_source import DataSource
from feast.entity import Entity
from feast.feature_view import FeatureView
from feast.field import Field
from feast.infra.common.materialization_job import MaterializationTask
from feast.infra.offline_stores.file_source import FileSource
from feast.types import Float32, Int64, String


# --- Helpers ---


def _source(name, path="/tmp/default.parquet"):
    return FileSource(path=path, name=name, timestamp_field="event_timestamp")


def _entity():
    return Entity(name="customer", join_keys=["cid"])


# --- Tests for Field.source ---


class TestFieldSource:
    def test_field_source_default_none(self):
        """Field.source should default to None."""
        f = Field(name="feat", dtype=String)
        assert f.source is None

    def test_field_source_set(self):
        """Field.source can be set to a DataSource."""
        src = _source("my_source")
        f = Field(name="feat", dtype=String, source=src)
        assert f.source is src
        assert f.source_name == "my_source"

    def test_field_source_name_none_when_no_source(self):
        """Field.source_name should return None when no source is set."""
        f = Field(name="feat", dtype=String)
        assert f.source_name is None

    def test_field_to_proto_with_source(self):
        """to_proto should serialize source_name."""
        src = _source("my_source")
        f = Field(name="feat", dtype=String, source=src)
        proto = f.to_proto()
        assert proto.source_name == "my_source"

    def test_field_to_proto_without_source(self):
        """to_proto should serialize empty source_name when no source."""
        f = Field(name="feat", dtype=String)
        proto = f.to_proto()
        assert proto.source_name == ""

    def test_field_from_proto_no_source(self):
        """from_proto should leave source as None (resolved later by registry)."""
        f = Field(name="feat", dtype=String)
        proto = f.to_proto()
        restored = Field.from_proto(proto)
        assert restored.source is None


# --- Tests for FeatureView.get_features_by_source ---


class TestFeatureViewMultiSource:
    def test_single_source_all_features(self):
        """All features from default source -> single group."""
        default_src = _source("default")
        fv = FeatureView(
            name="fv",
            entities=[_entity()],
            schema=[
                Field(name="a", dtype=String),
                Field(name="b", dtype=Int64),
            ],
            source=default_src,
            online=True,
        )
        groups = fv.get_features_by_source()
        assert len(groups) == 1
        assert default_src in groups
        assert [f.name for f in groups[default_src]] == ["a", "b"]

    def test_has_multiple_sources_false(self):
        """Single source FV should return False."""
        default_src = _source("default")
        fv = FeatureView(
            name="fv",
            entities=[_entity()],
            schema=[Field(name="a", dtype=String)],
            source=default_src,
            online=True,
        )
        assert fv.has_multiple_sources is False

    def test_multiple_sources(self):
        """Features with different sources -> multiple groups."""
        default_src = _source("default", "/tmp/default.parquet")
        alt_src = _source("alt_source", "/tmp/alt.parquet")
        fv = FeatureView(
            name="fv",
            entities=[_entity()],
            schema=[
                Field(name="a", dtype=String),  # default source
                Field(name="b", dtype=Int64, source=alt_src),  # alt source
                Field(name="c", dtype=String),  # default source
            ],
            source=default_src,
            online=True,
        )
        groups = fv.get_features_by_source()
        assert len(groups) == 2
        assert default_src in groups
        assert alt_src in groups
        default_features = [f.name for f in groups[default_src]]
        alt_features = [f.name for f in groups[alt_src]]
        assert default_features == ["a", "c"]
        assert alt_features == ["b"]

    def test_has_multiple_sources_true(self):
        """Multi-source FV should return True."""
        default_src = _source("default", "/tmp/default.parquet")
        alt_src = _source("alt_source", "/tmp/alt.parquet")
        fv = FeatureView(
            name="fv",
            entities=[_entity()],
            schema=[
                Field(name="a", dtype=String),
                Field(name="b", dtype=Int64, source=alt_src),
            ],
            source=default_src,
            online=True,
        )
        assert fv.has_multiple_sources is True

    def test_all_features_custom_source(self):
        """All features have custom source -> single non-default group."""
        default_src = _source("default", "/tmp/default.parquet")
        custom_src = _source("custom", "/tmp/custom.parquet")
        fv = FeatureView(
            name="fv",
            entities=[_entity()],
            schema=[
                Field(name="a", dtype=String, source=custom_src),
                Field(name="b", dtype=Int64, source=custom_src),
            ],
            source=default_src,
            online=True,
        )
        groups = fv.get_features_by_source()
        assert len(groups) == 1
        assert custom_src in groups
        assert default_src not in groups


# --- Tests for MaterializationTask.source_override ---


class TestMaterializationTaskSourceOverride:
    def test_source_override_default_none(self):
        """source_override should default to None."""
        default_src = _source("default")
        fv = FeatureView(
            name="fv",
            entities=[_entity()],
            schema=[Field(name="a", dtype=String)],
            source=default_src,
            online=True,
        )
        task = MaterializationTask(
            project="test",
            feature_view=fv,
            start_time=datetime(2024, 1, 1),
            end_time=datetime(2025, 1, 1),
        )
        assert task.source_override is None

    def test_source_override_set(self):
        """source_override can be set to a DataSource."""
        default_src = _source("default")
        alt_src = _source("alt")
        fv = FeatureView(
            name="fv",
            entities=[_entity()],
            schema=[Field(name="a", dtype=String)],
            source=default_src,
            online=True,
        )
        task = MaterializationTask(
            project="test",
            feature_view=fv,
            start_time=datetime(2024, 1, 1),
            end_time=datetime(2025, 1, 1),
            source_override=alt_src,
        )
        assert task.source_override is alt_src


# --- Tests for FeatureStore.materialize with multi-source FV ---


class TestMaterializeMultiSource:
    @patch("feast.feature_store.FeatureStore.__init__", return_value=None)
    def test_multi_source_emits_multiple_calls(self, mock_init):
        """Multi-source FV should trigger one materialize call per source group."""
        from feast.feature_store import FeatureStore

        store = FeatureStore.__new__(FeatureStore)

        default_src = _source("default", "/tmp/default.parquet")
        alt_src = _source("alt_source", "/tmp/alt.parquet")

        fv = FeatureView(
            name="multi_fv",
            entities=[_entity()],
            schema=[
                Field(name="feat_default", dtype=String),
                Field(name="feat_alt", dtype=Int64, source=alt_src),
            ],
            source=default_src,
            online=True,
        )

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
            )

        # Should be called twice: once for default source features, once for alt source
        assert provider_mock.materialize_single_feature_view.call_count == 2

        calls = provider_mock.materialize_single_feature_view.call_args_list
        call_0_kwargs = calls[0].kwargs
        call_1_kwargs = calls[1].kwargs

        # First call: default source features
        assert call_0_kwargs["selected_features"] == ["feat_default"]
        assert call_0_kwargs.get("source_override") is None

        # Second call: alt source features with source_override
        assert call_1_kwargs["selected_features"] == ["feat_alt"]
        assert call_1_kwargs["source_override"] is alt_src

    @patch("feast.feature_store.FeatureStore.__init__", return_value=None)
    def test_multi_source_with_feature_selection(self, mock_init):
        """Selecting features should only materialize from the relevant source."""
        from feast.feature_store import FeatureStore

        store = FeatureStore.__new__(FeatureStore)

        default_src = _source("default", "/tmp/default.parquet")
        alt_src = _source("alt_source", "/tmp/alt.parquet")

        fv = FeatureView(
            name="multi_fv",
            entities=[_entity()],
            schema=[
                Field(name="feat_default", dtype=String),
                Field(name="feat_alt", dtype=Int64, source=alt_src),
            ],
            source=default_src,
            online=True,
        )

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
                selected_features=["feat_alt"],
            )

        # Should only be called once — for the alt source group
        assert provider_mock.materialize_single_feature_view.call_count == 1
        call_kwargs = provider_mock.materialize_single_feature_view.call_args.kwargs
        assert call_kwargs["selected_features"] == ["feat_alt"]
        assert call_kwargs["source_override"] is alt_src

    @patch("feast.feature_store.FeatureStore.__init__", return_value=None)
    def test_single_source_backward_compatible(self, mock_init):
        """Single-source FV should use backward-compatible code path."""
        from feast.feature_store import FeatureStore

        store = FeatureStore.__new__(FeatureStore)

        default_src = _source("default")
        fv = FeatureView(
            name="single_fv",
            entities=[_entity()],
            schema=[
                Field(name="a", dtype=String),
                Field(name="b", dtype=Int64),
            ],
            source=default_src,
            online=True,
        )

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
            )

        # Single call, no source_override, selected_features is None
        assert provider_mock.materialize_single_feature_view.call_count == 1
        call_kwargs = provider_mock.materialize_single_feature_view.call_args.kwargs
        assert call_kwargs.get("selected_features") is None
        assert call_kwargs.get("source_override") is None
