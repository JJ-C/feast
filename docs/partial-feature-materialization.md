# Partial Feature Materialization

## Overview

This feature enables materializing individual features independently within a Feast FeatureView, rather than requiring all features to be materialized together. This is useful when:

- Only a subset of features has been updated and needs to be refreshed in the online store.
- You want to reduce materialization time and compute cost by skipping unchanged features.
- Different features have different refresh cadences.

## Usage

### CLI

Use the `--features` flag with comma-separated feature names:

```bash
# Materialize a single feature
feast materialize --features scores_array 2024-01-01T00:00:00 2026-02-20T23:59:59

# Materialize multiple specific features
feast materialize --features scores_array,version 2024-01-01T00:00:00 2026-02-20T23:59:59

# Combine with --views to target a specific feature view
feast materialize --views mt_cu_price_cat_feature_view --features scores_array 2024-01-01T00:00:00 2026-02-20T23:59:59

# Default behavior (all features) — unchanged
feast materialize 2024-01-01T00:00:00 2026-02-20T23:59:59
```

### Python SDK

```python
from feast import FeatureStore

store = FeatureStore(repo_path=".")

# Materialize only selected features
store.materialize(
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2026, 2, 20),
    selected_features=["scores_array", "version"],
)

# Default behavior (all features) — unchanged
store.materialize(
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2026, 2, 20),
)
```

## Behavior

- **Feature validation**: If any requested feature name does not exist in the target feature views, a `ValueError` is raised listing the unknown features.
- **FeatureView skipping**: If a FeatureView has no matching features in the selection, it is skipped entirely (no offline store query is executed).
- **Cross-FeatureView selection**: Features are matched across all target FeatureViews. If `--views` is also specified, matching is scoped to those views only.
- **Backward compatible**: When `--features` is omitted (or `selected_features=None`), all features are materialized as before.
- **Online store writes**: Only the selected features are written. For stores that support column-level upserts (e.g., Cassandra), existing feature values for unselected features are preserved.

## Data Flow

```
CLI --features scores_array,version
  → FeatureStore.materialize(selected_features=["scores_array", "version"])
    → PassthroughProvider.materialize_single_feature_view(selected_features=...)
      → MaterializationTask(selected_features=["scores_array", "version"])
        → FeatureBuilder.get_column_info() filters feature_cols to selected only
          → OfflineStore.pull_all_from_table_or_query() SELECTs only selected columns
            → _convert_arrow_fv_to_proto() serializes only features present in Arrow table
              → OnlineStore.online_write_batch() writes partial feature row
```

## Files Changed

### Feast SDK (`sdk/python/feast/`)

| File | Change |
|------|--------|
| `cli/cli.py` | Added `--features` option to `materialize` CLI command. Parses comma-separated feature names and passes them as `selected_features`. |
| `feature_store.py` | Added `selected_features: Optional[List[str]]` parameter to `materialize()`. Validates feature names exist across target FeatureViews. Filters features per-FeatureView and skips FeatureViews with no matching features. |
| `infra/common/materialization_job.py` | Added `selected_features: Optional[List[str]]` field to the `MaterializationTask` dataclass. |
| `infra/passthrough_provider.py` | Added `selected_features` parameter to `materialize_single_feature_view()` and passes it into `MaterializationTask`. |
| `infra/compute_engines/feature_builder.py` | Modified `get_column_info()` to filter `feature_cols` when `task.selected_features` is set, ensuring only selected features are read from the offline store. |
| `utils.py` | Modified `_convert_arrow_fv_to_proto()` to only serialize features present in the Arrow table (rather than assuming all FeatureView features exist). This prevents `KeyError` and avoids overwriting unselected features with nulls. |

### Tests

| File | Description |
|------|-------------|
| `tests/unit/test_partial_feature_materialization.py` | 14 unit tests covering: `MaterializationTask` field, column filtering logic, proto serialization with partial Arrow tables, and `FeatureStore.materialize()` validation/routing. |

### Workflow

| File | Description |
|------|-------------|
| `.windsurf/workflows/test-partial-materialization.md` | Automated workflow to run partial materialization tests. Use `/test-partial-materialization` to invoke. |

## Running Tests

```bash
source /Users/jchen65/dev/ai_playground/ml_deployment/.venv/bin/activate
python -m pytest tests/unit/test_partial_feature_materialization.py -v
```

---

# Per-Feature Data Sources

## Overview

Features within a single FeatureView can now be sourced from different data sources. This enables scenarios where different features are produced by different pipelines or stored in different tables, while still sharing a single online store table for serving.

## Usage

```python
from feast import FeatureView, Field, Entity
from feast.types import String, Int64, Array, Float32
from feast.infra.offline_stores.contrib.spark_offline_store.spark_source import SparkSource

# Define different data sources for different features
scores_source = SparkSource(
    name="scores_source",
    query="SELECT cid, product_category, scores_array, event_timestamp FROM predictions",
    timestamp_field="event_timestamp",
)

metadata_source = SparkSource(
    name="metadata_source",
    query="SELECT cid, product_category, version, event_timestamp FROM model_metadata",
    timestamp_field="event_timestamp",
)

default_source = SparkSource(
    name="default_source",
    query="SELECT cid, product_category, cat, event_timestamp FROM lookups",
    timestamp_field="event_timestamp",
)

# Features declare their source; features without source= use the FV default
fv = FeatureView(
    name="mt_cu_price_cat_feature_view",
    entities=[customer, product_category],
    schema=[
        Field(name="scores_array", dtype=Array(Float32), source=scores_source),
        Field(name="version", dtype=String, source=metadata_source),
        Field(name="cat", dtype=Int64),  # uses default_source
    ],
    source=default_source,
    online=True,
)
```

## How It Works

At materialization time:

1. `FeatureView.get_features_by_source()` groups features by their data source
2. `FeatureStore.materialize()` emits one materialization task per source group
3. Each task queries only its source for its features (+ entity keys + timestamp)
4. Each task writes its partial feature set to the **same** online store table
5. Cassandra column-level upserts merge features from different sources into the same row

```
FeatureView (default_source)
  ├── scores_array  → scores_source    ──→ Task 1: query scores_source, write {scores_array}
  ├── version       → metadata_source  ──→ Task 2: query metadata_source, write {version}
  └── cat           → default_source   ──→ Task 3: query default_source, write {cat}
                                             ↓
                                    All write to same Cassandra table
```

## Files Changed (in addition to partial materialization changes)

| File | Change |
|------|--------|
| `protos/feast/core/Feature.proto` | Added `string source_name = 8` to `FeatureSpecV2` |
| `sdk/python/feast/protos/` | Recompiled Python protobuf bindings |
| `sdk/python/feast/field.py` | Added optional `source: DataSource` attribute, serialized as `source_name` in proto |
| `sdk/python/feast/feature_view.py` | Added `get_features_by_source()` and `has_multiple_sources` |
| `sdk/python/feast/feature_store.py` | Multi-source FVs emit one task per source group |
| `sdk/python/feast/infra/common/materialization_job.py` | Added `source_override: Optional[DataSource]` to `MaterializationTask` |
| `sdk/python/feast/infra/compute_engines/local/feature_builder.py` | Uses `task.source_override` when building source node |

## Running Tests

```bash
source /Users/jchen65/dev/ai_playground/ml_deployment/.venv/bin/activate
python -m pytest tests/unit/test_per_feature_data_source.py -v
```

## Limitations & Future Work

- **Registry per-feature tracking**: The registry currently tracks materialization intervals at the FeatureView level. Per-feature materialization state tracking is not yet implemented.
- **`materialize_incremental`**: The `--features` flag is currently only supported on the `materialize` command, not `materialize-incremental`.
- **Online store compatibility**: Partial writes work best with online stores that support column-level upserts (e.g., Cassandra). For stores that overwrite entire rows (e.g., SQLite), partial materialization may overwrite previously materialized features with missing values.
- **Source name resolution**: Per-feature source is serialized as `source_name` (string) in the proto due to circular import constraints. The `DataSource` object is resolved at runtime.
- **Entity key validation**: Per-field sources should share the same entity keys as the FeatureView. Validation is not yet enforced at `feast apply` time.
