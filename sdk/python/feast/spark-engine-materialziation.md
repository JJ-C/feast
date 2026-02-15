I'll trace through the materialization execution path when SparkComputeEngine is used.





# Spark Materialization Execution Path

Here's the complete execution path for materialization when **SparkComputeEngine** is used:

## **High-Level Flow**

```
FeatureStore.dmaterialize()
  ↓
Provider.materialize_single_feature_view()
  ↓
SparkComputeEngine._materialize_one()
  ↓
SparkFeatureBuilder.build() → creates Spark DAG
  ↓
ExecutionPlan.execute() → runs Spark nodes
  ↓
SparkWriteNode.execute() → writes to online/offline stores
```

---

## **Detailed Execution Path**

### **1. Entry Point: FeatureStore**
`@/Users/jchen65/services/feast/sdk/python/feast/feature_store.py:1540-1623`

Same as before - calls provider's [materialize_single_feature_view()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/provider.py:220:4-245:12)

### **2. Provider Layer**
`@/Users/jchen65/services/feast/sdk/python/feast/infra/passthrough_provider.py:420-456`

Creates [MaterializationTask](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/common/materialization_job.py:11:0-24:41) and calls [batch_engine.materialize()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/base.py:87:4-95:82)

### **3. SparkComputeEngine Entry**
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/compute.py:87-129`

**[_materialize_one()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/base.py:97:4-105:9) method:**
1. **Creates execution context** (line 106)
2. **Gets/creates Spark session** (line 108) - uses [get_or_create_new_spark_session()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/utils.py:12:0-25:24)
3. **Instantiates SparkFeatureBuilder** (lines 112-116)
4. **Builds execution plan** (line 117)
5. **Executes plan** (line 118)
6. **Returns SparkMaterializationJob** with status

**Alternative path:** [_materialize_from_offline_store()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/compute.py:130:4-194:13) (lines 131-195) - legacy method

---

## **4. SparkFeatureBuilder - DAG Construction**
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/feature_builder.py`

Inherits from [FeatureBuilder](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:17:0-179:19) and builds Spark-specific nodes:

### **Node Building Methods:**

**[build_source_node()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:36:4-38:33)** (lines 30-44)
- Creates [SparkReadNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/nodes.py:53:0-93:9) to read from data source
- Passes SparkSession, source, column info, time range

**[build_filter_node()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:48:4-50:33)** (lines 72-85)
- Creates [SparkFilterNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/nodes.py:213:0-260:9) for TTL and custom filters

**[build_aggregation_node()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:40:4-42:33)** (lines 46-58)
- Creates [SparkAggregationNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/nodes.py:96:0-146:9) for aggregations

**[build_dedup_node()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:52:4-54:33)** (lines 87-93)
- Creates [SparkDedupNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/nodes.py:263:0-300:9) for deduplication

**[build_transformation_node()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:56:4-58:33)** (lines 95-100)
- Creates [SparkTransformationNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/nodes.py:354:0-370:9) for UDF transformations

**[build_join_node()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:44:4-46:33)** (lines 60-70)
- Creates [SparkJoinNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/nodes.py:149:0-210:9) for joining multiple sources

**[build_output_nodes()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:60:4-62:33)** (lines 102-107)
- Creates [SparkWriteNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/nodes.py:303:0-351:9) to write to stores

---

## **5. Spark DAG Nodes - Execution**
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/nodes.py`

### **SparkReadNode** (lines 54-94)
**Purpose:** Read data from offline store
- Calls `create_offline_store_retrieval_job()`
- Converts to Spark DataFrame
- Returns `DAGValue` with `DAGFormat.SPARK`

### **SparkFilterNode** (lines 214-261)
**Purpose:** Apply filters and TTL
- Filters by `feature.ts <= entity.event_timestamp`
- Applies TTL: `feature.ts >= entity.event_timestamp - ttl`
- Applies custom filter conditions

### **SparkAggregationNode** (lines 97-147)
**Purpose:** Perform aggregations
- Uses Spark's `groupBy()` and `agg()` functions
- Supports time window aggregations with `F.window()`
- Creates aggregation expressions dynamically

### **SparkDedupNode** (lines 264-301)
**Purpose:** Deduplicate records
- Uses Spark's `Window.partitionBy()` and `row_number()`
- Orders by timestamp (desc) and created_timestamp (desc)
- Keeps only the most recent record per entity

### **SparkJoinNode** (lines 150-211)
**Purpose:** Join multiple feature views
- Joins all input DataFrames on join keys
- Prefixes columns with feature view name
- Joins entity_df last (if provided)

### **SparkTransformationNode** (lines 355-371)
**Purpose:** Apply UDF transformations
- Executes user-defined function on Spark DataFrames

### **SparkWriteNode** (lines 304-352) ⭐ **FINAL STEP**
**Purpose:** Write features to online/offline stores

**Execution flow:**
1. Gets input Spark DataFrame
2. Serializes artifacts (feature view, config, stores)
3. **If `feature_view.online == True`:**
   - Uses `spark_df.mapInArrow()` to write to online store
   - Calls [map_in_arrow()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/utils.py:28:0-67:19) function (lines 322-325)
4. **If `feature_view.offline == True`:**
   - For non-Spark sources: uses `mapInArrow()` with offline mode
   - For SparkSource: directly writes DataFrame to path (lines 336-342)

---

## **6. Spark Utilities - Write Operations**
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/utils.py`

### **[map_in_arrow()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/utils.py:28:0-67:19)** (lines 29-68)
**Purpose:** Process Arrow batches and write to stores

**For online writes (mode="online"):**
1. Converts Arrow table to protobuf format
2. Calls [online_store.online_write_batch()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/provider.py:122:4-146:12)

**For offline writes (mode="offline"):**
1. Calls [offline_store.offline_write_batch()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/passthrough_provider.py:212:4-222:13)

### **[map_in_pandas()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/utils.py:70:0-109:67)** (lines 71-110)
**Purpose:** Legacy pandas-based write (used in [_materialize_from_offline_store](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/compute.py:130:4-194:13))

---

## **Key Differences from LocalComputeEngine**

| Aspect | LocalComputeEngine | SparkComputeEngine |
|--------|-------------------|-------------------|
| **DataFrame Type** | Pandas/Polars | Spark DataFrame |
| **Execution** | Single-machine | Distributed Spark cluster |
| **Deduplication** | Pandas operations | Spark Window functions |
| **Aggregation** | Pandas groupby | Spark groupBy + window |
| **Write Method** | Direct batch write | `mapInArrow()` for distributed writes |
| **Partitioning** | N/A | Configurable via `partitions` config |

---

## **Configuration**

SparkComputeEngine is configured via [SparkComputeEngineConfig](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/spark/compute.py:40:0-54:104):

```python
batch_engine:
  type: "spark.engine"
  spark_conf:
    spark.executor.memory: "4g"
    spark.executor.cores: "2"
  staging_location: "s3://bucket/staging"
  region: "us-west-2"
  partitions: 10  # Number of partitions for writing
```

---

## **Summary**

The Spark materialization path leverages **distributed Spark DataFrames** throughout the pipeline, using Spark's native operations (Window functions, groupBy, joins) for scalability. The final write step uses **`mapInArrow()`** to distribute writes across Spark executors, enabling parallel writes to online/offline stores at scale.