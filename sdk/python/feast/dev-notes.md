I'll show you the key Python files for each step in the materialization flow:

# Python Files for Each Materialization Step

## **Entry Points**

### 1. Main Materialization Methods
`@/Users/jchen65/services/feast/sdk/python/feast/feature_store.py`
- [dmaterialize()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/feature_store.py:1539:4-1621:13) (lines 1540-1623)
- [materialize_incremental()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/feature_store.py:1426:4-1537:17) (lines 1427-1538)
- [_get_feature_views_to_materialize()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/feature_store.py:658:4-723:43) (lines 659-724)
- [_materialize_odfv()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/feature_store.py:1317:4-1424:72) (lines 1318-1425)

## **Provider Layer**

### 2. Provider Interface & Implementation
`@/Users/jchen65/services/feast/sdk/python/feast/infra/provider.py`
- Abstract [materialize_single_feature_view()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/provider.py:220:4-245:12) (lines 222-246)

`@/Users/jchen65/services/feast/sdk/python/feast/infra/passthrough_provider.py`
- Concrete [materialize_single_feature_view()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/provider.py:220:4-245:12) (lines 420-456)

## **Compute Engine Layer**

### 3. Base Compute Engine
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/base.py`
- [ComputeEngine](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/base.py:22:0-163:87) abstract class
- [materialize()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/base.py:87:4-95:82) method (lines 88-96)
- [_materialize_one()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/base.py:97:4-105:9) method (lines 98-106)

### 4. Local Compute Engine
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/compute.py`
- [LocalComputeEngine](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/compute.py:37:0-116:13) class
- [_materialize_one()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/base.py:97:4-105:9) implementation (lines 74-95)

## **Feature Builder Layer**

### 5. Feature Builder Base
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py`
- [FeatureBuilder](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:17:0-179:19) abstract class (lines 18-181)
- [build()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:115:4-141:42) method (lines 116-142)
- [_build()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_builder.py:80:4-113:24) method (lines 81-114)

### 6. Local Feature Builder
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/feature_builder.py`
- [LocalFeatureBuilder](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/feature_builder.py:19:0-101:22) class
- Node building methods (lines 30-90)

## **Execution DAG Layer**

### 7. Execution Plan
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/dag/plan.py`
- [ExecutionPlan](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/dag/plan.py:7:0-74:46) class
- [execute()](cci:1://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:72:4-108:38) method (lines 47-54)

### 8. DAG Nodes
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py`
- [LocalSourceReadNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:24:0-55:48) - reads from data sources
- [LocalFilterNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:111:0-151:21) - applies filters and TTL
- [LocalAggregationNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:154:0-174:21) - performs aggregations
- [LocalDedupNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:177:0-207:21) - deduplicates records
- [LocalTransformationNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:210:0-225:21) - applies transformations
- [LocalValidationNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:228:0-245:21) - validates data
- [LocalJoinNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:58:0-108:38) - joins multiple sources
- [LocalOutputNode](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/local/nodes.py:248:0-293:26) - writes to stores (lines 249-295)

### 9. Execution Context
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/dag/context.py`
- `ExecutionContext` - runtime configuration and state

## **Supporting Components**

### 10. Materialization Job
`@/Users/jchen65/services/feast/sdk/python/feast/infra/common/materialization_job.py`
- [MaterializationTask](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/common/materialization_job.py:11:0-24:41) dataclass (lines 13-26)
- [MaterializationJob](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/common/materialization_job.py:39:0-60:39) abstract class (lines 40-62)
- [MaterializationJobStatus](cci:2://file:///Users/jchen65/services/feast/sdk/python/feast/infra/common/materialization_job.py:27:0-36:16) enum (lines 28-37)

### 11. Feature Resolver
`@/Users/jchen65/services/feast/sdk/python/feast/infra/compute_engines/feature_resolver.py`
- Resolves feature view dependencies into a DAG

These files work together to implement the complete materialization pipeline, from the high-level FeatureStore API down to the actual data reading, transformation, and writing operations.