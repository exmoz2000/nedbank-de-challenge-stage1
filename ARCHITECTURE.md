# Nedbank Data Pipeline - Architecture Document

## Executive Summary

This document describes the architecture and design decisions for the Nedbank N*ovation Data Pipeline, a production-ready medallion architecture implementation for processing fintech partnership data.

---

## Design Principles

### 1. Config-Driven Architecture
All pipeline behavior is controlled through YAML configuration:
- **Paths**: Input/output locations
- **Schemas**: Expected column types and required fields
- **Quality Rules**: Validation conditions and severity levels
- **Partitioning**: Partition strategies per layer
- **Deduplication**: Key columns and ordering

**Benefits**:
- No code changes for schema evolution
- Environment-specific configurations
- Easy testing with different rules

### 2. Layered Architecture (Medallion)

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   BRONZE    │ ──► │   SILVER    │ ──► │    GOLD     │
│  (Raw)      │     │  (Clean)    │     │ (Analytics) │
└─────────────┘     └─────────────┘     └─────────────┘
```

**Bronze Layer**:
- Purpose: Immutable raw data storage
- Transformations: None (schema inference only)
- Partitioning: Ingestion date
- Use Case: Data recovery, reprocessing

**Silver Layer**:
- Purpose: Clean, deduplicated, validated data
- Transformations: Type casting, date parsing, deduplication
- Partitioning: Business keys (status, type)
- Use Case: Data science, reporting

**Gold Layer**:
- Purpose: Business-ready dimensional model
- Transformations: SCD Type 2, fact table construction
- Partitioning: Time dimensions
- Use Case: BI tools, analytics queries

### 3. Idempotency and Recovery

**Idempotency Strategy**:
- Delta Lake MERGE operations for upserts
- Batch ID-based deduplication
- Safe re-runs without data duplication

**Recovery Strategy**:
- Checkpoint support (configurable)
- Layer-by-layer execution
- Detailed error logging

### 4. Schema Evolution

**Detection**:
- Compare actual vs. expected schemas
- Identify new columns, missing columns, type changes

**Handling**:
- New columns: Added with null values
- Missing columns: Added with null values
- Type changes: Cast to expected type

**Logging**:
- All schema changes logged to audit tables
- Lineage tracking for evolution events

---

## Data Quality Framework

### Rule Types

1. **Validation Rules**: SQL-based conditions
   ```yaml
   condition: "account_type IN ('SAVINGS', 'CURRENT')"
   ```

2. **Severity Levels**:
   - `error`: Records quarantined
   - `warning`: Logged but not quarantined
   - `info`: Informational only

3. **Quarantine Process**:
   - Failed records saved separately
   - Metadata added (timestamp, reason, rule)
   - Metrics logged for monitoring

### Quality Metrics

- Record counts (original, valid, quarantined)
- Pass/fail percentages
- Rule-level statistics
- Historical trends

---

## Audit and Lineage

### Lineage Tracking

Every transformation is logged:
- Source table → Target table
- Transformation type (ingestion, validation, etc.)
- Record count changes
- Timestamp and metadata

### Execution Metrics

Per-stage tracking:
- Start/end times
- Duration
- Record counts
- Memory usage
- Error messages

### Data Profiling

Automatic profiling of each table:
- Column statistics (nulls, distinct values)
- Min/max for numeric columns
- Historical comparison

---

## Performance Optimizations

### 1. Broadcast Joins

Small dimensions (< 10MB) are broadcasted:
```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "100MB")
```

**Benefit**: Eliminates shuffle for small table joins

### 2. Partitioning Strategy

| Layer | Table | Partition By | Rationale |
|-------|-------|--------------|-----------|
| Bronze | All | `_ingestion_date` | Time-based recovery |
| Silver | transactions | `year`, `month` | Time-based queries |
| Silver | accounts | `status`, `type` | Filter optimization |
| Gold | fact_transactions | `year`, `month` | Time-based analytics |
| Gold | dimensions | `is_current` | Current vs. historical |

### 3. Predicate Pushdown

Filters pushed to source:
```python
spark.conf.set("spark.sql.parquet.filterPushdown", "true")
```

### 4. Column Pruning

Only required columns read:
```python
spark.conf.set("spark.sql.parquet.columnPruning", "true")
```

### 5. Adaptive Query Execution

Dynamic optimization:
```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
```

---

## Dimensional Model Design

### SCD Type 2 Implementation

**Columns**:
- `effective_date`: When record became active
- `expiration_date`: When record expired (null if current)
- `is_current`: Boolean flag for current record

**Merge Logic**:
1. Match on natural key + is_current = true
2. Update: Set expiration_date and is_current = false
3. Insert: New record with current effective_date

### Fact Table Design

**Grain**: One row per transaction

**Foreign Keys**:
- `account_id` → dim_accounts
- `customer_id` → dim_customers

**Degenerate Dimensions**:
- `transaction_id`
- `reference_number`

---

## Error Handling

### Exception Hierarchy

```
PipelineException
├── IngestionException
├── TransformationException
├── ValidationException
└── ProvisioningException
```

### Recovery Strategy

1. **Layer Failure**: Stop at failing layer
2. **Partial Success**: Log status, allow retry
3. **Complete Failure**: Full rollback (manual)

### Logging Levels

- **DEBUG**: Detailed execution info
- **INFO**: Stage completion, record counts
- **WARNING**: Schema drift, validation warnings
- **ERROR**: Failures, exceptions

---

## Security Considerations

### Data Handling
- No PII in logs
- File permissions: 755
- Input validation

### Container Security
- Non-root user (recommended enhancement)
- Minimal base image
- No secrets in image
- Read-only input mounts

---

## Scalability

### Horizontal Scaling
- Increase `spark.sql.shuffle.partitions`
- Add more executors
- Use cluster mode (YARN/Kubernetes)

### Vertical Scaling
- Increase executor memory
- Increase driver memory
- Use larger instance types

### Data Volume Guidelines

| Volume | Recommended Configuration |
|--------|---------------------------|
| < 1GB | Local mode, 2GB RAM |
| 1-10GB | Local mode, 4GB RAM |
| 10-100GB | Cluster mode, 8GB+ RAM |
| > 100GB | Cluster mode, partitioned processing |

---

## Monitoring and Alerting

### Key Metrics

1. **Pipeline Level**:
   - Execution time per layer
   - Success/failure rate
   - Record count trends

2. **Data Quality**:
   - Validation pass rate
   - Quarantine volume
   - Rule failure patterns

3. **Performance**:
   - Stage duration
   - Shuffle size
   - Memory usage

### Alerting Thresholds

- Execution time > 1 hour
- Quarantine rate > 5%
- Any layer failure
- Schema drift detected

---

## Future Enhancements

### 1. Streaming Ingestion
```python
spark.readStream.format("kafka")...
```

### 2. Change Data Capture
- Debezium integration
- Incremental processing

### 3. Data Catalog Integration
- Apache Atlas
- AWS Glue
- DataHub

### 4. Machine Learning Features
- Feature engineering
- Model training pipeline

### 5. Advanced Quality Rules
- Statistical profiling
- Anomaly detection
- ML-based validation

---

## Conclusion

This architecture provides:
- ✅ Production-ready reliability
- ✅ Config-driven flexibility
- ✅ Comprehensive observability
- ✅ Performance optimization
- ✅ Schema evolution support
- ✅ Data quality assurance

The design prioritizes correctness, auditability, and maintainability while meeting the strict constraints of the challenge environment.
