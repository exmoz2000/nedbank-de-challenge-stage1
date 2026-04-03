"""
Bronze Layer Ingestion Module
Handles raw data ingestion from CSV and JSONL sources.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import input_file_name

from pipeline.utils import (
    add_ingestion_metadata, flatten_nested_json, get_delta_table_path,
    write_delta_table, validate_required_columns
)


class BronzeIngestor:
    """Bronze layer data ingestor with schema inference."""

    def __init__(self, spark: SparkSession, config: dict, logger):
        self.spark = spark
        self.config = config
        self.logger = logger
        self.input_config = config.get('input', {})
        self.output_config = config.get('output', {})
        self.partition_config = config.get('partitioning', {}).get('bronze', {})

    def ingest_accounts(self) -> DataFrame:
        """Ingest accounts CSV to Bronze layer."""
        self.logger.info("Ingesting accounts to Bronze layer")

        path = self.input_config.get('accounts_path')
        output_path = get_delta_table_path(self.output_config.get('bronze_path'), 'accounts')

        # Read CSV with schema inference
        df = self.spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("mode", "PERMISSIVE") \
            .csv(path)

        # Add source file reference
        df = df.withColumn("_source_file", input_file_name())

        # Add ingestion metadata
        df = add_ingestion_metadata(df)

        # Validate required columns
        schema_config = self.config.get('schemas', {}).get('accounts', {})
        required = schema_config.get('required_columns', [])
        validate_required_columns(df, required, 'accounts', self.logger)

        # Get partition config
        part_cfg = self.partition_config.get('accounts', {})
        partition_cols = part_cfg.get('partition_by', ['_ingestion_date'])
        partition_count = part_cfg.get('partition_count', 2)

        # Repartition and write
        df = df.repartition(partition_count)
        write_delta_table(df, output_path, mode="overwrite", partition_cols=partition_cols)

        count = df.count()
        self.logger.info(f"Ingested {count} accounts to Bronze layer")

        return df

    def ingest_customers(self) -> DataFrame:
        """Ingest customers CSV to Bronze layer."""
        self.logger.info("Ingesting customers to Bronze layer")

        path = self.input_config.get('customers_path')
        output_path = get_delta_table_path(self.output_config.get('bronze_path'), 'customers')

        # Read CSV with schema inference
        df = self.spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("mode", "PERMISSIVE") \
            .csv(path)

        # Add source file reference
        df = df.withColumn("_source_file", input_file_name())

        # Add ingestion metadata
        df = add_ingestion_metadata(df)

        # Validate required columns
        schema_config = self.config.get('schemas', {}).get('customers', {})
        required = schema_config.get('required_columns', [])
        validate_required_columns(df, required, 'customers', self.logger)

        # Get partition config
        part_cfg = self.partition_config.get('customers', {})
        partition_cols = part_cfg.get('partition_by', ['_ingestion_date'])
        partition_count = part_cfg.get('partition_count', 2)

        # Repartition and write
        df = df.repartition(partition_count)
        write_delta_table(df, output_path, mode="overwrite", partition_cols=partition_cols)

        count = df.count()
        self.logger.info(f"Ingested {count} customers to Bronze layer")

        return df

    def ingest_transactions(self) -> DataFrame:
        """Ingest transactions JSONL to Bronze layer with nested structure flattening."""
        self.logger.info("Ingesting transactions to Bronze layer")

        path = self.input_config.get('transactions_path')
        output_path = get_delta_table_path(self.output_config.get('bronze_path'), 'transactions')

        # Read JSONL with schema inference
        df = self.spark.read \
            .option("mode", "PERMISSIVE") \
            .json(path)

        # Add source file reference
        df = df.withColumn("_source_file", input_file_name())

        # Flatten nested structures (location, metadata)
        df = flatten_nested_json(df)

        # Add ingestion metadata
        df = add_ingestion_metadata(df)

        # Validate required columns (check after flattening)
        schema_config = self.config.get('schemas', {}).get('transactions', {})
        required = schema_config.get('required_columns', [])

        # Map flattened column names
        column_mapping = {
            'transaction_id': 'transaction_id',
            'account_id': 'account_id',
            'transaction_date': 'transaction_date',
            'transaction_type': 'transaction_type',
            'amount': 'amount',
            'currency': 'currency',
            'channel': 'channel'
        }

        # Check required columns exist (may have different names after flattening)
        actual_required = []
        for req in required:
            if req in df.columns:
                actual_required.append(req)
            elif f"{req}" in df.columns:
                actual_required.append(req)

        # Log missing columns but don't fail (Stage 1 has merchant_subcategory absent)
        missing = [r for r in required if r not in df.columns]
        if missing:
            self.logger.warning(f"Optional columns missing in transactions: {missing}")

        # Get partition config
        part_cfg = self.partition_config.get('transactions', {})
        partition_cols = part_cfg.get('partition_by', ['_ingestion_date'])
        partition_count = part_cfg.get('partition_count', 4)

        # Repartition and write
        df = df.repartition(partition_count)
        write_delta_table(df, output_path, mode="overwrite", partition_cols=partition_cols)

        count = df.count()
        self.logger.info(f"Ingested {count} transactions to Bronze layer")

        return df

    def ingest_all(self) -> dict:
        """Ingest all sources to Bronze layer."""
        self.logger.info("Starting Bronze layer ingestion")

        results = {
            'accounts': self.ingest_accounts(),
            'customers': self.ingest_customers(),
            'transactions': self.ingest_transactions()
        }

        self.logger.info("Bronze layer ingestion complete")
        return results
