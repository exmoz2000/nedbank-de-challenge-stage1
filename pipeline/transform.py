"""
Silver Layer Transformation Module
Handles data cleaning, type standardization, deduplication, and DQ flagging.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, upper, trim, when, row_number, lit, count
)
from pyspark.sql.window import Window

from pipeline.utils import (
    standardize_date, combine_date_time, add_date_partitions,
    standardize_currency, get_delta_table_path, write_delta_table,
    read_delta_table
)


class SilverTransformer:
    """Silver layer transformer with data quality handling."""

    def __init__(self, spark: SparkSession, config: dict, logger):
        self.spark = spark
        self.config = config
        self.logger = logger
        self.output_config = config.get('output', {})
        self.partition_config = config.get('partitioning', {}).get('silver', {})
        self.valid_values = config.get('valid_values', {})

    def transform_accounts(self, bronze_df: DataFrame) -> DataFrame:
        """Transform accounts from Bronze to Silver."""
        self.logger.info("Transforming accounts to Silver layer")

        df = bronze_df

        # Standardize string columns
        df = df.withColumn("account_type", upper(trim(col("account_type"))))
        df = df.withColumn("account_status", upper(trim(col("account_status"))))
        df = df.withColumn("product_tier", upper(trim(col("product_tier"))))
        df = df.withColumn("digital_channel", upper(trim(col("digital_channel"))))

        # Standardize dates
        df = standardize_date(df, "open_date")
        df = standardize_date(df, "last_activity_date")

        # Ensure numeric types
        df = df.withColumn("credit_limit", col("credit_limit").cast("decimal(18,2)"))
        df = df.withColumn("current_balance", col("current_balance").cast("decimal(18,2)"))

        # Deduplicate on account_id (keep latest by ingestion timestamp)
        window_spec = Window.partitionBy("account_id").orderBy(col("_ingestion_timestamp").desc())
        df = df.withColumn("_row_num", row_number().over(window_spec))
        df = df.filter(col("_row_num") == 1).drop("_row_num")

        return df

    def transform_customers(self, bronze_df: DataFrame) -> DataFrame:
        """Transform customers from Bronze to Silver."""
        self.logger.info("Transforming customers to Silver layer")

        df = bronze_df

        # Standardize string columns
        df = df.withColumn("gender", upper(trim(col("gender"))))
        df = df.withColumn("province", trim(col("province")))
        df = df.withColumn("income_band", upper(trim(col("income_band"))))
        df = df.withColumn("segment", upper(trim(col("segment"))))
        df = df.withColumn("kyc_status", upper(trim(col("kyc_status"))))

        # Standardize date
        df = standardize_date(df, "dob")

        # Ensure numeric types
        df = df.withColumn("risk_score", col("risk_score").cast("integer"))

        # Deduplicate on customer_id
        window_spec = Window.partitionBy("customer_id").orderBy(col("_ingestion_timestamp").desc())
        df = df.withColumn("_row_num", row_number().over(window_spec))
        df = df.filter(col("_row_num") == 1).drop("_row_num")

        return df

    def transform_transactions(self, bronze_df: DataFrame, silver_accounts: DataFrame) -> DataFrame:
        """
        Transform transactions from Bronze to Silver.
        Handles DQ flagging for orphaned accounts.
        """
        self.logger.info("Transforming transactions to Silver layer")

        df = bronze_df

        # Standardize string columns
        df = df.withColumn("transaction_type", upper(trim(col("transaction_type"))))
        df = df.withColumn("merchant_category", upper(trim(col("merchant_category"))))
        df = df.withColumn("channel", upper(trim(col("channel"))))

        # Handle merchant_subcategory (may be absent in Stage 1)
        if "merchant_subcategory" in df.columns:
            df = df.withColumn("merchant_subcategory", upper(trim(col("merchant_subcategory"))))
        else:
            # Add as null for Stage 1 compatibility
            df = df.withColumn("merchant_subcategory", lit(None).cast("string"))

        # Standardize dates
        df = standardize_date(df, "transaction_date")

        # Combine date and time into timestamp
        df = combine_date_time(df, "transaction_date", "transaction_time", "transaction_timestamp")

        # Standardize currency to ZAR
        df = standardize_currency(df, "currency", "ZAR")

        # Ensure numeric types
        df = df.withColumn("amount", col("amount").cast("decimal(18,2)"))

        # Add date partitions
        df = add_date_partitions(df, "transaction_date")

        # Get valid account_ids for referential integrity check
        valid_accounts = silver_accounts.select("account_id").distinct()

        # Flag orphaned transactions (account_id not in accounts)
        df = df.join(
            valid_accounts.withColumn("_account_exists", lit(True)),
            on="account_id",
            how="left"
        )

        # Add DQ flag for orphaned accounts
        df = df.withColumn(
            "dq_flag",
            when(col("_account_exists").isNull(), lit("ORPHANED_ACCOUNT"))
            .otherwise(lit(None))
        ).drop("_account_exists")

        # Deduplicate on transaction_id
        window_spec = Window.partitionBy("transaction_id").orderBy(col("_ingestion_timestamp").desc())
        df = df.withColumn("_row_num", row_number().over(window_spec))
        df = df.filter(col("_row_num") == 1).drop("_row_num")

        return df

    def write_silver_table(self, df: DataFrame, table_name: str) -> None:
        """Write DataFrame to Silver layer."""
        output_path = get_delta_table_path(self.output_config.get('silver_path'), table_name)

        part_cfg = self.partition_config.get(table_name, {})
        partition_cols = part_cfg.get('partition_by', [])
        partition_count = part_cfg.get('partition_count', 2)

        df = df.repartition(partition_count)
        write_delta_table(df, output_path, mode="overwrite", partition_cols=partition_cols)

        self.logger.info(f"Wrote {df.count()} records to Silver {table_name}")

    def transform_all(self, bronze_data: dict) -> dict:
        """Transform all Bronze tables to Silver."""
        self.logger.info("Starting Silver layer transformation")

        # Transform accounts and customers first (needed for transaction validation)
        silver_accounts = self.transform_accounts(bronze_data['accounts'])
        self.write_silver_table(silver_accounts, 'accounts')

        silver_customers = self.transform_customers(bronze_data['customers'])
        self.write_silver_table(silver_customers, 'customers')

        # Transform transactions with account validation
        silver_transactions = self.transform_transactions(
            bronze_data['transactions'],
            silver_accounts
        )
        self.write_silver_table(silver_transactions, 'transactions')

        results = {
            'accounts': silver_accounts,
            'customers': silver_customers,
            'transactions': silver_transactions
        }

        self.logger.info("Silver layer transformation complete")
        return results
