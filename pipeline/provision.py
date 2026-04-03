"""
Gold Layer Provisioning Module
Creates dimensional model with exact schema specification.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, lit, when, current_timestamp, sha2, row_number
)
from pyspark.sql.window import Window

from pipeline.utils import (
    derive_age_band, get_delta_table_path, write_delta_table,
    read_delta_table, generate_surrogate_key
)


class GoldProvisioner:
    """Gold layer provisioner with dimensional model."""

    def __init__(self, spark: SparkSession, config: dict, logger):
        self.spark = spark
        self.config = config
        self.logger = logger
        self.output_config = config.get('output', {})
        self.partition_config = config.get('partitioning', {}).get('gold', {})
        self.age_bands = config.get('age_bands', [])

    def provision_dim_customers(self, silver_customers: DataFrame) -> DataFrame:
        """
        Create dim_customers with exactly 9 fields per spec.
        Fields: customer_sk, customer_id, gender, province, income_band,
                segment, risk_score, kyc_status, age_band
        """
        self.logger.info("Provisioning dim_customers")

        df = silver_customers

        # Generate surrogate key
        df = generate_surrogate_key(df, "customer_id", "customer_sk")

        # Derive age_band from dob
        df = derive_age_band(df, "dob", "age_band", self.age_bands)

        # Select exactly 9 fields per spec
        df = df.select(
            "customer_sk",
            "customer_id",
            "gender",
            "province",
            "income_band",
            "segment",
            "risk_score",
            "kyc_status",
            "age_band"
        )

        # Ensure correct types
        df = df.withColumn("risk_score", col("risk_score").cast("integer"))

        return df

    def provision_dim_accounts(self, silver_accounts: DataFrame) -> DataFrame:
        """
        Create dim_accounts with exactly 11 fields per spec.
        Fields: account_sk, account_id, customer_id, account_type, account_status,
                open_date, product_tier, digital_channel, credit_limit,
                current_balance, last_activity_date

        Note: customer_ref from accounts.csv is renamed to customer_id in Gold layer.
        """
        self.logger.info("Provisioning dim_accounts")

        df = silver_accounts

        # Generate surrogate key
        df = generate_surrogate_key(df, "account_id", "account_sk")

        # Rename customer_ref to customer_id per spec
        df = df.withColumnRenamed("customer_ref", "customer_id")

        # Select exactly 11 fields per spec
        df = df.select(
            "account_sk",
            "account_id",
            "customer_id",
            "account_type",
            "account_status",
            "open_date",
            "product_tier",
            "digital_channel",
            "credit_limit",
            "current_balance",
            "last_activity_date"
        )

        # Ensure correct types
        df = df.withColumn("credit_limit", col("credit_limit").cast("decimal(18,2)"))
        df = df.withColumn("current_balance", col("current_balance").cast("decimal(18,2)"))

        return df

    def provision_fact_transactions(
        self,
        silver_transactions: DataFrame,
        dim_accounts: DataFrame,
        dim_customers: DataFrame
    ) -> DataFrame:
        """
        Create fact_transactions with exactly 15 fields per spec.
        Fields: transaction_sk, transaction_id, account_sk, customer_sk,
                transaction_date, transaction_timestamp, transaction_type,
                merchant_category, merchant_subcategory, amount, currency,
                channel, province, dq_flag, ingestion_timestamp
        """
        self.logger.info("Provisioning fact_transactions")

        df = silver_transactions

        # Generate surrogate key for transactions
        df = generate_surrogate_key(df, "transaction_id", "transaction_sk")

        # Join with dim_accounts to get account_sk and customer_id
        df = df.join(
            dim_accounts.select("account_id", "account_sk", "customer_id"),
            on="account_id",
            how="left"
        )

        # Join with dim_customers to get customer_sk.
        # Alias dim_customers to avoid ambiguous 'province' column — transactions
        # already have location_province; dim_customers also has province.
        dim_cust_slim = dim_customers.select(
            col("customer_id").alias("_cust_id"),
            col("customer_sk"),
            col("province").alias("_cust_province")
        )
        df = df.join(dim_cust_slim, df["customer_id"] == dim_cust_slim["_cust_id"], how="left") \
               .drop("_cust_id")

        # Resolve province: prefer transaction location, fall back to customer province
        if "location_province" in df.columns:
            df = df.withColumn(
                "province",
                when(col("location_province").isNotNull(), col("location_province"))
                .otherwise(col("_cust_province"))
            )
        else:
            df = df.withColumn("province", col("_cust_province"))
        df = df.drop("_cust_province")

        # Select exactly 15 fields per spec
        df = df.select(
            "transaction_sk",
            "transaction_id",
            "account_sk",
            "customer_sk",
            "transaction_date",
            "transaction_timestamp",
            "transaction_type",
            "merchant_category",
            "merchant_subcategory",
            "amount",
            "currency",
            "channel",
            "province",
            "dq_flag",
            "_ingestion_timestamp"
        ).withColumnRenamed("_ingestion_timestamp", "ingestion_timestamp")

        # Ensure correct types
        df = df.withColumn("amount", col("amount").cast("decimal(18,2)"))

        return df

    def write_gold_table(self, df: DataFrame, table_name: str) -> None:
        """Write DataFrame to Gold layer."""
        output_path = get_delta_table_path(self.output_config.get('gold_path'), table_name)

        part_cfg = self.partition_config.get(table_name, {})
        partition_cols = part_cfg.get('partition_by', [])
        partition_count = part_cfg.get('partition_count', 4)

        df = df.repartition(partition_count)
        write_delta_table(df, output_path, mode="overwrite", partition_cols=partition_cols)
        self.logger.info(f"Gold {table_name} written to {output_path}")

    def provision_all(self, silver_data: dict) -> dict:
        """Provision all Gold layer tables."""
        self.logger.info("Starting Gold layer provisioning")

        # Provision dimensions first (needed for fact table FKs)
        dim_customers = self.provision_dim_customers(silver_data['customers'])
        self.write_gold_table(dim_customers, 'dim_customers')

        dim_accounts = self.provision_dim_accounts(silver_data['accounts'])
        self.write_gold_table(dim_accounts, 'dim_accounts')

        # Provision fact table with dimension FKs
        fact_transactions = self.provision_fact_transactions(
            silver_data['transactions'],
            dim_accounts,
            dim_customers
        )
        self.write_gold_table(fact_transactions, 'fact_transactions')

        results = {
            'dim_customers': dim_customers,
            'dim_accounts': dim_accounts,
            'fact_transactions': fact_transactions
        }

        self.logger.info("Gold layer provisioning complete")
        return results
