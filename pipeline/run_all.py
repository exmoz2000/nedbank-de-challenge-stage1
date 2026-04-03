"""
Main Entry Point for Nedbank DE Challenge Pipeline
Orchestrates Bronze -> Silver -> Gold layer execution.
"""

import sys
import os

# Add pipeline directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipeline.utils import load_config, create_spark_session, setup_logging
from pipeline.ingest import BronzeIngestor
from pipeline.transform import SilverTransformer
from pipeline.provision import GoldProvisioner


def main():
    """Main pipeline orchestration."""
    logger = setup_logging("INFO")

    logger.info("=" * 60)
    logger.info("Nedbank DE Challenge - Data Pipeline")
    logger.info("Stage 1: Batch Processing")
    logger.info("=" * 60)

    try:
        # Load configuration
        config_path = os.environ.get("PIPELINE_CONFIG", "/data/config/pipeline_config.yaml")
        logger.info(f"Loading configuration from: {config_path}")
        config = load_config(config_path)

        # Create Spark session
        logger.info("Initializing Spark session")
        spark = create_spark_session(config)

        # Execute Bronze layer
        logger.info("-" * 40)
        logger.info("BRONZE LAYER: Raw Ingestion")
        logger.info("-" * 40)

        ingestor = BronzeIngestor(spark, config, logger)
        bronze_data = ingestor.ingest_all()

        # Execute Silver layer
        logger.info("-" * 40)
        logger.info("SILVER LAYER: Transformation")
        logger.info("-" * 40)

        transformer = SilverTransformer(spark, config, logger)
        silver_data = transformer.transform_all(bronze_data)

        # Execute Gold layer
        logger.info("-" * 40)
        logger.info("GOLD LAYER: Dimensional Model")
        logger.info("-" * 40)

        provisioner = GoldProvisioner(spark, config, logger)
        gold_data = provisioner.provision_all(silver_data)

        # Summary — read counts from written Delta tables to avoid re-scanning DataFrames
        logger.info("=" * 60)
        logger.info("PIPELINE COMPLETED SUCCESSFULLY")
        logger.info("=" * 60)

        # Stop Spark session
        spark.stop()

        # Explicit success exit
        sys.exit(0)

    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        import traceback
        logger.error(traceback.format_exc())
        sys.exit(1)


if __name__ == "__main__":
    main()
