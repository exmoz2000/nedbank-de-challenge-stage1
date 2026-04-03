"""
Streaming Ingestion Module (Stage 3)
Stub implementation for future streaming pipeline.
"""

from pyspark.sql import SparkSession


class StreamIngestor:
    """
    Streaming ingestor for Stage 3.
    Currently a stub - full implementation in Stage 3.
    """

    def __init__(self, spark: SparkSession, config: dict, logger):
        self.spark = spark
        self.config = config
        self.logger = logger

    def start(self):
        """Start streaming ingestion (Stage 3 implementation)."""
        self.logger.info("Streaming ingestion not implemented in Stage 1")
        self.logger.info("This is a stub for Stage 3")
        pass

    def stop(self):
        """Stop streaming ingestion."""
        self.logger.info("Streaming stopped")
        pass
