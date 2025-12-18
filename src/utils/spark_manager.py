"""
Spark Session Manager
"""

import logging
from typing import Dict, Any
from pyspark.sql import SparkSession


logger = logging.getLogger(__name__)


class SparkManager:
    """Manage Spark session creation and configuration"""
    
    @staticmethod
    def create_spark_session(config: Dict[str, Any]) -> SparkSession:
        """Create and configure Spark session"""
        
        app_name = config.get('app_name', 'DataQualityPipeline')
        master = config.get('master', 'local[*]')
        spark_config = config.get('config', {})
        
        logger.info(f"Creating Spark session: {app_name}")
        
        builder = SparkSession.builder \
            .appName(app_name) \
            .master(master)
        
        # Apply configurations
        for key, value in spark_config.items():
            builder = builder.config(key, value)
        
        spark = builder.getOrCreate()
        
        # Set log level
        spark.sparkContext.setLogLevel("WARN")
        
        logger.info(f"✓ Spark session created - Master: {master}")
        logger.info(f"  Spark version: {spark.version}")
        logger.info(f"  Available cores: {spark.sparkContext.defaultParallelism}")
        
        return spark
    
    @staticmethod
    def stop_spark_session(spark: SparkSession):
        """Stop Spark session"""
        if spark:
            spark.stop()
            logger.info("✓ Spark session stopped")
