"""
Main Entry Point for Data Quality Pipeline
"""

import sys
import argparse
import logging
from pathlib import Path

from src.utils.logger import setup_logger
from src.utils.config_loader import ConfigLoader
from src.core.pipeline import DataQualityPipeline


def parse_args():
    """Parse command line arguments"""
    parser = argparse.ArgumentParser(
        description='Data Quality Pipeline - Docker + Ollama Architecture'
    )
    
    parser.add_argument(
        '--config',
        type=str,
        default='/app/config/pipeline_config.yaml',
        help='Path to configuration file (default: /app/config/pipeline_config.yaml)'
    )
    
    parser.add_argument(
        '--log-level',
        type=str,
        default='INFO',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
        help='Logging level (default: INFO)'
    )
    
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Validate configuration without running pipeline'
    )
    
    return parser.parse_args()


def main():
    """Main execution function"""
    
    # Parse arguments
    args = parse_args()
    
    # Setup logging
    logger = setup_logger(
        'DataQualityPipeline',
        log_level=args.log_level,
        log_file='/app/logs/pipeline.log'
    )
    
    logger.info("=" * 80)
    logger.info("DATA QUALITY PIPELINE - DOCKER + OLLAMA")
    logger.info("=" * 80)
    
    try:
        # Load configuration
        config = ConfigLoader.load_config(args.config)
        
        # Override log level from config if specified
        if 'logging' in config:
            log_level = config['logging'].get('level', args.log_level)
            logger.setLevel(getattr(logging, log_level.upper()))
        
        if args.dry_run:
            logger.info("✓ Dry run - configuration valid")
            logger.info(f"  Pipeline: {config.get('pipeline', {}).get('name', 'Unknown')}")
            logger.info(f"  Rules: {sum(len(v) for v in config.get('quality_rules', {}).values())}")
            logger.info(f"  LLM Enabled: {config.get('llm', {}).get('enabled', False)}")
            return 0
        
        # Initialize and run pipeline
        pipeline = DataQualityPipeline(config)
        result = pipeline.run()
        
        # Check result status
        if result.get('status') == 'success':
            logger.info("")
            logger.info("✓ PIPELINE COMPLETED SUCCESSFULLY")
            return 0
        else:
            logger.error(f"✗ PIPELINE FAILED: {result.get('error', 'Unknown error')}")
            return 1
            
    except FileNotFoundError as e:
        logger.error(f"Configuration file not found: {e}")
        return 1
    
    except Exception as e:
        logger.error(f"Pipeline execution failed: {e}", exc_info=True)
        return 1


if __name__ == '__main__':
    sys.exit(main())
