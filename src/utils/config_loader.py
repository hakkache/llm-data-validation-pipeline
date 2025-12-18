"""
Configuration Loader
"""

import yaml
import logging
from pathlib import Path
from typing import Dict, Any


logger = logging.getLogger(__name__)


class ConfigLoader:
    """Load and validate pipeline configuration"""
    
    @staticmethod
    def load_config(config_path: str) -> Dict[str, Any]:
        """Load configuration from YAML file"""
        
        config_file = Path(config_path)
        
        if not config_file.exists():
            raise FileNotFoundError(f"Configuration file not found: {config_path}")
        
        logger.info(f"Loading configuration from {config_path}")
        
        with open(config_file, 'r') as f:
            config = yaml.safe_load(f)
        
        # Validate required sections
        ConfigLoader._validate_config(config)
        
        logger.info("✓ Configuration loaded successfully")
        
        return config
    
    @staticmethod
    def _validate_config(config: Dict[str, Any]):
        """Validate configuration structure"""
        
        required_sections = ['pipeline', 'data', 'quality_rules']
        
        for section in required_sections:
            if section not in config:
                raise ValueError(f"Missing required configuration section: {section}")
        
        # Validate data section
        if 'input_path' not in config['data']:
            raise ValueError("Missing required field: data.input_path")
        
        # Validate quality rules
        if not config['quality_rules']:
            logger.warning("No quality rules defined in configuration")
