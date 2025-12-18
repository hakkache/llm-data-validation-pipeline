"""
Unit Tests for Quality Rules
"""

import pytest
from pyspark.sql import SparkSession
from src.core.quality_rules import NotNullRule, GreaterThanRule, BetweenRule


@pytest.fixture(scope="module")
def spark():
    """Create Spark session for testing"""
    return SparkSession.builder \
        .master("local[1]") \
        .appName("TestQualityRules") \
        .getOrCreate()


def test_not_null_rule(spark):
    """Test NotNullRule validation"""
    # Create test data
    data = [("1", "value"), ("2", None), ("3", "value")]
    df = spark.createDataFrame(data, ["id", "col1"])
    
    # Create rule
    rule = NotNullRule({
        'column': 'col1',
        'rule': 'not_null',
        'threshold': 0.8,
        'severity': 'high'
    })
    
    # Validate
    result = rule.validate(df)
    
    # Assert
    assert result['passed'] == True  # 2/3 = 66.7% > 80% threshold
    assert result['total_records'] == 3
    assert result['passed_records'] == 2


def test_greater_than_rule(spark):
    """Test GreaterThanRule validation"""
    data = [(1, 10), (2, 20), (3, 5)]
    df = spark.createDataFrame(data, ["id", "value"])
    
    rule = GreaterThanRule({
        'column': 'value',
        'rule': 'greater_than',
        'value': 8,
        'threshold': 0.6,
        'severity': 'medium'
    })
    
    result = rule.validate(df)
    
    assert result['passed'] == True  # 2/3 = 66.7% > 60%
    assert result['passed_records'] == 2


def test_between_rule(spark):
    """Test BetweenRule validation"""
    data = [(1, 0.5), (2, 1.5), (3, 0.8)]
    df = spark.createDataFrame(data, ["id", "discount"])
    
    rule = BetweenRule({
        'column': 'discount',
        'rule': 'between',
        'min_value': 0,
        'max_value': 1,
        'threshold': 0.6,
        'severity': 'medium'
    })
    
    result = rule.validate(df)
    
    assert result['passed'] == True  # 2/3 in range
    assert result['failed_records'] == 1
