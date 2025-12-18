"""
Quality Rules Engine
Declarative rule definitions and validators
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, List
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, when, isnan, isnull, trim, abs as spark_abs
import numpy as np


class QualityRule(ABC):
    """Base class for all quality rules"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.column = config.get('column')
        self.rule_name = config.get('rule')
        self.threshold = config.get('threshold', 1.0)
        self.severity = config.get('severity', 'medium')
        self.description = config.get('description', '')
    
    @abstractmethod
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        """Validate the rule against DataFrame"""
        pass
    
    def _calculate_pass_rate(self, total_count: int, passed_count: int) -> float:
        """Calculate pass rate percentage"""
        if total_count == 0:
            return 1.0
        return passed_count / total_count


class NotNullRule(QualityRule):
    """Check for null or empty values"""
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        total_count = df.count()
        
        # Count non-null and non-empty values
        passed_count = df.filter(
            (col(self.column).isNotNull()) & 
            (trim(col(self.column)) != "")
        ).count()
        
        pass_rate = self._calculate_pass_rate(total_count, passed_count)
        failed_count = total_count - passed_count
        
        return {
            'rule_name': f"{self.column}_{self.rule_name}",
            'column': self.column,
            'rule_type': 'completeness',
            'passed': pass_rate >= self.threshold,
            'pass_rate': pass_rate,
            'threshold': self.threshold,
            'total_records': total_count,
            'passed_records': passed_count,
            'failed_records': failed_count,
            'severity': self.severity,
            'message': f"{'PASS' if pass_rate >= self.threshold else 'FAIL'}: {passed_count}/{total_count} records complete",
            'description': self.description
        }


class GreaterThanRule(QualityRule):
    """Check if values are greater than threshold"""
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        value = self.config['value']
        total_count = df.count()
        
        passed_count = df.filter(col(self.column) > value).count()
        pass_rate = self._calculate_pass_rate(total_count, passed_count)
        failed_count = total_count - passed_count
        
        return {
            'rule_name': f"{self.column}_greater_than_{value}",
            'column': self.column,
            'rule_type': 'validity',
            'passed': pass_rate >= self.threshold,
            'pass_rate': pass_rate,
            'threshold': self.threshold,
            'total_records': total_count,
            'passed_records': passed_count,
            'failed_records': failed_count,
            'severity': self.severity,
            'message': f"{'PASS' if pass_rate >= self.threshold else 'FAIL'}: {passed_count}/{total_count} records > {value}",
            'description': self.description
        }


class GreaterThanOrEqualRule(QualityRule):
    """Check if values are greater than or equal to threshold"""
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        value = self.config['value']
        total_count = df.count()
        
        passed_count = df.filter(col(self.column) >= value).count()
        pass_rate = self._calculate_pass_rate(total_count, passed_count)
        failed_count = total_count - passed_count
        
        return {
            'rule_name': f"{self.column}_gte_{value}",
            'column': self.column,
            'rule_type': 'validity',
            'passed': pass_rate >= self.threshold,
            'pass_rate': pass_rate,
            'threshold': self.threshold,
            'total_records': total_count,
            'passed_records': passed_count,
            'failed_records': failed_count,
            'severity': self.severity,
            'message': f"{'PASS' if pass_rate >= self.threshold else 'FAIL'}: {passed_count}/{total_count} records >= {value}",
            'description': self.description
        }


class BetweenRule(QualityRule):
    """Check if values are within range"""
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        min_val = self.config['min_value']
        max_val = self.config['max_value']
        total_count = df.count()
        
        passed_count = df.filter(
            (col(self.column) >= min_val) & 
            (col(self.column) <= max_val)
        ).count()
        
        pass_rate = self._calculate_pass_rate(total_count, passed_count)
        failed_count = total_count - passed_count
        
        return {
            'rule_name': f"{self.column}_between_{min_val}_{max_val}",
            'column': self.column,
            'rule_type': 'validity',
            'passed': pass_rate >= self.threshold,
            'pass_rate': pass_rate,
            'threshold': self.threshold,
            'total_records': total_count,
            'passed_records': passed_count,
            'failed_records': failed_count,
            'severity': self.severity,
            'message': f"{'PASS' if pass_rate >= self.threshold else 'FAIL'}: {passed_count}/{total_count} records in range [{min_val}, {max_val}]",
            'description': self.description
        }


class InSetRule(QualityRule):
    """Check if values are in allowed set"""
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        allowed_values = self.config['allowed_values']
        total_count = df.count()
        
        passed_count = df.filter(col(self.column).isin(allowed_values)).count()
        pass_rate = self._calculate_pass_rate(total_count, passed_count)
        failed_count = total_count - passed_count
        
        return {
            'rule_name': f"{self.column}_in_set",
            'column': self.column,
            'rule_type': 'validity',
            'passed': pass_rate >= self.threshold,
            'pass_rate': pass_rate,
            'threshold': self.threshold,
            'total_records': total_count,
            'passed_records': passed_count,
            'failed_records': failed_count,
            'severity': self.severity,
            'message': f"{'PASS' if pass_rate >= self.threshold else 'FAIL'}: {passed_count}/{total_count} records in allowed set",
            'description': self.description
        }


class UniqueRule(QualityRule):
    """Check for duplicate values"""
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        total_count = df.count()
        unique_count = df.select(self.column).distinct().count()
        
        passed_count = unique_count
        pass_rate = self._calculate_pass_rate(total_count, passed_count)
        failed_count = total_count - unique_count
        
        return {
            'rule_name': f"{self.column}_unique",
            'column': self.column,
            'rule_type': 'uniqueness',
            'passed': pass_rate >= self.threshold,
            'pass_rate': pass_rate,
            'threshold': self.threshold,
            'total_records': total_count,
            'passed_records': passed_count,
            'failed_records': failed_count,
            'severity': self.severity,
            'message': f"{'PASS' if pass_rate >= self.threshold else 'FAIL'}: {failed_count} duplicates found",
            'description': self.description
        }


class CustomSQLRule(QualityRule):
    """Custom SQL expression validation"""
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        expression = self.config['expression']
        name = self.config['name']
        total_count = df.count()
        
        # Create temporary view for SQL
        df.createOrReplaceTempView("validation_table")
        
        passed_count = df.filter(expression).count()
        pass_rate = self._calculate_pass_rate(total_count, passed_count)
        failed_count = total_count - passed_count
        
        return {
            'rule_name': name,
            'column': 'multiple',
            'rule_type': 'consistency',
            'passed': pass_rate >= self.threshold,
            'pass_rate': pass_rate,
            'threshold': self.threshold,
            'total_records': total_count,
            'passed_records': passed_count,
            'failed_records': failed_count,
            'severity': self.severity,
            'message': f"{'PASS' if pass_rate >= self.threshold else 'FAIL'}: {passed_count}/{total_count} records satisfy condition",
            'description': self.description
        }


class IQROutlierRule(QualityRule):
    """Detect outliers using Interquartile Range method"""
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        iqr_multiplier = self.config.get('iqr_multiplier', 1.5)
        total_count = df.count()
        
        # Calculate quartiles
        quantiles = df.approxQuantile(self.column, [0.25, 0.75], 0.01)
        q1, q3 = quantiles[0], quantiles[1]
        iqr = q3 - q1
        
        lower_bound = q1 - (iqr_multiplier * iqr)
        upper_bound = q3 + (iqr_multiplier * iqr)
        
        # Count values within bounds (non-outliers)
        passed_count = df.filter(
            (col(self.column) >= lower_bound) & 
            (col(self.column) <= upper_bound)
        ).count()
        
        pass_rate = self._calculate_pass_rate(total_count, passed_count)
        failed_count = total_count - passed_count
        
        return {
            'rule_name': f"{self.column}_iqr_outliers",
            'column': self.column,
            'rule_type': 'statistical',
            'passed': True,  # Outlier detection always passes, just flags
            'pass_rate': pass_rate,
            'threshold': self.threshold,
            'total_records': total_count,
            'passed_records': passed_count,
            'failed_records': failed_count,
            'severity': self.severity,
            'message': f"INFO: {failed_count} outliers detected (bounds: [{lower_bound:.2f}, {upper_bound:.2f}])",
            'description': self.description,
            'statistics': {
                'q1': q1,
                'q3': q3,
                'iqr': iqr,
                'lower_bound': lower_bound,
                'upper_bound': upper_bound,
                'outlier_count': failed_count
            }
        }


class QualityRuleFactory:
    """Factory for creating quality rule instances"""
    
    RULE_MAPPING = {
        'not_null': NotNullRule,
        'greater_than': GreaterThanRule,
        'greater_than_or_equal': GreaterThanOrEqualRule,
        'between': BetweenRule,
        'in_set': InSetRule,
        'unique': UniqueRule,
        'custom_sql': CustomSQLRule,
        'iqr_outliers': IQROutlierRule
    }
    
    @classmethod
    def create_rule(cls, config: Dict[str, Any]) -> QualityRule:
        """Create a rule instance from configuration"""
        rule_type = config.get('rule')
        
        if rule_type not in cls.RULE_MAPPING:
            raise ValueError(f"Unknown rule type: {rule_type}")
        
        rule_class = cls.RULE_MAPPING[rule_type]
        return rule_class(config)
    
    @classmethod
    def create_rules_from_config(cls, config: Dict[str, Any]) -> List[QualityRule]:
        """Create all rules from configuration"""
        rules = []
        
        quality_rules = config.get('quality_rules', {})
        
        # Completeness rules
        for rule_config in quality_rules.get('completeness', []):
            rules.append(cls.create_rule(rule_config))
        
        # Validity rules
        for rule_config in quality_rules.get('validity', []):
            rules.append(cls.create_rule(rule_config))
        
        # Uniqueness rules
        for rule_config in quality_rules.get('uniqueness', []):
            rules.append(cls.create_rule(rule_config))
        
        # Consistency rules
        for rule_config in quality_rules.get('consistency', []):
            rules.append(cls.create_rule(rule_config))
        
        # Statistical rules
        for rule_config in quality_rules.get('statistical', []):
            rules.append(cls.create_rule(rule_config))
        
        return rules
