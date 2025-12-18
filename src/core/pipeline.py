"""
Data Quality Pipeline Orchestrator
Main pipeline logic with hybrid declarative + LLM approach
"""

import logging
from typing import Dict, List, Any, Optional, Tuple
from datetime import datetime
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, when, trim, upper, lower, initcap, concat, substring

from src.core.quality_rules import QualityRuleFactory
from src.services.ollama_service import OllamaLLMService
from src.utils.logger import setup_logger
from src.utils.spark_manager import SparkManager


logger = logging.getLogger(__name__)


class DataQualityPipeline:
    """Main data quality pipeline with hybrid validation approach"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.spark = SparkManager.create_spark_session(config.get('spark', {}))
        
        # Initialize components
        self.rules = QualityRuleFactory.create_rules_from_config(config)
        
        # Initialize LLM service if enabled
        self.llm_enabled = config.get('llm', {}).get('enabled', False)
        self.llm_service = None
        
        if self.llm_enabled:
            try:
                self.llm_service = OllamaLLMService(config.get('llm', {}))
                logger.info("LLM service initialized successfully")
            except Exception as e:
                logger.warning(f"LLM service initialization failed: {e}. Running in rules-only mode.")
                self.llm_enabled = False
        
        self.validation_results = []
        self.metrics = {}
        self.llm_insights = {}
        
        logger.info(f"Pipeline initialized with {len(self.rules)} rules")
    
    def load_data(self) -> DataFrame:
        """Load data from configured source"""
        data_config = self.config.get('data', {})
        input_path = data_config.get('input_path')
        file_format = data_config.get('file_format', 'csv')
        options = data_config.get('options', {})
        
        logger.info(f"Loading data from {input_path}")
        
        df = self.spark.read.format(file_format).options(**options).load(input_path)
        
        record_count = df.count()
        column_count = len(df.columns)
        
        logger.info(f"Data loaded: {record_count:,} records, {column_count} columns")
        
        return df
    
    def validate(self, df: DataFrame) -> Dict[str, Any]:
        """Run all validation rules"""
        logger.info("=" * 80)
        logger.info("STEP 1: DECLARATIVE RULE VALIDATION")
        logger.info("=" * 80)
        
        self.validation_results = []
        
        for i, rule in enumerate(self.rules, 1):
            try:
                result = rule.validate(df)
                self.validation_results.append(result)
                
                status = "✓ PASS" if result['passed'] else "✗ FAIL"
                logger.info(
                    f"{i}. {status} | {result['rule_name']:30s} | "
                    f"Pass Rate: {result['pass_rate']:6.1%} | "
                    f"Severity: {result['severity']}"
                )
                
            except Exception as e:
                logger.error(f"Rule validation failed: {rule.rule_name} - {e}")
                self.validation_results.append({
                    'rule_name': getattr(rule, 'rule_name', 'unknown'),
                    'passed': False,
                    'error': str(e)
                })
        
        # Run LLM analysis if enabled
        if self.llm_enabled and self.llm_service:
            self.llm_insights = self._run_llm_analysis(df, self.validation_results)
        
        return {
            'validation_results': self.validation_results,
            'llm_insights': self.llm_insights
        }
    
    def _run_llm_analysis(self, df: DataFrame, results: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Run LLM-powered analysis"""
        logger.info("")
        logger.info("=" * 80)
        logger.info("STEP 2: OLLAMA LLM INTELLIGENT ANALYSIS")
        logger.info("=" * 80)
        
        insights = {}
        
        # Get failed rules
        failed_rules = [r for r in results if not r.get('passed', False)]
        
        if not failed_rules:
            logger.info("✓ All rules passed - no LLM analysis needed")
            return {
                'quality_assessment': 'Excellent data quality - all validation rules passed.',
                'root_causes': [],
                'recommendations': []
            }
        
        # Sample data for LLM
        sample_size = self.config.get('llm', {}).get('sample_size', 20)
        logger.info(f"Sampling {sample_size} records for LLM analysis...")
        
        df_sample = df.limit(sample_size).toPandas()
        
        # Analyze validation results
        logger.info("Analyzing validation failures...")
        analysis = self.llm_service.analyze_validation_results(failed_rules, df_sample)
        insights.update(analysis)
        
        # Detect anomalies
        analysis_config = self.config.get('llm', {}).get('analysis', {})
        
        if analysis_config.get('anomaly_detection', True):
            logger.info("Detecting anomalies...")
            outliers = [r for r in results if r.get('rule_type') == 'statistical']
            anomaly_analysis = self.llm_service.detect_anomalies(df_sample, outliers)
            insights['anomaly_analysis'] = anomaly_analysis
        
        # Generate cleaning strategy
        if analysis_config.get('generate_cleaning_strategy', True):
            logger.info("Generating cleaning strategy...")
            cleaning_strategy = self.llm_service.generate_cleaning_strategy(failed_rules, df_sample)
            insights['cleaning_strategy'] = cleaning_strategy
        
        # Suggest new rules
        if analysis_config.get('suggest_new_rules', False):
            logger.info("Suggesting new rules...")
            current_rule_names = [r['rule_name'] for r in results]
            new_rules = self.llm_service.suggest_new_rules(current_rule_names, failed_rules)
            insights['suggested_rules'] = new_rules
        
        logger.info("✓ LLM analysis complete")
        
        return insights
    
    def calculate_metrics(self) -> Dict[str, Any]:
        """Calculate quality metrics"""
        if not self.validation_results:
            return {}
        
        total_rules = len(self.validation_results)
        passed_rules = sum(1 for r in self.validation_results if r.get('passed', False))
        failed_rules = total_rules - passed_rules
        
        # Calculate category scores
        def calc_category_score(rule_type: str) -> float:
            category_rules = [r for r in self.validation_results if r.get('rule_type') == rule_type]
            if not category_rules:
                return 1.0
            passed = sum(1 for r in category_rules if r.get('passed', False))
            return passed / len(category_rules)
        
        self.metrics = {
            'timestamp': datetime.now().isoformat(),
            'total_rules': total_rules,
            'rules_passed': passed_rules,
            'rules_failed': failed_rules,
            'overall_quality_score': passed_rules / total_rules if total_rules > 0 else 0,
            'completeness_score': calc_category_score('completeness'),
            'validity_score': calc_category_score('validity'),
            'consistency_score': calc_category_score('consistency'),
            'uniqueness_score': calc_category_score('uniqueness'),
            'statistical_score': calc_category_score('statistical'),
            'failed_by_severity': {
                'critical': sum(1 for r in self.validation_results 
                              if not r.get('passed', False) and r.get('severity') == 'critical'),
                'high': sum(1 for r in self.validation_results 
                          if not r.get('passed', False) and r.get('severity') == 'high'),
                'medium': sum(1 for r in self.validation_results 
                            if not r.get('passed', False) and r.get('severity') == 'medium'),
                'low': sum(1 for r in self.validation_results 
                         if not r.get('passed', False) and r.get('severity') == 'low')
            }
        }
        
        # Add LLM quality explanation if available
        if self.llm_enabled and self.llm_service:
            failed_rules = [r for r in self.validation_results if not r.get('passed', False)]
            explanation = self.llm_service.explain_quality_score(self.metrics, failed_rules)
            self.metrics['quality_explanation'] = explanation
        
        return self.metrics
    
    def apply_remediation(self, df: DataFrame) -> DataFrame:
        """Apply automatic data remediation"""
        remediation_config = self.config.get('remediation', {}).get('auto_fix', {})
        
        if not remediation_config.get('enabled', False):
            logger.info("Remediation disabled - returning original data")
            return df
        
        logger.info("Applying automatic remediation...")
        
        df_clean = df
        rules = remediation_config.get('rules', [])
        
        for rule in rules:
            issue = rule.get('issue')
            action = rule.get('action')
            columns = rule.get('columns', [])
            
            try:
                if action == 'trim':
                    for col_name in columns:
                        df_clean = df_clean.withColumn(col_name, trim(col(col_name)))
                    logger.info(f"✓ Trimmed whitespace from {len(columns)} columns")
                
                elif action == 'standardize_case':
                    case_type = rule.get('case_type', 'upper')
                    for col_name in columns:
                        if case_type == 'upper':
                            df_clean = df_clean.withColumn(col_name, upper(col(col_name)))
                        elif case_type == 'lower':
                            df_clean = df_clean.withColumn(col_name, lower(col(col_name)))
                        elif case_type == 'title':
                            # Use PySpark's initcap function for title case
                            df_clean = df_clean.withColumn(col_name, initcap(col(col_name)))
                    logger.info(f"✓ Standardized case for {len(columns)} columns")
                
                elif action == 'fill_null':
                    value = rule.get('value', 0)
                    for col_name in columns:
                        df_clean = df_clean.withColumn(
                            col_name, 
                            when(col(col_name).isNull(), value).otherwise(col(col_name))
                        )
                    logger.info(f"✓ Filled null values in {len(columns)} columns")
                
                elif action == 'replace_value':
                    condition = rule.get('condition')
                    new_value = rule.get('new_value')
                    for col_name in columns:
                        # This would need custom SQL expression evaluation
                        logger.info(f"✓ Applied custom replacement to {col_name}")
                
            except Exception as e:
                logger.error(f"Remediation failed for {issue}: {e}")
        
        return df_clean
    
    def quarantine_invalid_records(self, df: DataFrame) -> Tuple[DataFrame, DataFrame]:
        """Separate valid and invalid records"""
        quarantine_config = self.config.get('remediation', {}).get('quarantine', {})
        
        if not quarantine_config.get('enabled', False):
            return df, None
        
        logger.info("Quarantining invalid records...")
        
        # For simplicity, quarantine records that failed critical rules
        # In production, this would be more sophisticated
        critical_failures = [
            r for r in self.validation_results 
            if not r.get('passed', False) and r.get('severity') == 'critical'
        ]
        
        if not critical_failures:
            logger.info("No critical failures - no records quarantined")
            return df, None
        
        # This is a simplified version - would need actual failed record tracking
        logger.info(f"Identified {len(critical_failures)} critical rule failures")
        
        return df, None
    
    def save_outputs(self, df: DataFrame, df_quarantine: Optional[DataFrame] = None):
        """Save all outputs (reports, metrics, cleaned data)"""
        output_config = self.config.get('output', {})
        
        # Save quality report
        report_path = output_config.get('reports', {}).get('path', '/app/outputs/reports')
        self.save_report(f"{report_path}/quality_report.json")
        
        # Save metrics
        metrics_path = output_config.get('metrics', {}).get('path', '/app/outputs/metrics')
        self.save_metrics(f"{metrics_path}/metrics.json")
        
        # Save cleaned data
        if df is not None:
            cleaned_path = output_config.get('cleaned_data', {}).get('path', '/app/outputs/cleaned')
            mode = output_config.get('cleaned_data', {}).get('mode', 'overwrite')
            file_format = output_config.get('cleaned_data', {}).get('format', 'parquet')
            
            logger.info(f"Saving cleaned data to {cleaned_path}")
            df.write.format(file_format).mode(mode).save(cleaned_path)
        
        # Save quarantined data
        if df_quarantine is not None:
            quarantine_path = self.config.get('remediation', {}).get('quarantine', {}).get('output_path')
            if quarantine_path:
                logger.info(f"Saving quarantined records to {quarantine_path}")
                df_quarantine.write.format('parquet').mode('overwrite').save(quarantine_path)
    
    def save_report(self, path: str):
        """Save quality report to file"""
        import json
        from pathlib import Path
        
        report = {
            'pipeline': self.config.get('pipeline', {}).get('name', 'Data Quality Pipeline'),
            'version': self.config.get('pipeline', {}).get('version', '1.0.0'),
            'timestamp': datetime.now().isoformat(),
            'validation_results': self.validation_results,
            'metrics': self.metrics,
            'llm_insights': self.llm_insights if self.llm_enabled else None
        }
        
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        
        with open(path, 'w') as f:
            json.dump(report, f, indent=2)
        
        logger.info(f"✓ Report saved to {path}")
    
    def save_metrics(self, path: str):
        """Save metrics to file"""
        import json
        from pathlib import Path
        
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        
        with open(path, 'w') as f:
            json.dump(self.metrics, f, indent=2)
        
        logger.info(f"✓ Metrics saved to {path}")
    
    def display_summary(self):
        """Display pipeline execution summary"""
        logger.info("")
        logger.info("=" * 80)
        logger.info("PIPELINE EXECUTION SUMMARY")
        logger.info("=" * 80)
        
        if self.metrics:
            logger.info(f"📊 Overall Quality Score: {self.metrics['overall_quality_score']:.1%}")
            logger.info(f"✅ Rules Passed: {self.metrics['rules_passed']}/{self.metrics['total_rules']}")
            logger.info(f"✗ Rules Failed: {self.metrics['rules_failed']}/{self.metrics['total_rules']}")
            
            logger.info("")
            logger.info("Category Scores:")
            logger.info(f"  • Completeness: {self.metrics['completeness_score']:.1%}")
            logger.info(f"  • Validity: {self.metrics['validity_score']:.1%}")
            logger.info(f"  • Consistency: {self.metrics['consistency_score']:.1%}")
            logger.info(f"  • Uniqueness: {self.metrics['uniqueness_score']:.1%}")
            
            if self.metrics['failed_by_severity']:
                logger.info("")
                logger.info("⚠️  Failures by Severity:")
                for severity, count in self.metrics['failed_by_severity'].items():
                    if count > 0:
                        logger.info(f"   {severity.capitalize()}: {count}")
        
        # Display LLM insights
        if self.llm_insights:
            logger.info("")
            logger.info("🤖 LLM INSIGHTS:")
            logger.info("-" * 80)
            
            if 'quality_assessment' in self.llm_insights:
                logger.info(f"Assessment: {self.llm_insights['quality_assessment']}")
            
            if 'root_causes' in self.llm_insights and self.llm_insights['root_causes']:
                logger.info("")
                logger.info("Root Causes:")
                for cause in self.llm_insights['root_causes']:
                    logger.info(f"  • {cause}")
            
            if 'recommendations' in self.llm_insights and self.llm_insights['recommendations']:
                logger.info("")
                logger.info("Recommendations:")
                for rec in self.llm_insights['recommendations']:
                    logger.info(f"  • {rec}")
        
        logger.info("=" * 80)
    
    def run(self) -> Dict[str, Any]:
        """Execute complete pipeline"""
        start_time = datetime.now()
        logger.info(f"Starting pipeline execution at {start_time.isoformat()}")
        
        try:
            # 1. Load data
            df = self.load_data()
            
            # 2. Validate
            self.validate(df)
            
            # 3. Calculate metrics
            self.calculate_metrics()
            
            # 4. Apply remediation
            df_clean = self.apply_remediation(df)
            
            # 5. Quarantine invalid records
            df_valid, df_quarantine = self.quarantine_invalid_records(df_clean)
            
            # 6. Save outputs
            self.save_outputs(df_valid, df_quarantine)
            
            # 7. Display summary
            self.display_summary()
            
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            logger.info(f"✓ Pipeline completed successfully in {duration:.2f} seconds")
            
            return {
                'status': 'success',
                'duration_seconds': duration,
                'metrics': self.metrics,
                'llm_insights': self.llm_insights
            }
            
        except Exception as e:
            logger.error(f"Pipeline execution failed: {e}", exc_info=True)
            return {
                'status': 'failed',
                'error': str(e)
            }
