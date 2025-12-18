"""
Ollama LLM Service
Integration with local Ollama for intelligent data quality analysis
"""

import json
import logging
from typing import Dict, List, Any, Optional
import ollama
from time import sleep


logger = logging.getLogger(__name__)


class OllamaLLMService:
    """Service for interacting with Ollama LLM"""
    
    def __init__(self, config: Dict[str, Any]):
        self.host = config.get('host', 'http://localhost:11434')
        self.model = config.get('model', 'llama3.1:8b')
        self.temperature = config.get('temperature', 0.1)
        self.timeout = config.get('timeout', 120)
        self.max_retries = config.get('max_retries', 3)
        
        # Set Ollama host
        ollama.Client(host=self.host)
        
        logger.info(f"Initialized Ollama LLM Service - Model: {self.model}, Host: {self.host}")
        
        # Ensure model is available
        self._ensure_model_available()
    
    def _ensure_model_available(self):
        """Pull model if not available"""
        try:
            models = ollama.list()
            model_names = [m['name'] for m in models.get('models', [])]
            
            if self.model not in model_names:
                logger.info(f"Pulling model {self.model}...")
                ollama.pull(self.model)
                logger.info(f"Model {self.model} pulled successfully")
            else:
                logger.info(f"Model {self.model} is available")
                
        except Exception as e:
            logger.warning(f"Could not verify model availability: {e}")
    
    def _call_ollama(self, prompt: str, system_prompt: str = None) -> str:
        """Call Ollama with retry logic"""
        for attempt in range(self.max_retries):
            try:
                messages = []
                
                if system_prompt:
                    messages.append({
                        'role': 'system',
                        'content': system_prompt
                    })
                
                messages.append({
                    'role': 'user',
                    'content': prompt
                })
                
                response = ollama.chat(
                    model=self.model,
                    messages=messages,
                    options={
                        'temperature': self.temperature,
                        'num_predict': 2048
                    }
                )
                
                return response['message']['content']
                
            except Exception as e:
                logger.error(f"Ollama call failed (attempt {attempt + 1}/{self.max_retries}): {e}")
                if attempt < self.max_retries - 1:
                    sleep(2 ** attempt)  # Exponential backoff
                else:
                    raise
    
    def analyze_validation_results(
        self, 
        failed_rules: List[Dict[str, Any]], 
        sample_data: Any
    ) -> Dict[str, Any]:
        """Analyze validation failures and provide insights"""
        
        if not failed_rules:
            return {
                'quality_assessment': 'All validation rules passed successfully.',
                'root_causes': [],
                'hidden_issues': [],
                'recommendations': ['Continue monitoring data quality metrics.']
            }
        
        # Prepare failure summary
        failures_summary = "\n".join([
            f"- {rule['rule_name']}: {rule.get('failed_records', 'N/A')} failures ({rule.get('pass_rate', 0):.1%} pass rate), "
            f"Severity: {rule.get('severity', 'unknown')}, Message: {rule.get('message', 'No message')}"
            for rule in failed_rules
        ])
        
        # Prepare sample data summary
        sample_summary = self._prepare_sample_summary(sample_data)
        
        system_prompt = """You are a data quality expert analyzing validation failures in an e-commerce dataset.
Provide actionable insights in a structured format."""
        
        prompt = f"""Analyze these data quality validation failures:

FAILED RULES:
{failures_summary}

SAMPLE DATA (first 5 records):
{sample_summary}

Provide analysis in this JSON format:
{{
    "quality_assessment": "Overall assessment of data quality issues",
    "root_causes": ["Root cause 1", "Root cause 2", ...],
    "hidden_issues": ["Potential issue 1", "Potential issue 2", ...],
    "recommendations": ["Actionable recommendation 1", "Recommendation 2", ...]
}}

Focus on business impact and actionable insights."""
        
        try:
            response = self._call_ollama(prompt, system_prompt)
            
            # Try to parse JSON response
            try:
                # Extract JSON from response (handle markdown code blocks)
                json_str = response
                if '```json' in response:
                    json_str = response.split('```json')[1].split('```')[0].strip()
                elif '```' in response:
                    json_str = response.split('```')[1].split('```')[0].strip()
                
                result = json.loads(json_str)
                return result
            except json.JSONDecodeError:
                # Fallback: parse plain text response
                return {
                    'quality_assessment': response.split('\n')[0],
                    'root_causes': [line for line in response.split('\n') if 'cause' in line.lower()],
                    'hidden_issues': [line for line in response.split('\n') if 'issue' in line.lower()],
                    'recommendations': [line for line in response.split('\n') if 'recommend' in line.lower()]
                }
                
        except Exception as e:
            logger.error(f"LLM analysis failed: {e}")
            return {
                'quality_assessment': f'Analysis failed: {str(e)}',
                'root_causes': [],
                'hidden_issues': [],
                'recommendations': ['Review validation failures manually']
            }
    
    def detect_anomalies(
        self, 
        df_sample: Any, 
        outliers: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Detect anomalies and provide business context"""
        
        if not outliers:
            return {
                'anomaly_summary': 'No statistical outliers detected.',
                'business_context': 'Data distribution appears normal.',
                'risk_assessment': 'Low risk'
            }
        
        outliers_summary = "\n".join([
            f"- {o['column']}: {o.get('statistics', {}).get('outlier_count', 0)} outliers "
            f"(bounds: [{o.get('statistics', {}).get('lower_bound', 0):.2f}, "
            f"{o.get('statistics', {}).get('upper_bound', 0):.2f}])"
            for o in outliers
        ])
        
        system_prompt = """You are a data analyst specializing in anomaly detection for e-commerce data.
Provide business context for statistical outliers."""
        
        prompt = f"""Analyze these statistical outliers in e-commerce transaction data:

OUTLIERS DETECTED:
{outliers_summary}

Provide analysis in JSON format:
{{
    "anomaly_summary": "Summary of anomalies found",
    "business_context": "Why these outliers might occur (fraud, luxury items, errors, etc.)",
    "risk_assessment": "Low/Medium/High risk level",
    "investigation_steps": ["Step 1", "Step 2", ...]
}}"""
        
        try:
            response = self._call_ollama(prompt, system_prompt)
            
            try:
                json_str = response
                if '```json' in response:
                    json_str = response.split('```json')[1].split('```')[0].strip()
                elif '```' in response:
                    json_str = response.split('```')[1].split('```')[0].strip()
                
                return json.loads(json_str)
            except json.JSONDecodeError:
                return {
                    'anomaly_summary': response.split('\n')[0],
                    'business_context': response,
                    'risk_assessment': 'Medium',
                    'investigation_steps': []
                }
                
        except Exception as e:
            logger.error(f"Anomaly detection failed: {e}")
            return {
                'anomaly_summary': f'Detection failed: {str(e)}',
                'business_context': 'Manual review required',
                'risk_assessment': 'Unknown'
            }
    
    def generate_cleaning_strategy(
        self, 
        failed_rules: List[Dict[str, Any]], 
        sample_data: Any
    ) -> Dict[str, Any]:
        """Generate data cleaning strategy with PySpark code"""
        
        if not failed_rules:
            return {
                'strategy': 'No cleaning required',
                'pyspark_code': '# No cleaning needed',
                'explanation': 'All validation rules passed'
            }
        
        failures_summary = "\n".join([
            f"- {rule['rule_name']}: {rule['message']}"
            for rule in failed_rules
        ])
        
        system_prompt = """You are a PySpark data engineering expert.
Generate working PySpark code to fix data quality issues."""
        
        prompt = f"""Generate a data cleaning strategy for these failures:

FAILURES:
{failures_summary}

Provide response in JSON format:
{{
    "strategy": "High-level cleaning strategy",
    "pyspark_code": "Working PySpark code to fix issues",
    "explanation": "Step-by-step explanation of the cleaning logic"
}}

Use PySpark DataFrame API (withColumn, when, etc.)."""
        
        try:
            response = self._call_ollama(prompt, system_prompt)
            
            try:
                json_str = response
                if '```json' in response:
                    json_str = response.split('```json')[1].split('```')[0].strip()
                elif '```' in response:
                    json_str = response.split('```')[1].split('```')[0].strip()
                
                return json.loads(json_str)
            except json.JSONDecodeError:
                return {
                    'strategy': 'Review failures manually',
                    'pyspark_code': '# Code generation failed\n# ' + response[:200],
                    'explanation': response
                }
                
        except Exception as e:
            logger.error(f"Cleaning strategy generation failed: {e}")
            return {
                'strategy': f'Generation failed: {str(e)}',
                'pyspark_code': '# Manual intervention required',
                'explanation': 'LLM service unavailable'
            }
    
    def explain_quality_score(
        self, 
        metrics: Dict[str, Any], 
        failed_rules: List[Dict[str, Any]]
    ) -> str:
        """Generate natural language explanation of quality score"""
        
        prompt = f"""Explain this data quality score to business stakeholders:

METRICS:
- Overall Quality Score: {metrics.get('overall_quality_score', 0):.1%}
- Completeness Score: {metrics.get('completeness_score', 0):.1%}
- Validity Score: {metrics.get('validity_score', 0):.1%}
- Consistency Score: {metrics.get('consistency_score', 0):.1%}
- Uniqueness Score: {metrics.get('uniqueness_score', 0):.1%}
- Total Rules: {metrics.get('total_rules', 0)}
- Failed Rules: {metrics.get('rules_failed', 0)}

Provide a concise (2-3 sentences) executive summary suitable for non-technical stakeholders."""
        
        try:
            return self._call_ollama(prompt)
        except Exception as e:
            logger.error(f"Quality score explanation failed: {e}")
            return f"Overall quality score: {metrics.get('overall_quality_score', 0):.1%}. Review detailed report for specifics."
    
    def suggest_new_rules(
        self, 
        current_rules: List[str], 
        failed_patterns: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Suggest new validation rules based on patterns"""
        
        prompt = f"""Based on current validation rules and failure patterns, suggest new rules:

CURRENT RULES:
{chr(10).join(['- ' + r for r in current_rules[:10]])}

FAILURE PATTERNS:
{chr(10).join([f"- {p['rule_name']}: {p['message']}" for p in failed_patterns[:5]])}

Suggest 3-5 new validation rules in JSON format:
[
    {{
        "rule_name": "suggested_rule_1",
        "column": "column_name",
        "rule_type": "validity/consistency/completeness",
        "rationale": "Why this rule would help"
    }}
]"""
        
        try:
            response = self._call_ollama(prompt)
            
            try:
                json_str = response
                if '```json' in response:
                    json_str = response.split('```json')[1].split('```')[0].strip()
                elif '```' in response:
                    json_str = response.split('```')[1].split('```')[0].strip()
                
                return json.loads(json_str)
            except json.JSONDecodeError:
                return []
                
        except Exception as e:
            logger.error(f"Rule suggestion failed: {e}")
            return []
    
    def _prepare_sample_summary(self, sample_data: Any) -> str:
        """Prepare sample data summary for LLM"""
        try:
            if hasattr(sample_data, 'to_dict'):
                # pandas DataFrame
                return sample_data.head(5).to_string()
            elif hasattr(sample_data, 'toPandas'):
                # PySpark DataFrame
                return sample_data.limit(5).toPandas().to_string()
            else:
                return str(sample_data)[:500]
        except Exception as e:
            logger.warning(f"Could not prepare sample summary: {e}")
            return "Sample data unavailable"
