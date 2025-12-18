# 🐳 Data Quality Pipeline - Docker + Ollama

**Modern, Self-Contained Data Quality Framework**

A production-ready data quality pipeline combining:
- ⚡ **Declarative Spark Rules**: Fast, scalable validations
- 🤖 **Ollama LLM**: Local AI-powered insights (no API costs!)
- 🐳 **Docker**: Fully containerized, reproducible environment

## 🏗️ Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                    Docker Compose Environment                     │
│                                                                    │
│  ┌─────────────────┐                  ┌────────────────────────┐ │
│  │  Ollama Service │◄─────────────────┤  Data Quality Pipeline │ │
│  │  (LLM Engine)   │  API Calls       │  (PySpark + Python)    │ │
│  │                 │                  │                        │ │
│  │  • Llama 3.1    │                  │  • Rule Validation     │ │
│  │  • Local GPU    │                  │  • LLM Analysis        │ │
│  │  • No API keys  │                  │  • Auto-Remediation    │ │
│  └─────────────────┘                  └────────────────────────┘ │
│                                                                    │
│  ┌──────────────────────────────────────────────────────────────┐ │
│  │  Shared Volumes                                              │ │
│  │  • data/      - Input CSV files                             │ │
│  │  • outputs/   - Reports, metrics, cleaned data              │ │
│  │  • logs/      - Pipeline execution logs                     │ │
│  └──────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────┘
```

## 📦 Project Structure

```
DataQuality/
├── docker-compose.yml           # 🐳 Multi-container orchestration
├── Dockerfile                   # 📦 Pipeline container image
├── requirements.txt             # 🐍 Python dependencies
├── main.py                      # 🚀 Entry point
│
├── src/
│   ├── core/
│   │   ├── quality_rules.py     # ⚙️ Rule engine (declarative)
│   │   └── pipeline.py          # 🔧 Main orchestrator
│   ├── services/
│   │   └── ollama_service.py    # 🤖 LLM integration
│   └── utils/
│       ├── logger.py            # 📝 Colored logging
│       ├── spark_manager.py     # ⚡ Spark session management
│       └── config_loader.py     # ⚙️ YAML config loader
│
├── config/
│   └── pipeline_config.yaml     # 📋 Quality rules + settings
│
├── data/
│   └── Amazon.csv               # 📊 Your data (mounted volume)
│
├── outputs/
│   ├── reports/                 # 📄 JSON reports
│   ├── metrics/                 # 📈 Quality metrics
│   ├── cleaned/                 # ✨ Cleaned data (Parquet)
│   └── quarantine/              # 🚨 Invalid records
│
└── logs/
    └── pipeline.log             # 📋 Execution logs
```

## 🚀 Quick Start

### Prerequisites

- Docker Desktop installed and running
- 8GB RAM minimum (16GB recommended for LLM)
- 20GB disk space

### 1. Start Services

```powershell
# Navigate to project directory
cd C:\Users\hakka\Documents\DataQuality

# Start all services (Ollama + Pipeline)
docker-compose up -d

# View logs
docker-compose logs -f
```

### 2. Pull Ollama Model (First Time Only)

```powershell
# Enter Ollama container
docker exec -it dq_ollama ollama pull llama3.1:8b

# Verify model
docker exec -it dq_ollama ollama list
```

### 3. Run Pipeline

```powershell
# Run quality checks
docker-compose run --rm data-quality python main.py

# Or run with custom config
docker-compose run --rm data-quality python main.py --config /app/config/pipeline_config.yaml
```

### 4. View Results

```powershell
# Check outputs
ls outputs\reports\
ls outputs\metrics\
ls outputs\cleaned\

# View logs
cat logs\pipeline.log
```

## 📊 Sample Output

```
================================================================================
DATA QUALITY PIPELINE - DOCKER + OLLAMA
================================================================================
2025-12-18 10:30:45 - INFO - Loading configuration from /app/config/pipeline_config.yaml
2025-12-18 10:30:45 - INFO - ✓ Configuration loaded successfully
2025-12-18 10:30:46 - INFO - Creating Spark session: DataQualityPipeline
2025-12-18 10:30:48 - INFO - ✓ Spark session created - Master: local[*]
2025-12-18 10:30:48 - INFO - Initialized Ollama LLM Service - Model: llama3.1:8b
2025-12-18 10:30:48 - INFO - Pipeline initialized with 29 rules

================================================================================
STEP 1: DECLARATIVE RULE VALIDATION
================================================================================
2025-12-18 10:30:50 - INFO - Loading data from /app/data/Amazon.csv
2025-12-18 10:30:52 - INFO - Data loaded: 100,000 records, 22 columns
2025-12-18 10:30:53 - INFO - 1. ✓ PASS | OrderID_not_null              | Pass Rate: 100.0% | Severity: critical
2025-12-18 10:30:53 - INFO - 2. ✓ PASS | CustomerID_not_null           | Pass Rate:  99.8% | Severity: high
2025-12-18 10:30:54 - INFO - 3. ✗ FAIL | Quantity_greater_than_0       | Pass Rate:  97.3% | Severity: high
2025-12-18 10:30:54 - INFO - 4. ✗ FAIL | Discount_between_0_1          | Pass Rate:  92.1% | Severity: medium

================================================================================
STEP 2: OLLAMA LLM INTELLIGENT ANALYSIS
================================================================================
2025-12-18 10:30:55 - INFO - Sampling 20 records for LLM analysis...
2025-12-18 10:30:55 - INFO - Analyzing validation failures...
2025-12-18 10:31:05 - INFO - Detecting anomalies...
2025-12-18 10:31:12 - INFO - Generating cleaning strategy...
2025-12-18 10:31:18 - INFO - ✓ LLM analysis complete

================================================================================
PIPELINE EXECUTION SUMMARY
================================================================================
📊 Overall Quality Score: 87.3%
✅ Rules Passed: 25/29
✗ Rules Failed: 4/29

Category Scores:
  • Completeness: 99.2%
  • Validity: 85.4%
  • Consistency: 95.1%
  • Uniqueness: 100.0%

🤖 LLM INSIGHTS:
--------------------------------------------------------------------------------
Assessment: The dataset shows moderate quality issues primarily in pricing and
discount fields. Quantity violations suggest data entry errors.

Root Causes:
  • Negative quantities: Likely from returns not properly coded
  • Out-of-range discounts: Promotional system bug or manual overrides
  • Price outliers: Mix of luxury items and data entry errors

Recommendations:
  • Add category-specific price validation rules
  • Implement discount approval workflow for >50% discounts
  • Create separate return order flag instead of negative quantities

✓ Pipeline completed successfully in 45.23 seconds
================================================================================
```

## ⚙️ Configuration

### Modify Validation Rules

Edit [config/pipeline_config.yaml](config/pipeline_config.yaml):

```yaml
quality_rules:
  validity:
    # Add new rule
    - column: "ShippingCost"
      rule: "between"
      min_value: 0
      max_value: 100
      threshold: 0.98
      severity: "medium"
      description: "Shipping cost should be $0-$100"
```

### Change Ollama Model

```yaml
llm:
  enabled: true
  host: "http://ollama:11434"
  model: "llama3.1:70b"  # Larger model (requires more RAM)
  # model: "mistral"     # Alternative: Mistral 7B
  # model: "codellama"   # Alternative: CodeLlama
```

### Disable LLM (Rules Only Mode)

```yaml
llm:
  enabled: false  # Fast mode - no LLM analysis
```

## 🔧 Advanced Usage

### Interactive Jupyter Notebook

```powershell
# Start Jupyter service
docker-compose up -d jupyter

# Access at: http://localhost:8888
```

### Custom Data Path

```powershell
# Mount different data directory
docker-compose run --rm -v C:\MyData:/app/data data-quality python main.py
```

### Development Mode (Hot Reload)

```powershell
# Edit files locally, changes reflect in container
docker-compose run --rm data-quality python main.py
```

### Scaling with Multiple Files

```yaml
# In docker-compose.yml
volumes:
  - ./data:/app/data:ro
  - ./batch_data:/app/batch:ro  # Additional data directory
```

## 📈 Monitoring & Observability

### View Real-Time Logs

```powershell
# All services
docker-compose logs -f

# Pipeline only
docker-compose logs -f data-quality

# Ollama only
docker-compose logs -f ollama
```

### Health Checks

```powershell
# Check Ollama health
curl http://localhost:11434/api/tags

# Check pipeline status
docker-compose ps
```

### Resource Usage

```powershell
# Container stats
docker stats

# Disk usage
docker system df
```

## 🧪 Testing

### Validate Configuration

```powershell
# Dry run (validate config without executing)
docker-compose run --rm data-quality python main.py --dry-run
```

### Test with Sample Data

```powershell
# Use smaller dataset for testing
docker-compose run --rm data-quality python main.py --config /app/config/test_config.yaml
```

## 🐛 Troubleshooting

### Issue: Ollama Container Fails to Start

```powershell
# Check logs
docker-compose logs ollama

# Restart service
docker-compose restart ollama

# Verify port availability
netstat -an | findstr 11434
```

### Issue: Out of Memory

```yaml
# In docker-compose.yml, reduce memory limits
services:
  ollama:
    deploy:
      resources:
        limits:
          memory: 4G  # Reduce from 8G
```

### Issue: Model Download Fails

```powershell
# Manual pull
docker exec -it dq_ollama ollama pull llama3.1:8b

# Use smaller model
docker exec -it dq_ollama ollama pull llama3.1:7b
```

### Issue: Pipeline Cannot Connect to Ollama

```powershell
# Check network
docker network inspect dataquality_dq_network

# Verify Ollama is running
docker exec -it dq_ollama ollama list

# Test connection
docker exec -it dq_pipeline curl http://ollama:11434/api/tags
```

## 🚢 Production Deployment

### 1. Use Secrets for Sensitive Data

```yaml
# docker-compose.prod.yml
services:
  data-quality:
    environment:
      - DB_PASSWORD_FILE=/run/secrets/db_password
    secrets:
      - db_password

secrets:
  db_password:
    file: ./secrets/db_password.txt
```

### 2. Enable Persistent Volumes

```yaml
volumes:
  ollama_data:
    driver: local
    driver_opts:
      type: none
      device: /mnt/data/ollama
      o: bind
```

### 3. Set Resource Limits

```yaml
services:
  data-quality:
    deploy:
      resources:
        limits:
          cpus: '2'
          memory: 4G
        reservations:
          cpus: '1'
          memory: 2G
```

### 4. Schedule with Cron

```bash
# Add to crontab
0 2 * * * cd /path/to/DataQuality && docker-compose run --rm data-quality python main.py >> /var/log/dq.log 2>&1
```

## 🌟 Why This Architecture?

| Feature | Traditional (Cloud) | This Architecture |
|---------|---------------------|-------------------|
| **LLM Costs** | $$$$ (per API call) | ✅ FREE (local Ollama) |
| **Data Privacy** | Data sent to cloud | ✅ 100% local processing |
| **Dependencies** | External APIs | ✅ Self-contained |
| **Scalability** | API rate limits | ✅ Your hardware only |
| **Offline** | ❌ Requires internet | ✅ Works offline |
| **Setup Time** | Hours (accounts, keys) | ✅ Minutes (just Docker) |

## 🎓 Learning Resources

- **Ollama Documentation**: [ollama.ai/docs](https://ollama.ai/docs)
- **PySpark Guide**: [spark.apache.org/docs](https://spark.apache.org/docs/latest/)
- **Docker Compose**: [docs.docker.com/compose](https://docs.docker.com/compose/)

## 🤝 Contributing

Feel free to customize for your use case:

1. Add custom validation rules in `src/core/quality_rules.py`
2. Enhance LLM prompts in `src/services/ollama_service.py`
3. Extend pipeline logic in `src/core/pipeline.py`

## 📄 License

MIT License - Use freely in your projects!

---

**Built with ❤️ using Docker, PySpark, and Ollama**

*No API keys. No cloud dependencies. Just pure, local data quality validation.*
