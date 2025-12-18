# 🚀 Complete Setup & Implementation Guide
## Docker + Ollama Data Quality Pipeline

This guide will walk you through setting up and running the **modern, self-contained data quality pipeline** from scratch using Docker and Ollama (local LLM).

---

## 📋 Table of Contents

1. [Prerequisites](#prerequisites)
2. [Architecture Overview](#architecture-overview)
3. [Step 1: Install Docker Desktop](#step-1-install-docker-desktop)
4. [Step 2: Project Setup](#step-2-project-setup)
5. [Step 3: Build & Start Services](#step-3-build--start-services)
6. [Step 4: Pull Ollama Model](#step-4-pull-ollama-model)
7. [Step 5: Run the Pipeline](#step-5-run-the-pipeline)
8. [Step 6: Understanding Results](#step-6-understanding-results)
9. [Customization Guide](#customization-guide)
10. [Troubleshooting](#troubleshooting)
11. [Production Deployment](#production-deployment)

---

## Prerequisites

### System Requirements

| Component | Minimum | Recommended |
|-----------|---------|-------------|
| **RAM** | 8GB | 16GB+ |
| **CPU** | 4 cores | 8+ cores |
| **Disk Space** | 20GB | 50GB+ |
| **OS** | Windows 10/11, macOS, Linux | Latest versions |

### Required Software

- ✅ **Docker Desktop**: Latest version
- ✅ **Git** (optional): For version control

### Knowledge Prerequisites

- Basic command line usage
- Basic understanding of data quality concepts
- Familiarity with Docker (helpful but not required)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│              Docker Compose Environment                      │
│                                                               │
│  ┌──────────────┐         HTTP API        ┌───────────────┐ │
│  │   Ollama     │◄────────────────────────┤  DQ Pipeline  │ │
│  │   Container  │                         │   Container   │ │
│  │              │                         │               │ │
│  │ • Llama 3.1  │                         │ • PySpark     │ │
│  │ • Local LLM  │                         │ • Python      │ │
│  │ • No API Key │                         │ • Rules       │ │
│  └──────────────┘                         └───────────────┘ │
│         │                                         │          │
│         │                                         │          │
│         ▼                                         ▼          │
│  ┌──────────────────────────────────────────────────────┐   │
│  │           Shared Volumes (Your Machine)              │   │
│  │  • data/      → Your CSV files                       │   │
│  │  • outputs/   → Reports, cleaned data                │   │
│  │  • logs/      → Execution logs                       │   │
│  └──────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
```

**Key Benefits:**
- ✅ **100% Local**: No cloud dependencies, no API keys
- ✅ **Privacy**: Your data never leaves your machine
- ✅ **Cost**: FREE - no LLM API costs
- ✅ **Offline**: Works without internet (after initial setup)

---

## Step 1: Install Docker Desktop

### Windows Installation

1. **Download Docker Desktop**
   - Visit: [https://www.docker.com/products/docker-desktop/](https://www.docker.com/products/docker-desktop/)
   - Click **Download for Windows**

2. **Run Installer**
   - Double-click `Docker Desktop Installer.exe`
   - Follow installation wizard
   - **Enable WSL 2** when prompted (recommended)

3. **Start Docker Desktop**
   - Launch Docker Desktop from Start Menu
   - Wait for "Docker Desktop is running" status
   - You'll see Docker icon in system tray

4. **Verify Installation**
   ```powershell
   docker --version
   docker-compose --version
   ```
   
   Expected output:
   ```
   Docker version 24.0.7, build afdd53b
   Docker Compose version v2.23.3-desktop.2
   ```

### macOS Installation

1. **Download Docker Desktop**
   - Visit: [https://www.docker.com/products/docker-desktop/](https://www.docker.com/products/docker-desktop/)
   - Choose **Download for Mac** (Intel or Apple Silicon)

2. **Install**
   - Open `Docker.dmg`
   - Drag Docker to Applications
   - Launch Docker Desktop
   - Grant necessary permissions

3. **Verify**
   ```bash
   docker --version
   docker-compose --version
   ```

---

## Step 2: Project Setup

### Verify Project Structure

```powershell
cd C:\Users\hakka\Documents\DataQuality
tree /F
```

Expected structure:
```
DataQuality/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── main.py
├── Makefile
├── README.md
├── .gitignore
├── .env.example
│
├── config/
│   └── pipeline_config.yaml
│
├── src/
│   ├── core/
│   │   ├── quality_rules.py
│   │   └── pipeline.py
│   ├── services/
│   │   └── ollama_service.py
│   └── utils/
│       ├── logger.py
│       ├── spark_manager.py
│       └── config_loader.py
│
├── data/
│   └── Amazon.csv          ← Your data file
│
├── outputs/
│   ├── reports/
│   ├── metrics/
│   ├── cleaned/
│   └── quarantine/
│
└── tests/
    ├── conftest.py
    └── test_quality_rules.py
```

### Check Data File

```powershell
Test-Path data\Amazon.csv
```

Should return: `True`

---

## Step 3: Build & Start Services

### Option A: Using Docker Compose (Recommended)

1. **Build Docker Images**
   ```powershell
   docker-compose build
   ```
   
   This will:
   - Build the data quality pipeline image (~5-10 minutes first time)
   - Pull Ollama image from Docker Hub
   - Install all Python dependencies

2. **Start All Services**
   ```powershell
   docker-compose up -d
   ```
   
   Output:
   ```
   Creating network "dataquality_dq_network" ... done
   Creating volume "dataquality_ollama_data" ... done
   Creating dq_ollama ... done
   ```

3. **Verify Services are Running**
   ```powershell
   docker-compose ps
   ```
   
   Expected:
   ```
   NAME        IMAGE              STATUS      PORTS
   dq_ollama   ollama/ollama      Up (healthy)   0.0.0.0:11434->11434/tcp
   ```

### Option B: Using Makefile (If Available)

```powershell
make build
make up
```

---

## Step 4: Pull Ollama Model

### Download Llama 3.1 Model

```powershell
# Pull the model (this will take 5-15 minutes depending on internet speed)
docker exec -it dq_ollama ollama pull llama3.1:8b
```

Expected output:
```
pulling manifest
pulling 8eeb52dfb3bb... 100% ▕████████████████▏ 4.7 GB
pulling 73b313b5552d... 100% ▕████████████████▏ 1.5 KB
pulling 0ba8f0e314b4... 100% ▕████████████████▏  12 KB
pulling 56bb8bd477a5... 100% ▕████████████████▏   96 B
pulling 1a4c3c3196fb... 100% ▕████████████████▏  485 B
verifying sha256 digest
writing manifest
removing any unused layers
success
```

### Verify Model is Available

```powershell
docker exec -it dq_ollama ollama list
```

Output:
```
NAME              ID              SIZE      MODIFIED
llama3.1:8b      8eeb52dfb3bb    4.7 GB    2 minutes ago
```

### Alternative Models (Optional)

```powershell
# Smaller, faster model (3.8GB)
docker exec -it dq_ollama ollama pull mistral

# Larger, more accurate model (40GB - requires 16GB+ RAM)
docker exec -it dq_ollama ollama pull llama3.1:70b
```

---

## Step 5: Run the Pipeline

### First Run (Complete Execution)

```powershell
docker-compose run --rm data-quality python main.py
```

### What Happens During Execution

**Phase 1: Initialization (5-10 seconds)**
```
================================================================================
DATA QUALITY PIPELINE - DOCKER + OLLAMA
================================================================================
2025-12-18 10:30:45 - INFO - Loading configuration from /app/config/pipeline_config.yaml
2025-12-18 10:30:45 - INFO - ✓ Configuration loaded successfully
2025-12-18 10:30:46 - INFO - Creating Spark session: DataQualityPipeline
2025-12-18 10:30:48 - INFO - ✓ Spark session created - Master: local[*]
2025-12-18 10:30:48 - INFO - Initialized Ollama LLM Service - Model: llama3.1:8b
2025-12-18 10:30:48 - INFO - Model llama3.1:8b is available
2025-12-18 10:30:48 - INFO - Pipeline initialized with 29 rules
```

**Phase 2: Data Loading (5-10 seconds)**
```
2025-12-18 10:30:50 - INFO - Loading data from /app/data/Amazon.csv
2025-12-18 10:30:52 - INFO - Data loaded: 100,000 records, 22 columns
```

**Phase 3: Declarative Validation (20-40 seconds)**
```
================================================================================
STEP 1: DECLARATIVE RULE VALIDATION
================================================================================
2025-12-18 10:30:53 - INFO - 1. ✓ PASS | OrderID_not_null              | Pass Rate: 100.0% | Severity: critical
2025-12-18 10:30:53 - INFO - 2. ✓ PASS | CustomerID_not_null           | Pass Rate:  99.8% | Severity: high
2025-12-18 10:30:53 - INFO - 3. ✓ PASS | ProductID_not_null            | Pass Rate: 100.0% | Severity: critical
2025-12-18 10:30:54 - INFO - 4. ✗ FAIL | Quantity_greater_than_0       | Pass Rate:  97.3% | Severity: high
2025-12-18 10:30:54 - INFO - 5. ✗ FAIL | Discount_between_0_1          | Pass Rate:  92.1% | Severity: medium
...
```

**Phase 4: Ollama LLM Analysis (30-60 seconds)**
```
================================================================================
STEP 2: OLLAMA LLM INTELLIGENT ANALYSIS
================================================================================
2025-12-18 10:30:55 - INFO - Sampling 20 records for LLM analysis...
2025-12-18 10:30:55 - INFO - Analyzing validation failures...
2025-12-18 10:31:05 - INFO - Detecting anomalies...
2025-12-18 10:31:12 - INFO - Generating cleaning strategy...
2025-12-18 10:31:18 - INFO - ✓ LLM analysis complete
```

**Phase 5: Results & Outputs**
```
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
discount fields. Quantity violations suggest data entry errors or system glitches.

Root Causes:
  • Negative quantities: Likely from returns not properly coded
  • Out-of-range discounts: Promotional system bug or manual overrides
  • Price outliers: Mix of luxury items and data entry errors

Recommendations:
  • Add category-specific price validation rules
  • Implement discount approval workflow for >50% discounts
  • Create separate return order flag instead of negative quantities
================================================================================

✓ Pipeline completed successfully in 78.45 seconds
```

### View Generated Outputs

```powershell
# Reports
cat outputs\reports\quality_report.json

# Metrics
cat outputs\metrics\metrics.json

# Cleaned data (Parquet format)
ls outputs\cleaned\

# Logs
cat logs\pipeline.log
```

---

## Step 6: Understanding Results

### Quality Report Structure

```json
{
  "pipeline": "Amazon Data Quality Pipeline",
  "version": "2.0.0",
  "timestamp": "2025-12-18T10:31:45",
  "validation_results": [
    {
      "rule_name": "OrderID_not_null",
      "column": "OrderID",
      "rule_type": "completeness",
      "passed": true,
      "pass_rate": 1.0,
      "total_records": 100000,
      "passed_records": 100000,
      "failed_records": 0,
      "severity": "critical",
      "message": "PASS: 100000/100000 records complete"
    }
  ],
  "metrics": {
    "overall_quality_score": 0.873,
    "rules_passed": 25,
    "rules_failed": 4,
    "completeness_score": 0.992,
    "validity_score": 0.854
  },
  "llm_insights": {
    "quality_assessment": "...",
    "root_causes": [...],
    "recommendations": [...]
  }
}
```

### Interpreting Quality Scores

| Score Range | Rating | Action Required |
|-------------|--------|-----------------|
| 95-100% | ✅ Excellent | Data production-ready |
| 85-94% | ⚠️ Good | Minor cleanup recommended |
| 70-84% | ⚠️ Fair | Significant issues to address |
| <70% | ❌ Poor | Critical data quality problems |

---

## Customization Guide

### 1. Add New Validation Rules

Edit `config/pipeline_config.yaml`:

```yaml
quality_rules:
  validity:
    # Add custom rule
    - column: "ShippingCost"
      rule: "between"
      min_value: 0
      max_value: 150
      threshold: 0.98
      severity: "medium"
      description: "Shipping cost must be reasonable ($0-$150)"
```

Run pipeline to test:
```powershell
docker-compose run --rm data-quality python main.py
```

### 2. Change Ollama Model

```yaml
llm:
  enabled: true
  model: "mistral"  # Faster, smaller
  # model: "llama3.1:70b"  # More accurate, larger
```

Remember to pull the new model:
```powershell
docker exec -it dq_ollama ollama pull mistral
```

### 3. Disable LLM (Faster Execution)

```yaml
llm:
  enabled: false
```

Pipeline will run in **rules-only mode** (~30-40 seconds vs 70-80 seconds).

### 4. Adjust Remediation

```yaml
remediation:
  auto_fix:
    enabled: true
    rules:
      # Fix negative quantities
      - issue: "negative_values"
        action: "replace_value"
        condition: "Quantity < 0"
        new_value: 0
        columns: ["Quantity"]
```

### 5. Change Output Formats

```yaml
output:
  cleaned_data:
    path: "/app/outputs/cleaned"
    format: "csv"  # Change from "parquet" to "csv"
    mode: "overwrite"
```

---

## Troubleshooting

### Issue 1: Docker Desktop Not Starting

**Symptoms:**
```
Cannot connect to Docker daemon
```

**Solutions:**
```powershell
# Restart Docker Desktop
# From system tray: Right-click Docker icon → Restart

# Or from command line:
Restart-Service -Name com.docker.service
```

### Issue 2: Ollama Container Fails

**Symptoms:**
```
Error response from daemon: container dq_ollama is unhealthy
```

**Solutions:**
```powershell
# Check logs
docker-compose logs ollama

# Restart Ollama
docker-compose restart ollama

# Verify health
docker exec -it dq_ollama curl http://localhost:11434/api/tags
```

### Issue 3: Out of Memory

**Symptoms:**
```
Container killed by OOM killer
```

**Solutions:**

Reduce memory in `docker-compose.yml`:
```yaml
services:
  ollama:
    deploy:
      resources:
        limits:
          memory: 4G  # Reduce from 8G
```

Or use smaller model:
```powershell
docker exec -it dq_ollama ollama pull llama3.1:7b
```

### Issue 4: Pipeline Cannot Find Data

**Symptoms:**
```
FileNotFoundError: /app/data/Amazon.csv
```

**Solutions:**
```powershell
# Verify file exists
Test-Path data\Amazon.csv

# Check volume mount
docker-compose run --rm data-quality ls -la /app/data/
```

### Issue 5: Slow Performance

**Optimization Tips:**

1. **Disable LLM for testing:**
   ```yaml
   llm:
     enabled: false
   ```

2. **Reduce sample size:**
   ```yaml
   llm:
     sample_size: 10  # Down from 20
   ```

3. **Use smaller model:**
   ```yaml
   llm:
     model: "mistral"  # Faster than llama3.1:8b
   ```

4. **Increase Docker resources:**
   - Docker Desktop → Settings → Resources
   - Increase CPUs to 4-6
   - Increase Memory to 8-12GB

---

## Production Deployment

### 1. Enable Logging

```yaml
logging:
  level: "INFO"
  file: "/app/logs/pipeline.log"
  console: true
```

### 2. Schedule Automated Runs

**Windows Task Scheduler:**
```powershell
# Create scheduled task
$action = New-ScheduledTaskAction -Execute "docker-compose" -Argument "run --rm data-quality python main.py" -WorkingDirectory "C:\Users\hakka\Documents\DataQuality"

$trigger = New-ScheduledTaskTrigger -Daily -At 2AM

Register-ScheduledTask -TaskName "DataQualityDaily" -Action $action -Trigger $trigger
```

**Linux Cron:**
```bash
# Edit crontab
crontab -e

# Add line (runs daily at 2 AM)
0 2 * * * cd /path/to/DataQuality && docker-compose run --rm data-quality python main.py >> /var/log/dq.log 2>&1
```

### 3. Monitoring & Alerts

```python
# Add to pipeline.py
def send_alert(metrics):
    if metrics['overall_quality_score'] < 0.85:
        # Send email/Slack notification
        pass
```

### 4. Backup Outputs

```powershell
# Backup reports
Copy-Item -Path "outputs\reports\*" -Destination "\\backup\server\dq_reports\" -Recurse
```

---

## 🎯 Success Checklist

- [ ] Docker Desktop installed and running
- [ ] Project structure verified
- [ ] Docker images built successfully
- [ ] Ollama container started and healthy
- [ ] Llama 3.1 model pulled
- [ ] Pipeline executed successfully
- [ ] Quality report generated in `outputs/reports/`
- [ ] Metrics saved in `outputs/metrics/`
- [ ] Cleaned data written to `outputs/cleaned/`
- [ ] LLM insights visible in console output

---

## 🚀 Next Steps

1. ✅ **Customize Rules**: Edit `config/pipeline_config.yaml` for your data
2. ✅ **Test with Your Data**: Replace `data/Amazon.csv` with your CSV
3. ✅ **Schedule Automation**: Set up daily/hourly runs
4. ✅ **Monitor Quality**: Track metrics over time
5. ✅ **Integrate**: Connect to your data pipeline

---

**Congratulations! You now have a fully functional, local, AI-powered data quality pipeline! 🎉**

*No cloud dependencies. No API costs. Just pure data quality validation.*
