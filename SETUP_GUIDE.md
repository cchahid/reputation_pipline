# 🚀 ENVIRONMENT SETUP GUIDE - Step by Step

## Real-Time Brand Reputation Monitoring Pipeline

**Estimated Time**: 20-30 minutes  
**Difficulty**: Beginner-friendly  
**Prerequisites**: Python 3.9+, Docker, Git (optional)

---

## 🔍 Prerequisites Check

Before starting, verify you have:

### ✅ **Python 3.9 or Higher**
```bash
python --version
# Should output: Python 3.9.x or higher
```

### ✅ **Docker & Docker Compose**
```bash
docker --version
# Should output: Docker version 20.10+

docker-compose --version
# Should output: Docker Compose version 1.29+
```

### ✅ **Twitter API v2 Bearer Token**
- Go to: https://developer.twitter.com/en/portal/dashboard
- Create a new App (if needed)
- Copy your Bearer Token
- You'll need this in Step 5

---

## 📋 STEP-BY-STEP SETUP

### **OPTION A: Automated Setup (Recommended)**

#### Step 1: Navigate to Project Directory
```bash
cd C:\Users\chahid\PycharmProjects\DE_Project\reputation_pipeline
```

#### Step 2: Run Setup Script
```bash
python setup.py
```

**What it does:**
- ✅ Creates virtual environment
- ✅ Installs all dependencies
- ✅ Sets up .env file
- ✅ Validates configuration
- ✅ Shows next steps

#### Step 3: Follow Script Instructions
The script will prompt you for:
- Whether to recreate venv if it exists
- Whether to recreate .env if it exists
- After completion, it shows all next steps

---

### **OPTION B: Manual Step-by-Step Setup**

#### **Step 1: Create Virtual Environment** (2 minutes)

**On Windows (PowerShell):**
```bash
python -m venv venv
```

**On macOS/Linux (Bash):**
```bash
python3 -m venv venv
```

**What it does:**
- Creates isolated Python environment
- Located in `venv/` directory
- Prevents dependency conflicts

#### **Step 2: Activate Virtual Environment** (1 minute)

**On Windows (PowerShell):**
```bash
venv\Scripts\activate
```

**On Windows (Command Prompt):**
```bash
venv\Scripts\activate.bat
```

**On macOS/Linux (Bash):**
```bash
source venv/bin/activate
```

**Verification:**
You should see `(venv)` in your terminal prompt:
```bash
(venv) PS C:\Users\chahid\PycharmProjects\DE_Project\reputation_pipeline>
```

#### **Step 3: Upgrade Pip** (2 minutes)

```bash
python -m pip install --upgrade pip
```

**Why:** Ensures you have latest package installer

#### **Step 4: Install Dependencies** (10 minutes)

```bash
pip install -r requirements.txt
```

**What it installs:**
- `tweepy` - Twitter API client
- `kafka-python` - Kafka producer/consumer
- `apache-flink` - Stream processing
- `elasticsearch` - Search engine
- `nltk`, `textblob` - Sentiment analysis
- Testing & development tools

**Progress indicator:**
```
Collecting tweepy==4.14.0
  Downloading tweepy-4.14.0-py3-none-any.whl (170 kB)
  Installing collected packages: tweepy, kafka-python, ...
  Successfully installed...
```

**Time varies** depending on internet speed.

#### **Step 5: Configure Environment Variables** (3 minutes)

**Copy the template:**
```bash
# On Windows
copy .env.example .env

# On macOS/Linux
cp .env.example .env
```

**Edit the file** with your favorite editor:
```bash
# Windows
notepad .env

# macOS
nano .env
# Press Ctrl+O to save, then Ctrl+X to exit

# Linux
nano .env
```

**Find and update these lines:**
```bash
# ============================================================================
# Twitter API v2 Configuration
# ============================================================================
TWITTER_BEARER_TOKEN=your_twitter_bearer_token_here
↓ CHANGE TO:
TWITTER_BEARER_TOKEN=AAAAxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx

# Optional: Update these if not using localhost
KAFKA_BROKERS=localhost:9092
ELASTICSEARCH_HOST=localhost:9200
```

**Save the file:**
- **Nano**: Press `Ctrl+O` → `Enter` → `Ctrl+X`
- **Notepad**: `Ctrl+S` → Close
- **VS Code**: `Ctrl+S`

#### **Step 6: Verify Installation** (2 minutes)

```bash
# Test Python imports
python -c "import tweepy; import kafka; print('✅ Dependencies OK')"

# Check config file
cat config/config.yaml | head -20

# Verify .env file exists
ls -la .env  # macOS/Linux
dir .env    # Windows
```

---

## 🐳 STEP 7: Prepare Docker Infrastructure

### Start Docker Services

**Navigate to docker directory:**
```bash
cd docker
```

**Start all services:**
```bash
docker-compose up -d
```

**Output should show:**
```
Creating reputation-zookeeper    ... done
Creating reputation-kafka        ... done
Creating reputation-elasticsearch ... done
Creating reputation-kibana        ... done
Creating reputation-kafka-ui      ... done
```

**Verify services are running:**
```bash
docker-compose ps
```

**Expected output:**
```
NAME                    STATUS
reputation-zookeeper    Up (healthy)
reputation-kafka        Up (healthy)
reputation-elasticsearch Up (healthy)
reputation-kibana       Up (healthy)
reputation-kafka-ui     Up
```

**Wait for health checks:**
- Services may take 30-60 seconds to be fully healthy
- You can proceed even if they're "Up" but not yet "healthy"

**Check specific service logs:**
```bash
# View Kafka logs
docker-compose logs kafka

# View Elasticsearch logs
docker-compose logs elasticsearch

# Follow logs in real-time
docker-compose logs -f
```

---

## ✅ VERIFICATION CHECKLIST

### **Environment**
- [ ] Python 3.9+ installed (`python --version`)
- [ ] Virtual environment created (`venv/` directory exists)
- [ ] Virtual environment activated (shows `(venv)` in prompt)
- [ ] Dependencies installed (no errors from `pip install`)
- [ ] `.env` file created and configured
- [ ] Twitter Bearer Token added to `.env`

### **Configuration**
- [ ] `config/config.yaml` exists
- [ ] `docker/docker-compose.yml` exists
- [ ] `requirements.txt` exists
- [ ] `main.py` exists

### **Docker**
- [ ] Docker running (`docker --version`)
- [ ] All services up (`docker-compose ps`)
- [ ] Kafka healthy (port 9092)
- [ ] Elasticsearch healthy (port 9200)
- [ ] Kibana running (port 5601)

---

## 🧪 QUICK TEST

### Test 1: Python Imports
```bash
python -c "
import tweepy
import kafka
import nltk
from src.utils.logger import get_logger
from src.utils.config_loader import load_config
print('✅ All imports successful!')
"
```

### Test 2: Configuration Loading
```bash
python -c "
from src.utils.config_loader import load_config
config = load_config()
print('✅ Configuration loaded successfully!')
print('Kafka brokers:', config.get('kafka', {}).get('brokers'))
"
```

### Test 3: Kafka Connection
```bash
# Check if Kafka is accessible
docker exec reputation-kafka kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092
```

Expected: Shows Kafka API versions

### Test 4: Elasticsearch Connection
```bash
# Check Elasticsearch health
curl -X GET "localhost:9200/_cluster/health?pretty"
```

Expected: Shows green or yellow status

---

## ⚠️ TROUBLESHOOTING

### **"Python 3.9+ not found"**
```bash
# Check if Python3 is available
python3 --version

# If yes, use python3 instead of python
python3 -m venv venv
source venv/bin/activate
python3 -m pip install -r requirements.txt
```

### **"Command 'pip' not found" or "pip is not recognized"**
```bash
# Upgrade pip
python -m pip install --upgrade pip

# Try again
python -m pip install -r requirements.txt
```

### **"Virtual environment already exists"**
```bash
# Delete existing venv
rm -rf venv  # macOS/Linux
rmdir /s venv  # Windows

# Create new one
python -m venv venv
```

### **"Docker daemon is not running"**
- Windows: Start Docker Desktop application
- macOS: Start Docker Desktop application
- Linux: `sudo systemctl start docker`

### **"Port 9092 already in use"**
```bash
# Kill process using the port (macOS/Linux)
lsof -ti:9092 | xargs kill -9

# Or change ports in docker-compose.yml
```

### **"Permission denied" on Linux**
```bash
# Add your user to docker group
sudo usermod -aG docker $USER

# Apply new group membership
newgrp docker

# Verify
docker ps
```

### **"NLTK data not found"**
```bash
# Download required NLTK data
python -m nltk.downloader vader_lexicon
python -m nltk.downloader averaged_perceptron_tagger
```

### **"requirements.txt dependency conflict"**
```bash
# Install with no cache
pip install --no-cache-dir -r requirements.txt

# Or install minimal deps first
pip install tweepy kafka-python python-dotenv PyYAML
```

---

## 📊 SETUP SUMMARY

| Step | Task | Time | Status |
|------|------|------|--------|
| 1 | Check Prerequisites | 2 min | ✓ |
| 2 | Create Virtual Environment | 2 min | ✓ |
| 3 | Activate Virtual Environment | 1 min | ✓ |
| 4 | Install Dependencies | 10 min | ✓ |
| 5 | Configure Environment | 3 min | ✓ |
| 6 | Setup Docker | 5 min | ✓ |
| 7 | Verify Installation | 2 min | ✓ |
| **TOTAL** | **Full Setup** | **25 min** | ✓ |

---

## 🎯 NEXT STEPS (After Setup)

Once setup is complete:

### **1. Run the Pipeline**
```bash
# Terminal 1: Extract tweets
python main.py --extract

# Terminal 2: Transform with sentiment
python main.py --transform

# Terminal 3: Monitor output
docker exec reputation-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic processed_tweets
```

### **2. Monitor in Dashboards**
- **Kafka UI**: http://localhost:8080
- **Kibana**: http://localhost:5601
- **Elasticsearch**: http://localhost:9200

### **3. Check Configuration**
```bash
python main.py --status
```

### **4. Read Documentation**
- **QUICKSTART.md** - Quick reference
- **README.md** - Complete guide
- **CONTRIBUTING.md** - Development guide

---

## 💡 PRO TIPS

1. **Keep venv activated**
   - Always activate venv when working on the project
   - Add to shell profile if you work on this often

2. **Update pip regularly**
   ```bash
   pip install --upgrade pip
   ```

3. **Monitor Docker logs**
   ```bash
   # Watch logs in real-time
   docker-compose logs -f
   ```

4. **Backup .env file**
   ```bash
   cp .env .env.backup
   ```

5. **Use a virtual environment manager**
   - `pyenv` for managing Python versions
   - `poetry` for dependency management
   - `conda` for scientific packages

---

## ✨ YOU'RE ALL SET!

Your environment is configured and ready to use.

**Quick command to verify everything:**
```bash
python main.py --status
```

This will show:
- ✅ Configuration status
- ✅ All connected services
- ✅ Ready to start streaming

---

**Happy data engineering! 🚀**

For issues: Check troubleshooting section or review README.md
For questions: See CONTRIBUTING.md or PROJECT_SUMMARY.md

