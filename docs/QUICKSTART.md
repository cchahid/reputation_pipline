# QUICKSTART.md - Get Running in 5 Minutes

## ⚡ Quick Start (5 minutes)

### 1. Prerequisites Check (30 seconds)
```bash
python --version          # Should be 3.9+
docker --version         # Should be 20.10+
docker-compose --version # Should be 1.29+
```

### 2. Setup Environment (2 minutes)
```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Create .env file
cp .env.example .env

# Edit .env - Add your Twitter Bearer Token
# TWITTER_BEARER_TOKEN=your_token_here
```

### 3. Start Infrastructure (1 minute)
```bash
cd docker
docker-compose up -d

# Verify services are running
docker-compose ps
# Should show: zookeeper, kafka, elasticsearch, kibana, kafka-ui all UP
```

### 4. Run Pipeline (1 minute)

**Terminal 1 - Extract tweets:**
```bash
python main.py --extract
```

**Terminal 2 - Transform with sentiment:**
```bash
python main.py --transform
```

**Terminal 3 - Monitor output:**
```bash
docker exec reputation-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic processed_tweets \
  --from-beginning
```

### 5. Visualize (optional, 1 minute)
Open in browser:
- **Kafka UI**: http://localhost:8080
- **Kibana**: http://localhost:5601
- **Elasticsearch**: http://localhost:9200

---

## 🎯 What's Running?

| Service | URL | Purpose |
|---------|-----|---------|
| Zookeeper | localhost:2181 | Kafka coordination |
| Kafka | localhost:9092 | Message broker |
| Kafka UI | http://localhost:8080 | Kafka dashboard |
| Elasticsearch | http://localhost:9200 | Data indexing |
| Kibana | http://localhost:5601 | Visualization |

---

## 📂 Key Files to Edit

| File | Purpose | When to Edit |
|------|---------|--------------|
| `.env` | Secrets & API keys | Always (add Twitter token) |
| `config/config.yaml` | Pipeline configuration | Custom settings |
| `etl/extract/twitter_producer.py` | Tweet extraction | Change keywords/filters |
| `etl/transform/flink_sentiment.py` | Sentiment analysis | Change models/logic |
| `src/utils/sentiment_analyzer.py` | Sentiment scoring | Add new models |

---

## 🔧 Common Commands

### View Pipeline Status
```bash
python main.py --status
```

### View Kafka Topics
```bash
docker exec reputation-kafka kafka-topics.sh \
  --list --bootstrap-server localhost:9092
```

### Monitor Raw Tweets
```bash
docker exec reputation-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic raw_tweets \
  --from-beginning
```

### Monitor Processed Tweets
```bash
docker exec reputation-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic processed_tweets \
  --from-beginning
```

### Query Elasticsearch
```bash
curl -X GET "localhost:9200/tweets-reputation-monitoring/_search?pretty" \
  -H "Content-Type: application/json" \
  -d '{"size": 10}'
```

### Stop Infrastructure
```bash
cd docker
docker-compose down
```

### Stop All (including volumes)
```bash
cd docker
docker-compose down -v  # Warning: Deletes data!
```

---

## 🆘 Troubleshooting (2 minutes)

### "TWITTER_BEARER_TOKEN not set"
```bash
# Solution: Edit .env and add your token
export TWITTER_BEARER_TOKEN=your_token_here
```

### "Kafka connection refused"
```bash
# Solution: Ensure Docker is running
docker-compose -f docker/docker-compose.yml up -d kafka
docker logs reputation-kafka
```

### "No tweets appearing"
```bash
# Check if Kafka topic has data
docker exec reputation-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic raw_tweets \
  --max-messages 1 \
  --from-beginning
```

### "NLTK VADER data not found"
```bash
# Solution: Download VADER lexicon
python -m nltk.downloader vader_lexicon
```

### Docker containers won't start
```bash
# Check logs
docker-compose logs -f

# Rebuild containers
docker-compose down
docker-compose up -d --build
```

---

## 📊 Next Steps

1. **Monitor**: Watch Kafka topics fill with tweets
2. **Visualize**: Create Kibana dashboard
3. **Customize**: Edit sentiment analysis or keywords
4. **Scale**: Run on larger dataset
5. **Deploy**: Production deployment (Kubernetes, AWS, etc.)

---

## 📚 Full Documentation

- **README.md** - Complete guide (architecture, setup, monitoring)
- **CONTRIBUTING.md** - Developer guide (code style, testing)
- **PROJECT_SUMMARY.md** - Detailed scaffolding summary
- **config/config.yaml** - All configuration options
- **.env.example** - All environment variables

---

## 🎓 Learning Path

1. **Beginners**: Start with this QUICKSTART
2. **Users**: Read README.md
3. **Developers**: Read CONTRIBUTING.md
4. **Architecture**: Review PROJECT_SUMMARY.md
5. **Code**: Read source files with detailed comments

---

## ✅ Verification Checklist

- [ ] Python 3.9+ installed
- [ ] Docker & Docker Compose installed
- [ ] Twitter Bearer Token obtained
- [ ] `.env` file created with token
- [ ] `docker-compose up -d` succeeded
- [ ] `python main.py --status` shows all services
- [ ] Extract component running
- [ ] Transform component running
- [ ] Data appearing in Kafka topics
- [ ] Kibana dashboard accessible

---

## 💡 Pro Tips

1. **Use multiple terminals** for monitoring while extracting
2. **Check Docker logs** first when troubleshooting: `docker-compose logs -f [service]`
3. **Monitor Kafka lag** to ensure processing keeps up
4. **Enable DEBUG logging**: `export LOG_LEVEL=DEBUG`
5. **Backup Elasticsearch** before major changes: `curl http://localhost:9200/_snapshot`

---

## 🚀 Ready to Go!

Your Real-Time Brand Reputation Monitoring Pipeline is ready. Follow the **Setup Environment** steps above and you'll be extracting, transforming, and analyzing tweets in minutes!

Questions? Check **README.md** or **CONTRIBUTING.md**.

**Happy data engineering! 🎉**

