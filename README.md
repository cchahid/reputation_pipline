# Real-Time Brand Reputation Monitoring Pipeline

A production-grade ETL pipeline for real-time brand reputation analysis using Twitter data, Apache Kafka, PyFlink, and Elasticsearch.

## 📋 Table of Contents

- [Architecture Overview](#architecture-overview)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Running the Pipeline](#running-the-pipeline)
- [Development](#development)
- [Monitoring & Visualization](#monitoring--visualization)
- [Troubleshooting](#troubleshooting)

## 🏗️ Architecture Overview

### Data Flow

```
Twitter API v2
     ↓
[EXTRACT] TwitterStreamer (Kafka Producer)
     ↓
Apache Kafka (raw_tweets topic)
     ↓
[TRANSFORM] PyFlink (Sentiment Analysis MapFunction)
     ↓
Apache Kafka (processed_tweets topic)
     ↓
[LOAD] Elasticsearch Index
     ↓
Kibana Dashboards (Visualization)
```

### Design Principles

**Strict ETL Modularity:**
- **Extract** (`etl/extract/`): Pulls raw data from Twitter API, no transformation
- **Transform** (`etl/transform/`): Applies sentiment analysis and enrichment
- **Load** (`etl/load/`): Stores processed data in Elasticsearch
- **Utils** (`src/`): Reusable components (logging, config, validation)

## 🛠️ Tech Stack

| Layer | Technology | Version | Purpose |
|-------|-----------|---------|---------|
| **Source** | Twitter API v2 | v2 | Real-time tweet streaming |
| **Ingestion** | Apache Kafka | 7.5.0 | Message broker for raw tweets |
| **Processing** | Apache Flink | 1.17.0 | Stream processing engine |
| **Sentiment** | VADER / TextBlob / HuggingFace | - | Sentiment analysis models |
| **Storage** | Elasticsearch | 8.9.0 | Full-text search & indexing |
| **Visualization** | Kibana | 8.9.0 | Dashboard & analytics |
| **Orchestration** | Docker Compose | - | Local environment orchestration |

## 📁 Project Structure

```
reputation_pipeline/
├── config/
│   └── config.yaml                    # Configuration with env var support
├── docker/
│   └── docker-compose.yml             # Local Kafka, ES, Kibana stack
├── etl/
│   ├── extract/
│   │   ├── __init__.py
│   │   └── twitter_producer.py        # TwitterStreamer class (Kafka producer)
│   ├── transform/
│   │   ├── __init__.py
│   │   └── flink_sentiment.py         # PyFlink sentiment analysis job
│   └── load/
│       ├── __init__.py
│       └── elasticsearch_sink.py      # (TODO) ES storage implementation
├── src/
│   ├── utils/
│   │   ├── __init__.py
│   │   ├── logger.py                  # Centralized logging
│   │   ├── config_loader.py           # YAML config + env var interpolation
│   │   └── sentiment_analyzer.py      # Pluggable sentiment models
│   └── validation/
│       ├── __init__.py
│       ├── schemas.py                 # (TODO) JSON schema validation
│       └── config_validator.py        # (TODO) Config validation
├── tests/
│   ├── test_extraction.py             # (TODO) Twitter producer tests
│   └── test_transformation.py         # (TODO) Flink sentiment tests
├── main.py                            # Entry point / orchestrator
├── requirements.txt                   # Python dependencies
├── .env.example                       # Environment variables template
└── README.md                          # This file
```

## 🚀 Quick Start

### Prerequisites

- **Python 3.9+**
- **Docker** (for Kafka, Elasticsearch, Kibana)
- **Twitter API v2 Bearer Token** (get from [developer.twitter.com](https://developer.twitter.com))

### 1. Clone & Setup

```bash
# Clone the repository
cd reputation_pipeline

# Create virtual environment (optional but recommended)
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Copy environment template and fill with your credentials
cp .env.example .env
# Edit .env with your Twitter Bearer Token and other settings
```

### 2. Start Infrastructure (Docker Compose)

```bash
cd docker
docker-compose up -d

# Verify all services are running
docker-compose logs -f
docker ps  # Check container status

# Access services:
# - Kafka UI: http://localhost:8080
# - Elasticsearch: http://localhost:9200
# - Kibana: http://localhost:5601
```

### 3. Run the Pipeline

#### Option A: Run Both Extract & Transform

```bash
# Extract tweets and push to Kafka
python -m etl.extract.twitter_producer

# In another terminal, run Flink job
python -m etl.transform.flink_sentiment
```

#### Option B: Run Individual Components

```bash
# Extract only (push raw tweets to Kafka)
from etl.extract.twitter_producer import TwitterStreamer
import os

streamer = TwitterStreamer(
    bearer_token=os.getenv('TWITTER_BEARER_TOKEN'),
    kafka_brokers='localhost:9092'
)
streamer.start_streaming(keywords=['python', 'data engineering'])

# Transform only (process tweets from Kafka)
from etl.transform.flink_sentiment import SentimentAnalysisFlink

flink_job = SentimentAnalysisFlink()
flink_job.run(source_topic='raw_tweets', sink_topic='processed_tweets')
```

### 4. Visualize in Kibana

1. Navigate to http://localhost:5601
2. Create index pattern: `tweets-reputation-monitoring*`
3. Create dashboard using the `sentiment_label` and `sentiment_score` fields

## ⚙️ Configuration

### Configuration Hierarchy

1. **Default Values**: Hardcoded in code
2. **Environment Variables**: Override via `.env` file
3. **Config File**: `config/config.yaml` with `${VAR_NAME}` interpolation

### Example Configuration

```yaml
# config/config.yaml
twitter:
  bearer_token: ${TWITTER_BEARER_TOKEN}
  track_keywords:
    - "brand_reputation"
    - "customer_feedback"

kafka:
  brokers: ${KAFKA_BROKERS:-localhost:9092}
  topics:
    raw_tweets:
      name: "raw_tweets"
      partitions: 3

elasticsearch:
  hosts:
    - ${ELASTICSEARCH_HOST:-localhost:9200}

app:
  sentiment_analysis:
    model: "vader"
    confidence_threshold: 0.05
```

### Environment Variables

See `.env.example` for all available options:

```bash
# Required
TWITTER_BEARER_TOKEN=xxx

# Optional (defaults provided)
KAFKA_BROKERS=localhost:9092
ELASTICSEARCH_HOST=localhost:9200
APP_ENV=development
LOG_LEVEL=INFO
SENTIMENT_MODEL=vader
```

## 🔄 Running the Pipeline

### Complete Workflow

```bash
# 1. Terminal 1: Extract tweets from Twitter → Kafka
python -m etl.extract.twitter_producer

# 2. Terminal 2: Transform tweets (sentiment) in Flink
python -m etl.transform.flink_sentiment

# 3. Terminal 3: Monitor Kafka topics
docker exec -it reputation-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic processed_tweets \
  --from-beginning

# 4. Terminal 4: Monitor Elasticsearch
curl -X GET "localhost:9200/tweets-reputation-monitoring/_search?pretty" \
  -H "Content-Type: application/json" \
  -d '{"size": 10, "sort": [{"processed_timestamp": {"order": "desc"}}]}'

# 5. Dashboard: http://localhost:5601
```

### Processing Breakdown

#### Extract Phase
- **Module**: `etl/extract/twitter_producer.py`
- **Class**: `TwitterStreamer` (extends `tweepy.StreamingClient`)
- **Output**: Raw tweets → Kafka `raw_tweets` topic
- **Responsibilities**:
  - Connect to Twitter API v2
  - Apply stream filtering rules (keywords)
  - Send raw tweets to Kafka (no transformation)
  - Handle API errors and rate limits

#### Transform Phase
- **Module**: `etl/transform/flink_sentiment.py`
- **Class**: `SentimentAnalysisMapFunction` (extends `MapFunction`)
- **Input**: Raw tweets from Kafka `raw_tweets` topic
- **Output**: Sentiment-enriched tweets → Kafka `processed_tweets` topic
- **Responsibilities**:
  - Parse tweet text
  - Apply sentiment analysis model
  - Enrich with metadata (confidence, lag, timestamp)
  - Handle processing errors gracefully

#### Load Phase
- **Module**: `etl/load/elasticsearch_sink.py` (TODO)
- **Storage**: Elasticsearch index `tweets-reputation-monitoring`
- **Responsibilities**:
  - Consume from Kafka `processed_tweets`
  - Batch write to Elasticsearch
  - Handle connection failures and retries

## 🧪 Development

### Running Tests

```bash
# Run all tests
pytest -v

# Run with coverage
pytest --cov=etl --cov=src tests/

# Run specific test file
pytest tests/test_extraction.py -v
```

### Code Quality

```bash
# Format code
black .

# Lint
flake8 . --max-line-length=100

# Type checking
mypy etl/ src/

# Static analysis
pylint etl/ src/
```

### Adding New Sentiment Models

1. Create new analyzer class in `src/utils/sentiment_analyzer.py`:

```python
class YourSentimentAnalyzer(BaseSentimentAnalyzer):
    def analyze(self, text: str) -> Dict[str, Any]:
        # Implement sentiment analysis
        return {
            'score': float,      # -1 to 1
            'label': str,        # 'positive', 'negative', 'neutral'
            'confidence': float  # 0 to 1
        }
    
    def get_model_version(self) -> str:
        return "your-model-v1"
```

2. Register in `SentimentAnalyzer` factory:

```python
MODELS = {
    'vader': VADERSentimentAnalyzer,
    'your_model': YourSentimentAnalyzer,
}
```

3. Use in configuration:

```yaml
app:
  sentiment_analysis:
    model: "your_model"
```

## 📊 Monitoring & Visualization

### Kibana Dashboards

**1. Real-Time Sentiment Distribution**
- Visualization: Pie chart of sentiment labels
- Query: `_id:*` aggregated by `sentiment_label`

**2. Sentiment Score Over Time**
- Visualization: Line chart
- X-axis: `processed_timestamp` (5-min buckets)
- Y-axis: Average `sentiment_score`

**3. Processing Lag Monitor**
- Visualization: Histogram
- Field: `processing_lag_ms`
- Alert: If avg lag > 5000ms

**4. Tweet Volume**
- Visualization: Area chart
- X-axis: `processed_timestamp`
- Y-axis: Document count

### Health Checks

```bash
# Kafka cluster status
docker exec reputation-kafka kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092

# Elasticsearch cluster health
curl http://localhost:9200/_cluster/health?pretty

# Kibana status
curl http://localhost:5601/api/status

# Flink job status (if running with Flink standalone)
curl http://localhost:8081/v1/jobs
```

### Metrics to Monitor

| Metric | Target | Alert Threshold |
|--------|--------|-----------------|
| Tweet Extraction Rate | > 100 tweets/min | < 50 tweets/min |
| Processing Latency | < 5 seconds | > 10 seconds |
| Sentiment Model Errors | < 1% | > 5% |
| Kafka Consumer Lag | < 1000 messages | > 5000 messages |
| Elasticsearch Index Size | < 10GB | > 50GB |

## 🐛 Troubleshooting

### Common Issues

#### 1. "TWITTER_BEARER_TOKEN not set"
```bash
# Solution: Set environment variable
export TWITTER_BEARER_TOKEN=your_token_here
# Or add to .env file
```

#### 2. "Kafka producer connection refused"
```bash
# Solution: Ensure Kafka is running
docker-compose -f docker/docker-compose.yml up -d kafka

# Verify connection
docker exec reputation-kafka kafka-broker-api-versions.sh --bootstrap-server localhost:9092
```

#### 3. "NLTK VADER data not found"
```bash
# Solution: Download VADER lexicon
python -m nltk.downloader vader_lexicon
```

#### 4. "Elasticsearch connection timeout"
```bash
# Solution: Check ES is running and accessible
curl -X GET "localhost:9200/" -H "Content-Type: application/json"

# If down, restart
docker-compose -f docker/docker-compose.yml restart elasticsearch
```

#### 5. "Flink job fails with 'Kafka source not available'"
```bash
# Solution: Ensure Kafka has data and consumer group is correct
docker exec reputation-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic raw_tweets \
  --from-beginning \
  --max-messages 1
```

### Debug Mode

```bash
# Enable debug logging
export LOG_LEVEL=DEBUG

# Run with verbose output
python -m etl.extract.twitter_producer --verbose

# Check logs
docker-compose -f docker/docker-compose.yml logs -f [service_name]
```

## 📚 Additional Resources

- [Twitter API v2 Documentation](https://developer.twitter.com/en/docs/twitter-api)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Apache Flink Documentation](https://flink.apache.org/what-is-flink/flink-architecture/)
- [Elasticsearch Documentation](https://www.elastic.co/guide/index.html)
- [Kibana User Guide](https://www.elastic.co/guide/en/kibana/current/index.html)

## 🤝 Contributing

1. Fork the repository
2. Create feature branch: `git checkout -b feature/amazing-feature`
3. Commit changes: `git commit -m 'Add amazing feature'`
4. Push to branch: `git push origin feature/amazing-feature`
5. Open Pull Request

## 📝 License

MIT License - See LICENSE file for details

## 👥 Authors

- Data Engineering Team

## 📞 Support

For issues and questions:
- Create GitHub Issue
- Email: engineering@company.com

