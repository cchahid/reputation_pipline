# CONTRIBUTING.md - Development Guide

## Welcome Contributors!

This document provides guidelines for contributing to the Real-Time Brand Reputation Monitoring Pipeline.

## Development Setup

### 1. Clone Repository
```bash
git clone <repository_url>
cd reputation_pipeline
```

### 2. Set Up Development Environment

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies (including dev tools)
pip install -r requirements.txt
pip install black flake8 pylint mypy pytest pytest-cov

# Set up pre-commit hooks (optional)
pre-commit install
```

### 3. Configure Environment

```bash
# Copy env template
cp .env.example .env

# Edit .env with your credentials
# TWITTER_BEARER_TOKEN=your_token_here
# etc.
```

### 4. Start Docker Services (for integration testing)

```bash
cd docker
docker-compose up -d

# Verify services
docker-compose ps
```

## Development Workflow

### Code Organization

The project follows **strict ETL modularity**:

- **`etl/extract/`**: Data extraction (Twitter API → Kafka)
  - Only responsible for data ingestion
  - NO transformation or enrichment
  - Should fail fast if source is unavailable

- **`etl/transform/`**: Data transformation (Kafka → sentiment analysis → Kafka/ES)
  - Only responsible for applying business logic
  - NO extraction logic
  - Should handle errors gracefully

- **`etl/load/`**: Data loading (Kafka/batch → Elasticsearch)
  - Only responsible for storing processed data
  - NO extraction or transformation
  - Should retry on transient failures

- **`src/utils/`**: Reusable utilities
  - `logger.py`: Centralized logging
  - `config_loader.py`: Configuration management
  - `sentiment_analyzer.py`: Pluggable sentiment models

- **`src/validation/`**: Data validation
  - `schemas.py`: JSON schema definitions
  - `config_validator.py`: Configuration validation

### Code Style

We follow **PEP 8** with extensions:

```bash
# Format code with Black
black etl/ src/ tests/

# Check style with Flake8
flake8 etl/ src/ tests/ --max-line-length=100

# Static analysis with Pylint
pylint etl/ src/ --max-line-length=100

# Type checking with Mypy
mypy etl/ src/
```

### Writing Tests

```bash
# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ --cov=etl --cov=src --cov-report=html

# Run specific test
pytest tests/test_extraction.py::test_twitter_streamer_initialization -v
```

**Test Structure:**
- Use `pytest` fixtures for setup/teardown
- Mock external dependencies (Kafka, Twitter API, Elasticsearch)
- Test happy path and error cases
- Keep tests focused and independent

Example:
```python
@pytest.fixture
def mock_kafka_producer():
    with patch('kafka.KafkaProducer') as mock:
        yield mock

def test_twitter_streamer_sends_to_kafka(mock_kafka_producer):
    # Arrange
    streamer = TwitterStreamer(bearer_token='test')
    
    # Act
    streamer.on_tweet(mock_tweet)
    
    # Assert
    mock_kafka_producer.send.assert_called_once()
```

## Common Development Tasks

### Adding a New Sentiment Model

1. Create analyzer class in `src/utils/sentiment_analyzer.py`:
```python
class MyModelAnalyzer(BaseSentimentAnalyzer):
    def analyze(self, text: str) -> Dict[str, Any]:
        # Implementation
        return {'score': 0.5, 'label': 'positive', 'confidence': 0.9}
```

2. Register in factory:
```python
class SentimentAnalyzer:
    MODELS = {
        'my_model': MyModelAnalyzer,
    }
```

3. Update config:
```yaml
app:
  sentiment_analysis:
    model: "my_model"
```

4. Write tests:
```python
def test_my_model_analyzer_positive_sentiment():
    analyzer = MyModelAnalyzer()
    result = analyzer.analyze("This is great!")
    assert result['label'] == 'positive'
```

### Adding a New Configuration Parameter

1. Add to `config/config.yaml`:
```yaml
app:
  new_setting: ${NEW_ENV_VAR:-default_value}
```

2. Use in code:
```python
from src.utils.config_loader import load_config, get_config_value

config = load_config()
value = get_config_value(config, 'app.new_setting')
```

3. Document in `.env.example`:
```bash
# New Setting Description
NEW_ENV_VAR=default_value
```

### Debugging Issues

```bash
# Enable debug logging
export LOG_LEVEL=DEBUG
python main.py --extract

# Check Kafka topics
docker exec reputation-kafka kafka-topics.sh \
  --list --bootstrap-server localhost:9092

# Consume from Kafka topic
docker exec reputation-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic raw_tweets \
  --from-beginning

# Query Elasticsearch
curl -X GET "localhost:9200/tweets-reputation-monitoring/_search?pretty"

# View Docker logs
docker-compose -f docker/docker-compose.yml logs -f [service_name]
```

## Git Workflow

### Branch Naming
- Feature: `feature/description`
- Bug fix: `fix/description`
- Documentation: `docs/description`

Example:
```bash
git checkout -b feature/add-huggingface-sentiment-model
```

### Commit Messages

Follow **Conventional Commits**:

```
<type>(<scope>): <subject>

<body>

<footer>
```

Types: `feat`, `fix`, `docs`, `style`, `refactor`, `test`, `chore`

Example:
```
feat(sentiment): add huggingface transformer model

- Implemented DistilBERT-based sentiment analyzer
- Added model configuration in config.yaml
- Achieved 92% accuracy on test dataset

Closes #42
```

### Pull Request Process

1. Create feature branch
2. Make changes and write tests
3. Ensure all tests pass: `pytest tests/ -v`
4. Run linters: `black`, `flake8`, `pylint`, `mypy`
5. Push to branch
6. Create Pull Request with:
   - Clear description of changes
   - Link to related issues
   - Screenshot/output if applicable

## Performance Optimization

### Profiling

```bash
# Profile sentiment analysis
python -m cProfile -s cumulative -m etl.transform.flink_sentiment

# Memory profiling
pip install memory-profiler
python -m memory_profiler etl/transform/flink_sentiment.py
```

### Monitoring

Track these metrics:
- **Extract Phase**: Tweets/second, API errors
- **Transform Phase**: Latency, errors, sentiment distribution
- **Load Phase**: Indexing rate, bulk failures

## Documentation

- Update `README.md` for user-facing changes
- Add docstrings to all public functions/classes
- Keep `.env.example` synchronized with code
- Update architecture diagrams in `docs/` if applicable

## Reporting Issues

When reporting bugs, include:
- Description of the issue
- Steps to reproduce
- Expected vs actual behavior
- Logs (with `LOG_LEVEL=DEBUG`)
- Environment (Python version, OS, Docker versions)

Example:
```markdown
### Bug: Twitter stream disconnects after 1 hour

**Steps to Reproduce:**
1. Start twitter_producer.py
2. Wait 60 minutes
3. Observe stream stops

**Expected:** Stream continues indefinitely
**Actual:** Stream disconnects with no error

**Environment:**
- Python 3.9.2
- tweepy 4.14.0
- Logs attached (DEBUG level)
```

## Questions?

- Check existing Issues/PRs
- Review documentation in README.md
- Ask in project discussions
- Email: engineering@company.com

Thank you for contributing! 🚀

