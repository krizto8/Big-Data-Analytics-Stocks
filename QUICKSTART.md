# Quick Start Guide

## Prerequisites
- Python 3.8+
- Docker Desktop
- Node.js 18+ (for frontend)
- 8GB+ RAM
- 10GB+ free disk space

## Installation

### 1. Setup Environment (Windows)
```bash
# Run setup script
setup.bat

# Or manually:
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Configure Environment Variables
```bash
# Copy example env file
copy .env.example .env

# Edit .env and add your API keys
# ALPHA_VANTAGE_API_KEY=your_key_here
```

### 3. Start Infrastructure (Docker)
```bash
cd docker
docker-compose up -d

# Check services
docker-compose ps
```

## Running the Pipeline

### Step 1: Data Ingestion
```bash
# Fetch historical data for multiple stocks
python data_ingestion/fetch_historical.py ^
  --symbols AAPL,GOOGL,MSFT,AMZN,TSLA ^
  --start 2019-01-01 ^
  --output-format parquet ^
  --validate

# Output: data/raw/stocks_data_YYYYMMDD_HHMMSS.parquet
```

### Step 2: Data Processing with Spark
```bash
# Preprocessing
spark-submit data_processing/preprocessing.py ^
  --input data/raw/stocks_data_20241020_120000.parquet ^
  --output data/processed/stocks_cleaned.parquet ^
  --format parquet

# Feature Engineering
spark-submit data_processing/feature_engineering.py ^
  --input data/processed/stocks_cleaned.parquet ^
  --output data/processed/stocks_with_features.parquet
```

### Step 3: Train LSTM Model
```bash
python models/train.py ^
  --data data/processed/stocks_with_features.parquet ^
  --sequence-length 60 ^
  --epochs 100 ^
  --batch-size 32 ^
  --lstm-units 128,64 ^
  --dropout 0.2 ^
  --output models/saved/lstm_model.h5

# Model will be saved to models/saved/
```

### Step 4: Start API Server
```bash
python api/app.py

# API will run on http://localhost:5000
# Test: curl http://localhost:5000/api/health
```

### Step 5: Launch Dashboard
```bash
cd frontend
npm install
npm start

# Dashboard will open at http://localhost:3000
```

## API Endpoints

### Get Available Stocks
```bash
curl http://localhost:5000/api/stocks
```

### Get Stock History
```bash
curl "http://localhost:5000/api/stocks/AAPL/history?start_date=2023-01-01"
```

### Get Price Predictions
```bash
curl "http://localhost:5000/api/stocks/AAPL/predict?days=30"
```

### Bulk Analysis
```bash
curl -X POST http://localhost:5000/api/stocks/analyze ^
  -H "Content-Type: application/json" ^
  -d "{\"symbols\": [\"AAPL\", \"GOOGL\", \"MSFT\"]}"
```

### Get Model Metrics
```bash
curl http://localhost:5000/api/metrics
```

## Real-time Streaming (Optional)

### Start Kafka Producer
```bash
python data_ingestion/streaming_producer.py ^
  --symbols AAPL,GOOGL,MSFT ^
  --interval 60 ^
  --topic stock_prices
```

## Docker Deployment

### Build and Start All Services
```bash
cd docker
docker-compose up -d --build

# View logs
docker-compose logs -f

# Stop services
docker-compose down
```

### Access Services
- Frontend: http://localhost:3000
- API: http://localhost:5000
- Spark Master UI: http://localhost:8080
- HDFS Namenode: http://localhost:9870
- Kafka: localhost:9093

## Troubleshooting

### Port Already in Use
```bash
# Check what's using the port
netstat -ano | findstr :5000

# Kill the process
taskkill /PID <process_id> /F
```

### Docker Issues
```bash
# Restart Docker Desktop
# Or restart specific service
docker-compose restart api

# View logs
docker-compose logs api
```

### Model Not Loading
```bash
# Check if model file exists
dir models\saved\lstm_model.h5

# Retrain if needed
python models/train.py --data data/processed/stocks_with_features.parquet
```

### Spark Errors
```bash
# Increase memory
set SPARK_EXECUTOR_MEMORY=6g
set SPARK_DRIVER_MEMORY=4g

# Run again
spark-submit data_processing/preprocessing.py ...
```

## Performance Tips

1. **Data Volume**: Start with 1-2 stocks, then scale up
2. **Sequence Length**: Shorter = faster training (try 30)
3. **Epochs**: Start with 50, increase if underfitting
4. **Batch Size**: Increase to 64 if you have enough RAM

## Next Steps

1. Explore Jupyter notebooks in `notebooks/`
2. Read full documentation in `docs/`
3. Customize model architecture in `models/lstm_model.py`
4. Add more technical indicators in `data_processing/feature_engineering.py`
5. Enhance dashboard with more visualizations

## Support

For issues and questions:
1. Check logs in `logs/` directory
2. Review documentation in `docs/`
3. Check Docker container logs
4. Verify environment variables in `.env`
