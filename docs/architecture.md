# Project Architecture

## System Overview

The Stock Market Analysis and Prediction system is built using a microservices architecture with Big Data processing capabilities. It consists of multiple interconnected components designed for scalability, fault tolerance, and real-time processing.

## Architecture Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│                        Data Sources Layer                         │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │ Yahoo Finance│  │Alpha Vantage │  │  Finnhub API │          │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘          │
└─────────┼──────────────────┼──────────────────┼──────────────────┘
          │                  │                  │
          └──────────────────┼──────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│                     Data Ingestion Layer                          │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  Python Scripts (yfinance + Alpha Vantage)              │    │
│  │  - fetch_historical.py (Batch processing)               │    │
│  │  - streaming_producer.py (Real-time streaming)          │    │
│  └──────────────┬──────────────────────────────────────────┘    │
└─────────────────┼───────────────────────────────────────────────┘
                  │
      ┌───────────┴───────────┐
      │                       │
      ▼                       ▼
┌──────────┐          ┌──────────────┐
│  Apache  │          │    Hadoop    │
│  Kafka   │◄────────►│     HDFS     │
│(Streaming)          │  (Storage)   │
└────┬─────┘          └──────┬───────┘
     │                       │
     │                       │
     └───────────┬───────────┘
                 │
                 ▼
┌──────────────────────────────────────────────────────────────────┐
│                    Data Processing Layer                          │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │                   Apache Spark (PySpark)                │    │
│  │  ┌─────────────────┐  ┌─────────────────────────────┐  │    │
│  │  │  Preprocessing  │  │   Feature Engineering       │  │    │
│  │  │  - Cleaning     │  │   - Technical Indicators    │  │    │
│  │  │  - Validation   │  │   - SMA, EMA, RSI, MACD    │  │    │
│  │  │  - Outlier Det. │  │   - Bollinger Bands, ATR    │  │    │
│  │  └─────────────────┘  └─────────────────────────────┘  │    │
│  └─────────────────────────────────────────────────────────┘    │
└──────────────────────────────┬───────────────────────────────────┘
                               │
                               ▼
┌──────────────────────────────────────────────────────────────────┐
│                      ML/DL Model Layer                            │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │              LSTM Neural Network (TensorFlow)           │    │
│  │                                                         │    │
│  │  Input → LSTM(128) → Dropout → LSTM(64) → Dropout →   │    │
│  │                                                         │    │
│  │  → Dense(32) → Dropout → Output(1)                     │    │
│  │                                                         │    │
│  │  - Sequence Length: 60 time steps                      │    │
│  │  - Features: 10+ technical indicators                  │    │
│  │  - Optimizer: Adam (lr=0.001)                          │    │
│  │  - Loss: MSE                                           │    │
│  └─────────────────────────────────────────────────────────┘    │
└──────────────────────────────┬───────────────────────────────────┘
                               │
                               ▼
┌──────────────────────────────────────────────────────────────────┐
│                      Application Layer                            │
│  ┌──────────────────────┐     ┌──────────────────────────┐      │
│  │   Flask REST API     │     │    React Dashboard       │      │
│  │                      │     │                          │      │
│  │  Endpoints:          │◄───►│  Components:             │      │
│  │  - /api/stocks       │     │  - Stock Selector        │      │
│  │  - /api/history      │     │  - Price Charts          │      │
│  │  - /api/predict      │     │  - Volume Analysis       │      │
│  │  - /api/analyze      │     │  - Predictions View      │      │
│  │  - /api/metrics      │     │  - Metrics Dashboard     │      │
│  └──────────────────────┘     └──────────────────────────┘      │
└──────────────────────────────────────────────────────────────────┘
                               │
                               ▼
┌──────────────────────────────────────────────────────────────────┐
│                    Deployment Layer                               │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │                  Docker Containers                      │    │
│  │  - Kafka + Zookeeper                                    │    │
│  │  - HDFS (Namenode + Datanode)                          │    │
│  │  - Spark (Master + Worker)                             │    │
│  │  - PostgreSQL                                          │    │
│  │  - Flask API                                           │    │
│  │  - React Frontend (Nginx)                              │    │
│  └─────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────┘
```

## Component Details

### 1. Data Ingestion Layer
- **Batch Processing**: Historical data fetching using yfinance
- **Real-time Streaming**: Kafka producer for live price updates
- **Data Validation**: Quality checks and error handling

### 2. Storage Layer
- **HDFS**: Distributed storage for large datasets
- **PostgreSQL**: Metadata and structured data storage
- **Local Storage**: Model checkpoints and processed data

### 3. Processing Layer
- **Spark Preprocessing**: Data cleaning, normalization, outlier detection
- **Feature Engineering**: Technical indicators calculation
- **Distributed Computing**: Parallel processing across multiple nodes

### 4. Model Layer
- **LSTM Architecture**: Deep learning for time series prediction
- **Training Pipeline**: Automated training with early stopping
- **Model Versioning**: Checkpoint management and version control

### 5. API Layer
- **RESTful Endpoints**: JSON-based communication
- **CORS Support**: Cross-origin resource sharing
- **Error Handling**: Comprehensive error responses

### 6. Frontend Layer
- **React Components**: Modular UI components
- **Visualization**: Plotly.js for interactive charts
- **Material-UI**: Consistent design system

## Data Flow

### Batch Processing Flow
1. Fetch historical data from APIs
2. Store raw data in HDFS
3. Spark reads from HDFS
4. Preprocessing and feature engineering
5. Store processed data
6. Model training
7. Save trained model

### Real-time Processing Flow
1. Streaming producer fetches live prices
2. Publish to Kafka topics
3. Consumer processes stream
4. Update database
5. Trigger predictions
6. Push updates to frontend via WebSocket (future)

### Prediction Flow
1. User selects stock symbol
2. Frontend requests prediction from API
3. API loads trained model
4. Fetch recent data for sequence
5. Generate predictions
6. Return formatted results
7. Render visualization

## Scalability Considerations

### Horizontal Scaling
- Kafka: Add more brokers
- Spark: Add worker nodes
- API: Load balancer with multiple instances

### Vertical Scaling
- Increase executor memory for Spark
- Upgrade database resources
- Optimize model size

## Security

- Environment variables for sensitive data
- API rate limiting
- Input validation and sanitization
- HTTPS for production deployment

## Monitoring & Logging

- Loguru for structured logging
- Spark UI for job monitoring
- Kafka monitoring tools
- Custom metrics dashboard

## Future Enhancements

1. WebSocket for real-time updates
2. Redis caching layer
3. A/B testing for models
4. Multi-model ensemble
5. Auto-scaling with Kubernetes
6. Advanced authentication
7. GraphQL API
