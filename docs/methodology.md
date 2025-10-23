# Methodology

## Research Objectives

This project aims to develop an end-to-end Big Data analytics system for stock market analysis and price prediction using distributed computing frameworks and deep learning techniques.

### Primary Objectives
1. Demonstrate scalable data ingestion from multiple sources
2. Implement distributed data processing using Apache Spark
3. Build accurate prediction models using LSTM neural networks
4. Create an interactive visualization dashboard
5. Deploy containerized microservices architecture

## Data Collection

### Data Sources
- **Yahoo Finance (yfinance)**: Primary source for historical stock data
- **Alpha Vantage API**: Alternative data source for validation
- **Coverage**: Major tech stocks (AAPL, GOOGL, MSFT, AMZN, TSLA, etc.)
- **Time Period**: 5 years (2019-2024)
- **Granularity**: Daily OHLCV (Open, High, Low, Close, Volume)

### Data Characteristics
- **Volume**: ~1M+ records across multiple stocks
- **Features**: 50+ after feature engineering
- **Update Frequency**: Daily batch + real-time streaming

## Data Preprocessing

### 1. Data Cleaning
```
Step 1: Remove null values in price columns
Step 2: Validate data integrity (High >= Low, positive prices)
Step 3: Remove duplicates based on (Symbol, Date)
Step 4: Sort by Symbol and Date
```

### 2. Outlier Detection
- **Method**: Interquartile Range (IQR)
- **Threshold**: Q1 - 3×IQR to Q3 + 3×IQR
- **Action**: Flag outliers for review (not removal)

### 3. Missing Value Handling
- **Strategy**: Forward fill within each stock symbol
- **Rationale**: Preserve time series continuity
- **Alternative**: Linear interpolation for gaps

### 4. Normalization
- **Method**: Min-Max Scaling (0-1 range)
- **Scope**: Per stock symbol to preserve individual characteristics
- **Formula**: X' = (X - X_min) / (X_max - X_min)

## Feature Engineering

### Technical Indicators Calculated

#### 1. **Moving Averages**
- Simple Moving Average (SMA): 5, 10, 20, 50, 200 days
- Exponential Moving Average (EMA): 12, 26 days
- Purpose: Identify trends and support/resistance levels

#### 2. **Momentum Indicators**
- Relative Strength Index (RSI):
  - Period: 14 days
  - Formula: RSI = 100 - (100 / (1 + RS))
  - RS = Average Gain / Average Loss

- MACD (Moving Average Convergence Divergence):
  - MACD Line = EMA(12) - EMA(26)
  - Signal Line = EMA(MACD, 9)
  - Histogram = MACD - Signal

#### 3. **Volatility Indicators**
- Bollinger Bands:
  - Middle Band = SMA(20)
  - Upper Band = Middle + 2×StdDev
  - Lower Band = Middle - 2×StdDev

- Average True Range (ATR):
  - Period: 14 days
  - Measures market volatility

#### 4. **Volume Indicators**
- On-Balance Volume (OBV):
  - Cumulative volume based on price direction
  - Confirms trends

#### 5. **Oscillators**
- Stochastic Oscillator:
  - %K = (Close - Low_14) / (High_14 - Low_14) × 100
  - %D = SMA(%K, 3)

### Time-based Features
- Year, Month, Day, DayOfWeek
- Quarter
- IsMonthEnd, IsQuarterEnd

### Derived Features
- Daily Returns: (Close_t - Close_t-1) / Close_t-1
- Price Change Percentage
- Intraday Range: High - Low
- Volatility (rolling standard deviation)

## Model Development

### LSTM Architecture

#### Network Structure
```
Input Layer: (60 time steps, 10+ features)
    ↓
LSTM Layer 1: 128 units, return_sequences=True
    ↓
Dropout: 0.2
    ↓
LSTM Layer 2: 64 units, return_sequences=False
    ↓
Dropout: 0.2
    ↓
Dense Layer: 32 units, ReLU activation
    ↓
Dropout: 0.1
    ↓
Output Layer: 1 unit (price prediction)
```

#### Hyperparameters
- **Sequence Length**: 60 time steps (2-3 months)
- **Batch Size**: 32
- **Epochs**: 100 (with early stopping)
- **Learning Rate**: 0.001 (Adam optimizer)
- **Loss Function**: Mean Squared Error (MSE)
- **Validation Split**: 20%

#### Training Strategy
1. **Data Split**:
   - Training: 70%
   - Validation: 10%
   - Testing: 20%
   - Sequential split (no shuffling)

2. **Callbacks**:
   - ModelCheckpoint: Save best model
   - EarlyStopping: Patience=15 epochs
   - ReduceLROnPlateau: Reduce LR on plateau

3. **Regularization**:
   - Dropout layers (0.1-0.2)
   - L2 regularization (optional)

### Model Evaluation Metrics

#### 1. **Root Mean Squared Error (RMSE)**
- Formula: √(Σ(y_pred - y_true)² / n)
- Unit: Same as target (dollars)
- Lower is better

#### 2. **Mean Absolute Error (MAE)**
- Formula: Σ|y_pred - y_true| / n
- More robust to outliers than RMSE

#### 3. **R² Score (Coefficient of Determination)**
- Formula: 1 - (SS_res / SS_tot)
- Range: -∞ to 1 (1 is perfect)
- Measures explained variance

#### 4. **Mean Absolute Percentage Error (MAPE)**
- Formula: (1/n) × Σ|(y_true - y_pred) / y_true| × 100
- Percentage-based metric

#### 5. **Directional Accuracy**
- Measures prediction of up/down movement
- Formula: Correct directions / Total predictions
- Critical for trading strategies

### Model Interpretation
- Feature importance analysis
- Error distribution analysis
- Residual plots
- Prediction vs actual comparison

## Big Data Processing

### Apache Spark Configuration
```
Executor Memory: 4GB
Driver Memory: 2GB
Executor Cores: 2
Dynamic Allocation: Enabled
Adaptive Query Execution: Enabled
```

### Spark Operations
1. **Data Loading**: Read from HDFS/Parquet
2. **Transformations**: Map, filter, groupBy, join
3. **Aggregations**: Windowed operations for indicators
4. **Partitioning**: By stock symbol for parallel processing
5. **Caching**: Critical DataFrames cached in memory

### Performance Optimization
- Broadcast joins for small tables
- Partition pruning
- Column pruning
- Predicate pushdown
- Coalesce partitions for output

## Distributed Storage

### HDFS Configuration
- **Replication Factor**: 3
- **Block Size**: 128 MB
- **Data Organization**:
  ```
  /user/stocks/
    ├── raw/
    │   ├── AAPL.parquet
    │   ├── GOOGL.parquet
    │   └── ...
    ├── processed/
    │   └── stocks_with_features.parquet
    └── models/
        └── lstm_checkpoints/
  ```

## Real-time Streaming

### Kafka Configuration
- **Topics**: stock_prices, stock_alerts
- **Partitions**: 3 per topic
- **Replication**: 2
- **Retention**: 7 days

### Stream Processing
1. Producer fetches live data every 60 seconds
2. Messages published to Kafka
3. Consumers process and store in database
4. Trigger predictions on new data

## Visualization

### Dashboard Components
1. **Price Charts**: Candlestick, line charts
2. **Technical Indicators**: Overlay on price chart
3. **Volume Analysis**: Bar charts
4. **Predictions**: Future price forecasts
5. **Performance Metrics**: Model accuracy display

### Technologies
- React for UI framework
- Plotly.js for interactive charts
- Material-UI for components
- Axios for API communication

## Deployment

### Containerization
- Docker for each service
- Docker Compose for orchestration
- Volume mounts for persistent data
- Network isolation

### Services
1. Kafka + Zookeeper
2. HDFS (Namenode + Datanode)
3. Spark (Master + Workers)
4. PostgreSQL
5. Flask API
6. React Frontend (Nginx)

## Validation & Testing

### Unit Tests
- Data validation functions
- Feature engineering correctness
- Model predictions format

### Integration Tests
- API endpoints
- Data pipeline E2E
- Model serving

### Performance Tests
- Processing speed benchmarks
- API response times
- Concurrent user handling

## Limitations & Assumptions

### Limitations
1. Historical patterns may not predict future
2. External events not captured in data
3. Limited to daily predictions
4. No sentiment analysis
5. Market hours not considered

### Assumptions
1. Markets are partially predictable
2. Technical indicators have predictive power
3. Historical patterns repeat
4. Data quality is sufficient
5. No look-ahead bias in features

## Future Work

1. **Model Enhancements**:
   - Attention mechanisms
   - Transformer models
   - Ensemble methods
   - Multi-output predictions

2. **Feature Additions**:
   - News sentiment analysis
   - Social media sentiment
   - Macroeconomic indicators
   - Sector correlation

3. **System Improvements**:
   - Real-time inference
   - Auto-retraining pipeline
   - A/B testing framework
   - Performance monitoring

4. **Deployment**:
   - Cloud deployment (AWS/GCP/Azure)
   - Kubernetes orchestration
   - CI/CD pipeline
   - Auto-scaling

## References

1. Hochreiter, S., & Schmidhuber, J. (1997). Long short-term memory. Neural computation.
2. Brownlee, J. (2018). Deep Learning for Time Series Forecasting.
3. Apache Spark Documentation
4. Hadoop HDFS Design Documentation
5. Murphy, J. J. (1999). Technical Analysis of the Financial Markets.
