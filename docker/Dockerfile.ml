# ML Training Service Dockerfile
FROM tensorflow/tensorflow:2.13.0-gpu

WORKDIR /app

# Install system dependencies including Java for PySpark
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    openjdk-11-jdk \
    && rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Copy requirements
COPY requirements.txt .

# Install ML-specific dependencies
RUN pip install --no-cache-dir \
    pandas \
    numpy \
    scikit-learn \
    matplotlib \
    seaborn \
    loguru \
    python-dotenv \
    joblib \
    pyspark \
    pyarrow

# Copy application code
COPY models/ models/
COPY data/ data/

# Create directories
RUN mkdir -p logs models/saved models/checkpoints

# Environment variables
ENV PYTHONUNBUFFERED=1

# Default command
CMD ["python", "models/train.py", "--data", "hdfs://namenode:9000/stocks/processed/stocks_with_features.parquet", "--use-hdfs", "--epochs", "50"]
