"""
LSTM Model Training Pipeline
"""

import pandas as pd
import numpy as np
import argparse
from pathlib import Path
import sys
from loguru import logger
from lstm_model import StockPriceLSTM, calculate_metrics

logger.add("logs/training.log", rotation="500 MB", level="INFO")


def load_processed_data(data_path, use_hdfs=False):
    """Load preprocessed data from local filesystem or HDFS"""
    logger.info(f"Loading data from {data_path} (HDFS: {use_hdfs})")
    
    if use_hdfs or data_path.startswith('hdfs://'):
        # Load from HDFS using PySpark
        from pyspark.sql import SparkSession
        
        spark = SparkSession.builder \
            .appName("LoadTrainingData") \
            .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
            .getOrCreate()
        
        logger.info("Reading from HDFS with Spark...")
        spark_df = spark.read.parquet(data_path)
        
        # Convert to pandas
        df = spark_df.toPandas()
        spark.stop()
        
    elif data_path.endswith('.parquet'):
        df = pd.read_parquet(data_path)
    elif data_path.endswith('.csv'):
        df = pd.read_csv(data_path)
    else:
        raise ValueError("Unsupported file format")
    
    logger.info(f"Loaded {len(df)} records")
    return df


def main():
    parser = argparse.ArgumentParser(description='Train LSTM model for stock prediction')
    parser.add_argument('--data', type=str, required=True, help='Path to processed data')
    parser.add_argument('--use-hdfs', action='store_true', help='Read data from HDFS')
    parser.add_argument('--symbol', type=str, default=None, help='Stock symbol to train on')
    parser.add_argument('--sequence-length', type=int, default=60, help='Sequence length')
    parser.add_argument('--epochs', type=int, default=100, help='Number of epochs')
    parser.add_argument('--batch-size', type=int, default=32, help='Batch size')
    parser.add_argument('--lstm-units', type=str, default='128,64', 
                       help='LSTM units (comma-separated)')
    parser.add_argument('--dropout', type=float, default=0.2, help='Dropout rate')
    parser.add_argument('--output', type=str, default='models/saved/lstm_model.h5',
                       help='Output model path')
    
    args = parser.parse_args()
    
    try:
        # Load data
        df = load_processed_data(args.data, use_hdfs=args.use_hdfs)
        
        # Filter by symbol if specified
        if args.symbol:
            df = df[df['Symbol'] == args.symbol]
            logger.info(f"Training on {args.symbol} only")
        
        # Sort by date
        df = df.sort_values(['Symbol', 'Date'])
        
        # Initialize model
        lstm_model = StockPriceLSTM(sequence_length=args.sequence_length)
        
        # Prepare data
        feature_cols = [
            'Open', 'High', 'Low', 'Close', 'Volume',
            'SMA_5', 'SMA_10', 'SMA_20', 'SMA_50',
            'RSI', 'MACD', 'MACD_Signal',
            'BB_Upper', 'BB_Middle', 'BB_Lower',
            'ATR', 'OBV'
        ]
        
        X, y, used_features = lstm_model.prepare_data(
            df, 
            target_col='Close',
            feature_cols=feature_cols
        )
        
        logger.info(f"Features used: {used_features}")
        
        # Split data
        (X_train, y_train), (X_val, y_val), (X_test, y_test) = lstm_model.split_data(X, y)
        
        # Build model
        lstm_units = [int(x) for x in args.lstm_units.split(',')]
        lstm_model.build_model(lstm_units=lstm_units, dropout_rate=args.dropout)
        
        # Train
        logger.info("Starting training...")
        history = lstm_model.train(
            X_train, y_train,
            X_val, y_val,
            epochs=args.epochs,
            batch_size=args.batch_size
        )
        
        # Evaluate
        logger.info("Evaluating on test set...")
        test_metrics = lstm_model.evaluate(X_test, y_test)
        
        # Make predictions on test set
        y_pred_scaled = lstm_model.predict(X_test)
        
        # Inverse transform
        y_test_original = lstm_model.inverse_transform_predictions(y_test)
        y_pred_original = lstm_model.inverse_transform_predictions(y_pred_scaled)
        
        # Calculate additional metrics
        metrics = calculate_metrics(y_test_original, y_pred_original)
        
        logger.info("=" * 50)
        logger.info("FINAL METRICS:")
        logger.info(f"RMSE: ${metrics['RMSE']:.2f}")
        logger.info(f"MAE: ${metrics['MAE']:.2f}")
        logger.info(f"R² Score: {metrics['R2']:.4f}")
        logger.info(f"Directional Accuracy: {metrics['Directional_Accuracy']:.2%}")
        logger.info("=" * 50)
        
        # Save model
        lstm_model.save_model(args.output)
        
        # Plot training history
        lstm_model.plot_training_history()
        
        # Save metrics
        import json
        metrics_path = args.output.replace('.h5', '_metrics.json')
        with open(metrics_path, 'w') as f:
            json.dump(metrics, f, indent=4)
        
        logger.info(f"Training completed successfully!")
        logger.info(f"Model saved to: {args.output}")
        
    except Exception as e:
        logger.error(f"Training failed: {str(e)}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
