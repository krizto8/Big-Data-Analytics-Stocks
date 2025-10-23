"""
Flask REST API for Stock Market Analysis
Serves predictions and analysis endpoints
"""

from flask import Flask, request, jsonify
from flask_cors import CORS
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import sys
import os
from pathlib import Path
from loguru import logger

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from models.lstm_model import StockPriceLSTM
from data_ingestion.fetch_historical import StockDataFetcher

# Initialize Flask app
app = Flask(__name__)
CORS(app)

# Configure logging
logger.add("logs/api.log", rotation="500 MB", level="INFO")

# Global model instance
lstm_model = None
data_fetcher = StockDataFetcher()


def load_model():
    """Load trained LSTM model"""
    global lstm_model
    try:
        model_path = os.getenv('MODEL_PATH', 'models/saved/lstm_model.h5')
        lstm_model = StockPriceLSTM()
        lstm_model.load_model(model_path)
        logger.info("Model loaded successfully")
    except Exception as e:
        logger.error(f"Failed to load model: {str(e)}")
        lstm_model = None


@app.route('/api/health', methods=['GET'])
def health_check():
    """Health check endpoint"""
    return jsonify({
        'status': 'healthy',
        'timestamp': datetime.now().isoformat(),
        'model_loaded': lstm_model is not None
    })


@app.route('/api/stocks', methods=['GET'])
def get_available_stocks():
    """Get list of available stocks"""
    default_symbols = os.getenv('DEFAULT_SYMBOLS', 'AAPL,GOOGL,MSFT,AMZN,TSLA,META,NVDA').split(',')
    
    # Return stock symbols with static info to avoid Yahoo Finance rate limiting
    stock_names = {
        'AAPL': 'Apple Inc.',
        'GOOGL': 'Alphabet Inc.',
        'MSFT': 'Microsoft Corporation',
        'AMZN': 'Amazon.com Inc.',
        'TSLA': 'Tesla Inc.',
        'META': 'Meta Platforms Inc.',
        'NVDA': 'NVIDIA Corporation'
    }
    
    stocks_info = []
    for symbol in default_symbols:
        stocks_info.append({
            'symbol': symbol,
            'name': stock_names.get(symbol, symbol),
            'sector': 'Technology',
            'currency': 'USD'
        })
    
    return jsonify({
        'count': len(stocks_info),
        'stocks': stocks_info
    })


@app.route('/api/stocks/<symbol>/history', methods=['GET'])
def get_stock_history(symbol):
    """
    Get historical stock data from Yahoo Finance
    Query params: start_date, end_date, interval
    """
    try:
        start_date = request.args.get('start_date', '2023-01-01')
        end_date = request.args.get('end_date', datetime.now().strftime('%Y-%m-%d'))
        interval = request.args.get('interval', '1d')
        
        logger.info(f"Fetching live data for {symbol}")
        
        df = data_fetcher.fetch_stock_data(symbol, start_date, end_date, interval)
        
        if df is None or df.empty:
            return jsonify({'error': 'No data found'}), 404
        
        # Convert to JSON
        data = df.to_dict('records')
        
        # Calculate summary statistics
        summary = {
            'current_price': float(df.iloc[-1]['Close']),
            'open_price': float(df.iloc[-1]['Open']),
            'high': float(df['High'].max()),
            'low': float(df['Low'].min()),
            'avg_volume': float(df['Volume'].mean()),
            'price_change': float(df.iloc[-1]['Close'] - df.iloc[0]['Close']),
            'price_change_pct': float((df.iloc[-1]['Close'] - df.iloc[0]['Close']) / df.iloc[0]['Close'] * 100)
        }
        
        return jsonify({
            'symbol': symbol,
            'data': data,
            'summary': summary,
            'count': len(data)
        })
        
    except Exception as e:
        logger.error(f"Error fetching history for {symbol}: {str(e)}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/stocks/<symbol>/predict', methods=['GET'])
def predict_stock_price(symbol):
    """
    Predict future stock prices
    Query params: days (number of days to predict)
    """
    try:
        if lstm_model is None:
            return jsonify({'error': 'Model not loaded'}), 500
        
        days = int(request.args.get('days', 30))
        
        logger.info(f"Predicting {days} days for {symbol}")
        
        # Fetch recent data
        end_date = datetime.now().strftime('%Y-%m-%d')
        start_date = (datetime.now() - timedelta(days=365)).strftime('%Y-%m-%d')
        
        df = data_fetcher.fetch_stock_data(symbol, start_date, end_date)
        
        if df is None or df.empty:
            return jsonify({'error': 'Insufficient data'}), 404
        
        # Prepare last sequence
        # This is simplified - in production, you'd need to preprocess with same pipeline
        feature_cols = ['Open', 'High', 'Low', 'Close', 'Volume']
        last_data = df[feature_cols].tail(lstm_model.sequence_length).values
        
        # Scale
        scaled_data = lstm_model.scaler.transform(last_data)
        
        # Predict
        predictions = lstm_model.predict_next_days(scaled_data, n_days=days)
        
        # Inverse transform
        predictions_original = lstm_model.inverse_transform_predictions(predictions)
        
        # Create prediction dates
        last_date = pd.to_datetime(df['Date'].iloc[-1])
        prediction_dates = [
            (last_date + timedelta(days=i+1)).strftime('%Y-%m-%d')
            for i in range(days)
        ]
        
        # Format response
        predictions_data = [
            {'date': date, 'predicted_price': float(price)}
            for date, price in zip(prediction_dates, predictions_original)
        ]
        
        return jsonify({
            'symbol': symbol,
            'current_price': float(df.iloc[-1]['Close']),
            'predictions': predictions_data,
            'confidence': 'medium'  # Could add confidence intervals
        })
        
    except Exception as e:
        logger.error(f"Error predicting {symbol}: {str(e)}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/stocks/analyze', methods=['POST'])
def analyze_stocks():
    """
    Perform technical analysis on multiple stocks
    Body: {"symbols": ["AAPL", "GOOGL", ...]}
    """
    try:
        data = request.get_json()
        symbols = data.get('symbols', [])
        
        if not symbols:
            return jsonify({'error': 'No symbols provided'}), 400
        
        results = []
        
        for symbol in symbols:
            df = data_fetcher.fetch_stock_data(
                symbol,
                start_date=(datetime.now() - timedelta(days=90)).strftime('%Y-%m-%d')
            )
            
            if df is not None and not df.empty:
                # Calculate basic metrics
                current_price = float(df.iloc[-1]['Close'])
                prev_price = float(df.iloc[-2]['Close'])
                price_change = current_price - prev_price
                price_change_pct = (price_change / prev_price) * 100
                
                # Calculate simple moving averages
                sma_20 = float(df['Close'].tail(20).mean())
                sma_50 = float(df['Close'].tail(50).mean())
                
                # Trend
                trend = 'bullish' if current_price > sma_20 > sma_50 else 'bearish'
                
                results.append({
                    'symbol': symbol,
                    'current_price': current_price,
                    'price_change': price_change,
                    'price_change_pct': price_change_pct,
                    'sma_20': sma_20,
                    'sma_50': sma_50,
                    'trend': trend,
                    'volume': float(df.iloc[-1]['Volume'])
                })
        
        return jsonify({
            'timestamp': datetime.now().isoformat(),
            'analysis': results
        })
        
    except Exception as e:
        logger.error(f"Error in bulk analysis: {str(e)}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/metrics', methods=['GET'])
def get_model_metrics():
    """Get model performance metrics"""
    try:
        import json
        
        metrics_path = 'models/saved/lstm_model_metrics.json'
        
        if not os.path.exists(metrics_path):
            return jsonify({'error': 'Metrics not found'}), 404
        
        with open(metrics_path, 'r') as f:
            metrics = json.load(f)
        
        return jsonify(metrics)
        
    except Exception as e:
        logger.error(f"Error fetching metrics: {str(e)}")
        return jsonify({'error': str(e)}), 500


@app.errorhandler(404)
def not_found(error):
    return jsonify({'error': 'Endpoint not found'}), 404


@app.errorhandler(500)
def internal_error(error):
    return jsonify({'error': 'Internal server error'}), 500


if __name__ == '__main__':
    # Load model on startup
    load_model()
    
    # Get config from environment
    host = os.getenv('API_HOST', '0.0.0.0')
    port = int(os.getenv('API_PORT', 5000))
    debug = os.getenv('FLASK_DEBUG', 'True') == 'True'
    
    logger.info(f"Starting API server on {host}:{port}")
    
    app.run(host=host, port=port, debug=debug)
