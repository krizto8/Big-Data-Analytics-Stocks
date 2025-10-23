"""
Kafka Streaming Producer for Real-time Stock Data
Streams stock price updates to Kafka topics
"""

import json
import time
import os
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import yfinance as yf
from loguru import logger
from dotenv import load_dotenv
import schedule

# Load environment variables
load_dotenv()

logger.add("logs/streaming_producer.log", rotation="500 MB", level="INFO")


class StockStreamingProducer:
    """Produces real-time stock data to Kafka"""
    
    def __init__(self, bootstrap_servers=None, topic=None):
        """Initialize Kafka producer"""
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            'KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'
        )
        self.topic = topic or os.getenv('KAFKA_TOPIC_STOCKS', 'stock_prices')
        
        logger.info(f"Initializing Kafka producer: {self.bootstrap_servers}")
        
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers.split(','),
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8'),
                acks='all',
                retries=3,
                max_in_flight_requests_per_connection=1
            )
            logger.info("Kafka producer initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {str(e)}")
            raise
    
    def fetch_current_price(self, symbol):
        """Fetch current price for a stock symbol"""
        try:
            ticker = yf.Ticker(symbol)
            data = ticker.history(period='1d', interval='1m')
            
            if data.empty:
                logger.warning(f"No data available for {symbol}")
                return None
            
            latest = data.iloc[-1]
            
            return {
                'symbol': symbol,
                'timestamp': datetime.now().isoformat(),
                'open': float(latest['Open']),
                'high': float(latest['High']),
                'low': float(latest['Low']),
                'close': float(latest['Close']),
                'volume': int(latest['Volume']),
                'price': float(latest['Close'])
            }
        except Exception as e:
            logger.error(f"Error fetching data for {symbol}: {str(e)}")
            return None
    
    def send_to_kafka(self, data):
        """Send data to Kafka topic"""
        try:
            future = self.producer.send(
                self.topic,
                key=data['symbol'],
                value=data
            )
            
            # Wait for send to complete
            record_metadata = future.get(timeout=10)
            
            logger.info(
                f"Sent {data['symbol']} to partition {record_metadata.partition} "
                f"at offset {record_metadata.offset}"
            )
            return True
            
        except KafkaError as e:
            logger.error(f"Failed to send data to Kafka: {str(e)}")
            return False
    
    def stream_stock_data(self, symbols, interval=60):
        """
        Stream stock data for multiple symbols
        
        Args:
            symbols (list): List of stock symbols
            interval (int): Update interval in seconds
        """
        logger.info(f"Starting streaming for symbols: {symbols}")
        logger.info(f"Update interval: {interval} seconds")
        
        def fetch_and_send():
            for symbol in symbols:
                data = self.fetch_current_price(symbol)
                if data:
                    self.send_to_kafka(data)
                    logger.info(f"{symbol}: ${data['price']:.2f}")
                time.sleep(1)  # Rate limiting between stocks
        
        # Schedule the job
        schedule.every(interval).seconds.do(fetch_and_send)
        
        # Initial fetch
        fetch_and_send()
        
        # Run scheduler
        logger.info("Streaming started. Press Ctrl+C to stop.")
        try:
            while True:
                schedule.run_pending()
                time.sleep(1)
        except KeyboardInterrupt:
            logger.info("Streaming stopped by user")
            self.close()
    
    def close(self):
        """Close the Kafka producer"""
        logger.info("Closing Kafka producer")
        self.producer.flush()
        self.producer.close()


def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Stream stock data to Kafka')
    parser.add_argument('--symbols', type=str, 
                       default='AAPL,GOOGL,MSFT,AMZN,TSLA',
                       help='Comma-separated stock symbols')
    parser.add_argument('--interval', type=int, default=60,
                       help='Update interval in seconds')
    parser.add_argument('--topic', type=str, default='stock_prices',
                       help='Kafka topic name')
    
    args = parser.parse_args()
    
    symbols = [s.strip().upper() for s in args.symbols.split(',')]
    
    producer = StockStreamingProducer(topic=args.topic)
    producer.stream_stock_data(symbols, interval=args.interval)


if __name__ == "__main__":
    main()
