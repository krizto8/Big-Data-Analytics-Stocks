"""
Data Ingestion Module - Historical Stock Data Fetcher
Fetches large-scale historical stock data from Yahoo Finance
"""

import yfinance as yf
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import os
import sys
import argparse
import yaml
from pathlib import Path
from loguru import logger
from tqdm import tqdm
import time

# Setup logging
logger.add("logs/data_ingestion.log", rotation="500 MB", level="INFO")


class StockDataFetcher:
    """Fetches and stores historical stock data"""
    
    def __init__(self, config_path="data_ingestion/config.yaml"):
        """Initialize the fetcher with configuration"""
        self.config = self._load_config(config_path)
        self.output_dir = Path("data/raw")
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
    def _load_config(self, config_path):
        """Load configuration from YAML file"""
        try:
            with open(config_path, 'r') as f:
                return yaml.safe_load(f)
        except FileNotFoundError:
            logger.warning(f"Config file not found at {config_path}, using defaults")
            return {
                'start_date': '2019-01-01',
                'end_date': datetime.now().strftime('%Y-%m-%d'),
                'interval': '1d'
            }
    
    def fetch_stock_data(self, symbol, start_date=None, end_date=None, interval='1d'):
        """
        Fetch historical data for a single stock
        
        Args:
            symbol (str): Stock ticker symbol
            start_date (str): Start date (YYYY-MM-DD)
            end_date (str): End date (YYYY-MM-DD)
            interval (str): Data interval (1d, 1h, 1m, etc.)
            
        Returns:
            pd.DataFrame: Historical stock data
        """
        try:
            logger.info(f"Fetching data for {symbol}")
            
            # Add retry logic with delays for rate limiting
            import time
            max_retries = 3
            retry_delay = 2
            
            for attempt in range(max_retries):
                try:
                    ticker = yf.Ticker(symbol)
                    df = ticker.history(
                        start=start_date or self.config['start_date'],
                        end=end_date or self.config['end_date'],
                        interval=interval
                    )
                    
                    if not df.empty:
                        break
                        
                    if attempt < max_retries - 1:
                        logger.warning(f"Empty data for {symbol}, retry {attempt + 1}/{max_retries}")
                        time.sleep(retry_delay)
                        retry_delay *= 2  # Exponential backoff
                except Exception as e:
                    if attempt < max_retries - 1:
                        logger.warning(f"Error fetching {symbol} (attempt {attempt + 1}): {str(e)}")
                        time.sleep(retry_delay)
                        retry_delay *= 2
                    else:
                        raise
            
            if df.empty:
                logger.warning(f"No data found for {symbol}")
                return None
            
            # Add metadata
            df['Symbol'] = symbol
            df['FetchDate'] = datetime.now()
            
            # Reset index to make Date a column
            df.reset_index(inplace=True)
            
            logger.info(f"Fetched {len(df)} records for {symbol}")
            return df
            
        except Exception as e:
            logger.error(f"Error fetching data for {symbol}: {str(e)}")
            return None
    
    def fetch_multiple_stocks(self, symbols, start_date=None, end_date=None):
        """
        Fetch data for multiple stocks
        
        Args:
            symbols (list): List of stock ticker symbols
            start_date (str): Start date
            end_date (str): End date
            
        Returns:
            pd.DataFrame: Combined dataframe for all stocks
        """
        all_data = []
        
        for symbol in tqdm(symbols, desc="Fetching stocks"):
            df = self.fetch_stock_data(symbol, start_date, end_date)
            if df is not None:
                all_data.append(df)
            time.sleep(0.5)  # Rate limiting
        
        if not all_data:
            logger.error("No data fetched for any symbols")
            return None
        
        combined_df = pd.concat(all_data, ignore_index=True)
        logger.info(f"Total records fetched: {len(combined_df)}")
        
        return combined_df
    
    def save_to_csv(self, df, filename=None):
        """Save dataframe to CSV"""
        if filename is None:
            filename = f"stocks_data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        
        filepath = self.output_dir / filename
        df.to_csv(filepath, index=False)
        logger.info(f"Data saved to {filepath}")
        return filepath
    
    def save_to_parquet(self, df, filename=None, use_hdfs=False):
        """Save dataframe to Parquet (efficient for big data)"""
        if filename is None:
            filename = f"stocks_data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"
        
        if use_hdfs:
            # Save to HDFS
            from hdfs import InsecureClient
            hdfs_client = InsecureClient('http://namenode:9870', user='root')
            
            # Save locally first with Spark-compatible timestamp settings
            temp_path = f"/tmp/{filename}"
            df.to_parquet(
                temp_path, 
                index=False, 
                compression='snappy',
                coerce_timestamps='ms',  # Use millisecond precision for Spark compatibility
                allow_truncated_timestamps=True
            )
            
            # Upload to HDFS
            hdfs_path = f"/stocks/raw/{filename}"
            hdfs_client.upload(hdfs_path, temp_path, overwrite=True)
            logger.info(f"Data saved to HDFS: {hdfs_path}")
            
            # Clean up temp file
            import os
            os.remove(temp_path)
            return hdfs_path
        else:
            # Save locally
            filepath = self.output_dir / filename
            df.to_parquet(filepath, index=False, compression='snappy')
            logger.info(f"Data saved to {filepath}")
            return filepath
    
    def get_stock_info(self, symbol):
        """Get detailed information about a stock"""
        try:
            ticker = yf.Ticker(symbol)
            info = ticker.info
            return {
                'symbol': symbol,
                'name': info.get('longName', 'N/A'),
                'sector': info.get('sector', 'N/A'),
                'industry': info.get('industry', 'N/A'),
                'marketCap': info.get('marketCap', 0),
                'country': info.get('country', 'N/A')
            }
        except Exception as e:
            logger.error(f"Error getting info for {symbol}: {str(e)}")
            return None
    
    def validate_data(self, df):
        """Validate the fetched data"""
        logger.info("Validating data...")
        
        # Check for missing values
        missing_pct = (df.isnull().sum() / len(df)) * 100
        logger.info(f"Missing values:\n{missing_pct[missing_pct > 0]}")
        
        # Check for duplicates
        duplicates = df.duplicated(subset=['Symbol', 'Date']).sum()
        logger.info(f"Duplicate records: {duplicates}")
        
        # Check data types
        logger.info(f"Data types:\n{df.dtypes}")
        
        # Statistical summary
        logger.info(f"Statistical summary:\n{df.describe()}")
        
        return {
            'total_records': len(df),
            'unique_stocks': df['Symbol'].nunique(),
            'date_range': (df['Date'].min(), df['Date'].max()),
            'missing_values': missing_pct.to_dict(),
            'duplicates': duplicates
        }


def main():
    """Main execution function"""
    parser = argparse.ArgumentParser(description='Fetch historical stock data')
    parser.add_argument('--symbols', type=str, required=True, 
                       help='Comma-separated stock symbols (e.g., AAPL,GOOGL,MSFT)')
    parser.add_argument('--start', type=str, default='2019-01-01',
                       help='Start date (YYYY-MM-DD)')
    parser.add_argument('--end', type=str, default=None,
                       help='End date (YYYY-MM-DD)')
    parser.add_argument('--output-format', type=str, choices=['csv', 'parquet'], 
                       default='parquet', help='Output format')
    parser.add_argument('--validate', action='store_true',
                       help='Validate the fetched data')
    parser.add_argument('--use-hdfs', action='store_true',
                       help='Save data to HDFS instead of local filesystem')
    
    args = parser.parse_args()
    
    # Parse symbols
    symbols = [s.strip().upper() for s in args.symbols.split(',')]
    logger.info(f"Fetching data for symbols: {symbols}")
    
    # Initialize fetcher
    fetcher = StockDataFetcher()
    
    # Fetch data
    df = fetcher.fetch_multiple_stocks(
        symbols=symbols,
        start_date=args.start,
        end_date=args.end or datetime.now().strftime('%Y-%m-%d')
    )
    
    if df is None or df.empty:
        logger.error("No data fetched. Exiting.")
        sys.exit(1)
    
    # Validate if requested
    if args.validate:
        validation_results = fetcher.validate_data(df)
        logger.info(f"Validation results: {validation_results}")
    
    # Save data
    if args.output_format == 'csv':
        filepath = fetcher.save_to_csv(df)
    else:
        filepath = fetcher.save_to_parquet(df, use_hdfs=args.use_hdfs)
    
    logger.info(f"Data ingestion completed successfully!")
    logger.info(f"Total records: {len(df)}")
    logger.info(f"Unique stocks: {df['Symbol'].nunique()}")
    logger.info(f"Output file: {filepath}")


if __name__ == "__main__":
    main()
