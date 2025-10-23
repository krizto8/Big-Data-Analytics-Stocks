"""
PySpark Data Preprocessing Pipeline
Cleans and transforms raw stock data for analysis
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lag, lead, avg, stddev, min, max, sum as spark_sum,
    datediff, to_date, year, month, dayofmonth, dayofweek,
    when, lit, round as spark_round, percentile_approx
)
from pyspark.sql.window import Window
from loguru import logger
import os
import sys

logger.add("logs/spark_preprocessing.log", rotation="500 MB", level="INFO")


class StockDataPreprocessor:
    """PySpark-based data preprocessing for stock data"""
    
    def __init__(self, app_name="StockDataPreprocessing", use_hdfs=False):
        """Initialize Spark session"""
        logger.info("Initializing Spark session...")
        
        builder = SparkSession.builder \
            .appName(app_name) \
            .config("spark.executor.memory", "4g") \
            .config("spark.driver.memory", "2g") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        
        # Add HDFS configuration if needed
        if use_hdfs:
            builder = builder.config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        
        self.spark = builder.getOrCreate()
        self.use_hdfs = use_hdfs
        
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session initialized successfully")
    
    def load_data(self, input_path, format="parquet"):
        """
        Load stock data from file
        
        Args:
            input_path (str): Path to input data
            format (str): File format (parquet, csv, json)
            
        Returns:
            DataFrame: Loaded Spark DataFrame
        """
        logger.info(f"Loading data from {input_path}")
        
        try:
            if format == "parquet":
                df = self.spark.read.parquet(input_path)
            elif format == "csv":
                df = self.spark.read.csv(input_path, header=True, inferSchema=True)
            elif format == "json":
                df = self.spark.read.json(input_path)
            else:
                raise ValueError(f"Unsupported format: {format}")
            
            logger.info(f"Loaded {df.count()} records")
            return df
            
        except Exception as e:
            logger.error(f"Error loading data: {str(e)}")
            raise
    
    def clean_data(self, df):
        """
        Clean raw stock data
        
        Args:
            df: Spark DataFrame
            
        Returns:
            DataFrame: Cleaned DataFrame
        """
        logger.info("Cleaning data...")
        
        # Convert Date to proper date type
        df = df.withColumn("Date", to_date(col("Date")))
        
        # Remove records with null prices
        df = df.filter(
            col("Open").isNotNull() &
            col("High").isNotNull() &
            col("Low").isNotNull() &
            col("Close").isNotNull() &
            col("Volume").isNotNull()
        )
        
        # Remove invalid records (High < Low, negative prices, etc.)
        df = df.filter(
            (col("High") >= col("Low")) &
            (col("Open") > 0) &
            (col("Close") > 0) &
            (col("Volume") >= 0)
        )
        
        # Remove duplicates
        df = df.dropDuplicates(['Symbol', 'Date'])
        
        # Sort by symbol and date
        df = df.orderBy('Symbol', 'Date')
        
        logger.info(f"Cleaned data: {df.count()} records remaining")
        return df
    
    def handle_missing_values(self, df):
        """Handle missing values using forward fill"""
        logger.info("Handling missing values...")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        
        # Forward fill missing values
        for col_name in ['Open', 'High', 'Low', 'Close', 'Volume']:
            df = df.withColumn(
                col_name,
                when(col(col_name).isNull(), 
                     lag(col(col_name)).over(window_spec))
                .otherwise(col(col_name))
            )
        
        return df
    
    def detect_outliers(self, df):
        """Detect and flag outliers using IQR method"""
        logger.info("Detecting outliers...")
        
        # Calculate statistics per symbol
        stats_df = df.groupBy('Symbol').agg(
            percentile_approx('Close', 0.25).alias('Q1'),
            percentile_approx('Close', 0.75).alias('Q3')
        )
        
        # Join with original data
        df = df.join(stats_df, on='Symbol')
        
        # Calculate IQR and bounds
        df = df.withColumn('IQR', col('Q3') - col('Q1'))
        df = df.withColumn('lower_bound', col('Q1') - 3 * col('IQR'))
        df = df.withColumn('upper_bound', col('Q3') + 3 * col('IQR'))
        
        # Flag outliers
        df = df.withColumn(
            'is_outlier',
            when((col('Close') < col('lower_bound')) | 
                 (col('Close') > col('upper_bound')), True)
            .otherwise(False)
        )
        
        outlier_count = df.filter(col('is_outlier') == True).count()
        logger.info(f"Found {outlier_count} outliers")
        
        return df.drop('Q1', 'Q3', 'IQR', 'lower_bound', 'upper_bound')
    
    def add_time_features(self, df):
        """Add time-based features"""
        logger.info("Adding time features...")
        
        df = df.withColumn('Year', year(col('Date')))
        df = df.withColumn('Month', month(col('Date')))
        df = df.withColumn('Day', dayofmonth(col('Date')))
        df = df.withColumn('DayOfWeek', dayofweek(col('Date')))
        df = df.withColumn('Quarter', ((month(col('Date')) - 1) / 3).cast('int') + 1)
        
        return df
    
    def calculate_price_changes(self, df):
        """Calculate price changes and returns"""
        logger.info("Calculating price changes...")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        
        # Daily price change
        df = df.withColumn('Price_Change', col('Close') - col('Open'))
        df = df.withColumn('Price_Change_Pct', 
                          (col('Close') - col('Open')) / col('Open') * 100)
        
        # Previous close
        df = df.withColumn('Prev_Close', lag(col('Close')).over(window_spec))
        
        # Daily return
        df = df.withColumn('Daily_Return', 
                          (col('Close') - col('Prev_Close')) / col('Prev_Close') * 100)
        
        # Intraday range
        df = df.withColumn('Intraday_Range', col('High') - col('Low'))
        df = df.withColumn('Intraday_Range_Pct', 
                          (col('High') - col('Low')) / col('Open') * 100)
        
        return df
    
    def calculate_volatility(self, df, windows=[5, 10, 20]):
        """Calculate rolling volatility"""
        logger.info("Calculating volatility metrics...")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        
        for window_size in windows:
            window = window_spec.rowsBetween(-window_size + 1, 0)
            
            df = df.withColumn(
                f'Volatility_{window_size}d',
                stddev(col('Daily_Return')).over(window)
            )
        
        return df
    
    def normalize_prices(self, df):
        """Normalize prices (min-max scaling per symbol)"""
        logger.info("Normalizing prices...")
        
        # Calculate min and max per symbol
        stats = df.groupBy('Symbol').agg(
            min('Close').alias('min_close'),
            max('Close').alias('max_close')
        )
        
        df = df.join(stats, on='Symbol')
        
        # Normalize
        df = df.withColumn(
            'Close_Normalized',
            (col('Close') - col('min_close')) / (col('max_close') - col('min_close'))
        )
        
        return df.drop('min_close', 'max_close')
    
    def save_data(self, df, output_path, format="parquet", partitions=10):
        """
        Save processed data
        
        Args:
            df: Spark DataFrame
            output_path (str): Output path
            format (str): Output format
            partitions (int): Number of partitions
        """
        logger.info(f"Saving data to {output_path}")
        
        try:
            df = df.repartition(partitions)
            
            if format == "parquet":
                df.write.mode('overwrite').parquet(output_path)
            elif format == "csv":
                df.write.mode('overwrite').csv(output_path, header=True)
            elif format == "json":
                df.write.mode('overwrite').json(output_path)
            
            logger.info("Data saved successfully")
            
        except Exception as e:
            logger.error(f"Error saving data: {str(e)}")
            raise
    
    def get_summary_statistics(self, df):
        """Generate summary statistics"""
        logger.info("Generating summary statistics...")
        
        summary = df.select('Symbol', 'Close', 'Volume', 'Daily_Return').summary()
        summary.show()
        
        return summary
    
    def stop(self):
        """Stop Spark session"""
        logger.info("Stopping Spark session")
        self.spark.stop()


def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Preprocess stock data with Spark')
    parser.add_argument('--input', type=str, required=True,
                       help='Input data path')
    parser.add_argument('--output', type=str, required=True,
                       help='Output data path')
    parser.add_argument('--format', type=str, default='parquet',
                       choices=['parquet', 'csv', 'json'],
                       help='Data format')
    
    args = parser.parse_args()
    
    # Initialize preprocessor
    preprocessor = StockDataPreprocessor()
    
    try:
        # Load data
        df = preprocessor.load_data(args.input, format=args.format)
        
        # Preprocessing pipeline
        df = preprocessor.clean_data(df)
        df = preprocessor.handle_missing_values(df)
        df = preprocessor.detect_outliers(df)
        df = preprocessor.add_time_features(df)
        df = preprocessor.calculate_price_changes(df)
        df = preprocessor.calculate_volatility(df)
        df = preprocessor.normalize_prices(df)
        
        # Show summary
        preprocessor.get_summary_statistics(df)
        
        # Save processed data
        preprocessor.save_data(df, args.output, format=args.format)
        
        logger.info("Preprocessing completed successfully!")
        
    except Exception as e:
        logger.error(f"Preprocessing failed: {str(e)}")
        sys.exit(1)
    finally:
        preprocessor.stop()


if __name__ == "__main__":
    main()
