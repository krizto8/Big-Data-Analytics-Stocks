"""
Feature Engineering with PySpark
Calculates technical indicators and advanced features
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lag, avg, stddev, min, max, sum as spark_sum,
    when, lit, round as spark_round, exp, log, sqrt
)
from pyspark.sql.window import Window
from loguru import logger

logger.add("logs/feature_engineering.log", rotation="500 MB", level="INFO")


class TechnicalIndicators:
    """Calculate technical indicators for stock analysis"""
    
    def __init__(self, spark):
        """Initialize with Spark session"""
        self.spark = spark
    
    def calculate_sma(self, df, column='Close', windows=[5, 10, 20, 50, 200]):
        """
        Calculate Simple Moving Average (SMA)
        
        Args:
            df: Spark DataFrame
            column: Price column to use
            windows: List of window sizes
        """
        logger.info(f"Calculating SMA for windows: {windows}")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        
        for window_size in windows:
            window = window_spec.rowsBetween(-window_size + 1, 0)
            df = df.withColumn(
                f'SMA_{window_size}',
                spark_round(avg(col(column)).over(window), 2)
            )
        
        return df
    
    def calculate_ema(self, df, column='Close', windows=[12, 26]):
        """
        Calculate Exponential Moving Average (EMA)
        
        EMA = Price(t) * k + EMA(y) * (1 - k)
        k = 2 / (N + 1)
        """
        logger.info(f"Calculating EMA for windows: {windows}")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        
        for window_size in windows:
            k = 2.0 / (window_size + 1)
            
            # Initialize EMA with SMA
            window = window_spec.rowsBetween(-window_size + 1, 0)
            df = df.withColumn(
                f'EMA_{window_size}_init',
                avg(col(column)).over(window)
            )
            
            # Calculate EMA recursively (simplified approach using lag)
            df = df.withColumn(
                f'EMA_{window_size}',
                when(col(f'EMA_{window_size}_init').isNotNull(),
                     col(column) * k + 
                     lag(col(f'EMA_{window_size}_init')).over(window_spec) * (1 - k))
                .otherwise(col(f'EMA_{window_size}_init'))
            )
            
            df = df.drop(f'EMA_{window_size}_init')
        
        return df
    
    def calculate_rsi(self, df, column='Close', period=14):
        """
        Calculate Relative Strength Index (RSI)
        
        RSI = 100 - (100 / (1 + RS))
        RS = Average Gain / Average Loss
        """
        logger.info(f"Calculating RSI with period {period}")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        
        # Calculate price change
        df = df.withColumn('price_change', 
                          col(column) - lag(col(column)).over(window_spec))
        
        # Separate gains and losses
        df = df.withColumn('gain', 
                          when(col('price_change') > 0, col('price_change')).otherwise(0))
        df = df.withColumn('loss', 
                          when(col('price_change') < 0, -col('price_change')).otherwise(0))
        
        # Calculate average gain and loss
        window = window_spec.rowsBetween(-period + 1, 0)
        df = df.withColumn('avg_gain', avg(col('gain')).over(window))
        df = df.withColumn('avg_loss', avg(col('loss')).over(window))
        
        # Calculate RS and RSI
        df = df.withColumn('rs', 
                          when(col('avg_loss') != 0, col('avg_gain') / col('avg_loss'))
                          .otherwise(0))
        df = df.withColumn('RSI', 
                          spark_round(100 - (100 / (1 + col('rs'))), 2))
        
        # Clean up intermediate columns
        df = df.drop('price_change', 'gain', 'loss', 'avg_gain', 'avg_loss', 'rs')
        
        return df
    
    def calculate_macd(self, df, column='Close', fast=12, slow=26, signal=9):
        """
        Calculate MACD (Moving Average Convergence Divergence)
        
        MACD = EMA(fast) - EMA(slow)
        Signal Line = EMA(MACD, signal)
        """
        logger.info("Calculating MACD")
        
        # Calculate EMAs
        df = self.calculate_ema(df, column, windows=[fast, slow])
        
        # Calculate MACD line
        df = df.withColumn('MACD', 
                          spark_round(col(f'EMA_{fast}') - col(f'EMA_{slow}'), 2))
        
        # Calculate signal line
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        window = window_spec.rowsBetween(-signal + 1, 0)
        df = df.withColumn('MACD_Signal', 
                          spark_round(avg(col('MACD')).over(window), 2))
        
        # Calculate MACD histogram
        df = df.withColumn('MACD_Hist', 
                          spark_round(col('MACD') - col('MACD_Signal'), 2))
        
        return df
    
    def calculate_bollinger_bands(self, df, column='Close', window=20, num_std=2):
        """
        Calculate Bollinger Bands
        
        Middle Band = SMA(20)
        Upper Band = Middle Band + (2 * std)
        Lower Band = Middle Band - (2 * std)
        """
        logger.info("Calculating Bollinger Bands")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        rolling_window = window_spec.rowsBetween(-window + 1, 0)
        
        # Middle band (SMA)
        df = df.withColumn('BB_Middle', 
                          spark_round(avg(col(column)).over(rolling_window), 2))
        
        # Calculate standard deviation
        df = df.withColumn('BB_Std', 
                          stddev(col(column)).over(rolling_window))
        
        # Upper and lower bands
        df = df.withColumn('BB_Upper', 
                          spark_round(col('BB_Middle') + (num_std * col('BB_Std')), 2))
        df = df.withColumn('BB_Lower', 
                          spark_round(col('BB_Middle') - (num_std * col('BB_Std')), 2))
        
        # Bandwidth and %B
        df = df.withColumn('BB_Width', 
                          spark_round(col('BB_Upper') - col('BB_Lower'), 2))
        df = df.withColumn('BB_Percent', 
                          spark_round((col(column) - col('BB_Lower')) / 
                                    (col('BB_Upper') - col('BB_Lower')), 4))
        
        df = df.drop('BB_Std')
        
        return df
    
    def calculate_atr(self, df, period=14):
        """
        Calculate Average True Range (ATR)
        
        TR = max(High - Low, |High - Prev Close|, |Low - Prev Close|)
        ATR = Average of TR over period
        """
        logger.info("Calculating ATR")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        
        # Previous close
        df = df.withColumn('prev_close', lag(col('Close')).over(window_spec))
        
        # True Range components
        df = df.withColumn('tr1', col('High') - col('Low'))
        df = df.withColumn('tr2', 
                          when(col('prev_close').isNotNull(), 
                               col('High') - col('prev_close')).otherwise(0))
        df = df.withColumn('tr3', 
                          when(col('prev_close').isNotNull(), 
                               col('Low') - col('prev_close')).otherwise(0))
        
        # True Range
        df = df.withColumn('TR', 
                          when(col('tr1') > col('tr2'), 
                               when(col('tr1') > col('tr3'), col('tr1')).otherwise(col('tr3')))
                          .otherwise(
                               when(col('tr2') > col('tr3'), col('tr2')).otherwise(col('tr3'))))
        
        # ATR
        window = window_spec.rowsBetween(-period + 1, 0)
        df = df.withColumn('ATR', 
                          spark_round(avg(col('TR')).over(window), 2))
        
        # Clean up
        df = df.drop('prev_close', 'tr1', 'tr2', 'tr3', 'TR')
        
        return df
    
    def calculate_obv(self, df):
        """
        Calculate On-Balance Volume (OBV)
        
        If Close > Prev Close: OBV = Prev OBV + Volume
        If Close < Prev Close: OBV = Prev OBV - Volume
        If Close = Prev Close: OBV = Prev OBV
        """
        logger.info("Calculating OBV")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        
        df = df.withColumn('prev_close', lag(col('Close')).over(window_spec))
        
        df = df.withColumn('obv_change',
                          when(col('Close') > col('prev_close'), col('Volume'))
                          .when(col('Close') < col('prev_close'), -col('Volume'))
                          .otherwise(0))
        
        # Cumulative sum
        df = df.withColumn('OBV', 
                          spark_sum(col('obv_change')).over(
                              window_spec.rowsBetween(Window.unboundedPreceding, 0)))
        
        df = df.drop('prev_close', 'obv_change')
        
        return df
    
    def calculate_stochastic(self, df, k_period=14, d_period=3):
        """
        Calculate Stochastic Oscillator
        
        %K = (Close - Lowest Low) / (Highest High - Lowest Low) * 100
        %D = SMA(%K, d_period)
        """
        logger.info("Calculating Stochastic Oscillator")
        
        window_spec = Window.partitionBy('Symbol').orderBy('Date')
        window = window_spec.rowsBetween(-k_period + 1, 0)
        
        df = df.withColumn('lowest_low', min(col('Low')).over(window))
        df = df.withColumn('highest_high', max(col('High')).over(window))
        
        df = df.withColumn('Stoch_K', 
                          spark_round((col('Close') - col('lowest_low')) / 
                                    (col('highest_high') - col('lowest_low')) * 100, 2))
        
        # %D (SMA of %K)
        d_window = window_spec.rowsBetween(-d_period + 1, 0)
        df = df.withColumn('Stoch_D', 
                          spark_round(avg(col('Stoch_K')).over(d_window), 2))
        
        df = df.drop('lowest_low', 'highest_high')
        
        return df
    
    def add_all_indicators(self, df):
        """Add all technical indicators"""
        logger.info("Adding all technical indicators...")
        
        df = self.calculate_sma(df)
        df = self.calculate_ema(df)
        df = self.calculate_rsi(df)
        df = self.calculate_macd(df)
        df = self.calculate_bollinger_bands(df)
        df = self.calculate_atr(df)
        df = self.calculate_obv(df)
        df = self.calculate_stochastic(df)
        
        logger.info("All technical indicators added successfully")
        return df


def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Feature engineering with technical indicators')
    parser.add_argument('--input', type=str, required=True, help='Input data path')
    parser.add_argument('--output', type=str, required=True, help='Output data path')
    
    args = parser.parse_args()
    
    # Initialize Spark
    spark = SparkSession.builder \
        .appName("FeatureEngineering") \
        .config("spark.executor.memory", "4g") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    
    try:
        # Load data
        logger.info(f"Loading data from {args.input}")
        df = spark.read.parquet(args.input)
        
        # Initialize indicators
        indicators = TechnicalIndicators(spark)
        
        # Add all indicators
        df = indicators.add_all_indicators(df)
        
        # Save
        logger.info(f"Saving to {args.output}")
        df.write.mode('overwrite').parquet(args.output)
        
        logger.info("Feature engineering completed!")
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
