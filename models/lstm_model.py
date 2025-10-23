"""
LSTM Model for Stock Price Prediction
Deep Learning model using TensorFlow/Keras
"""

import numpy as np
import pandas as pd
import tensorflow as tf
from tensorflow import keras
from tensorflow.keras.models import Sequential
from tensorflow.keras.layers import LSTM, Dense, Dropout, Bidirectional
from tensorflow.keras.callbacks import ModelCheckpoint, EarlyStopping, ReduceLROnPlateau
from sklearn.preprocessing import MinMaxScaler
from sklearn.model_selection import train_test_split
import joblib
from pathlib import Path
from loguru import logger
import json

logger.add("logs/lstm_model.log", rotation="500 MB", level="INFO")


class StockPriceLSTM:
    """LSTM model for stock price prediction"""
    
    def __init__(self, sequence_length=60, n_features=10):
        """
        Initialize LSTM model
        
        Args:
            sequence_length (int): Number of time steps to look back
            n_features (int): Number of features per time step
        """
        self.sequence_length = sequence_length
        self.n_features = n_features
        self.model = None
        self.scaler = MinMaxScaler(feature_range=(0, 1))
        self.history = None
        
        # Create directories
        Path("models/saved").mkdir(parents=True, exist_ok=True)
        Path("models/checkpoints").mkdir(parents=True, exist_ok=True)
    
    def build_model(self, lstm_units=[128, 64], dropout_rate=0.2):
        """
        Build LSTM architecture
        
        Args:
            lstm_units (list): List of LSTM layer units
            dropout_rate (float): Dropout rate
        """
        logger.info("Building LSTM model...")
        
        model = Sequential(name='StockPriceLSTM')
        
        # First LSTM layer
        model.add(LSTM(
            units=lstm_units[0],
            return_sequences=True,
            input_shape=(self.sequence_length, self.n_features),
            name='lstm_1'
        ))
        model.add(Dropout(dropout_rate, name='dropout_1'))
        
        # Second LSTM layer
        if len(lstm_units) > 1:
            model.add(LSTM(
                units=lstm_units[1],
                return_sequences=False,
                name='lstm_2'
            ))
            model.add(Dropout(dropout_rate, name='dropout_2'))
        
        # Dense layers
        model.add(Dense(32, activation='relu', name='dense_1'))
        model.add(Dropout(dropout_rate / 2, name='dropout_3'))
        
        # Output layer
        model.add(Dense(1, name='output'))
        
        # Compile model
        model.compile(
            optimizer=keras.optimizers.Adam(learning_rate=0.001),
            loss='mean_squared_error',
            metrics=['mae', 'mape']
        )
        
        self.model = model
        logger.info(f"Model built successfully")
        logger.info(f"\n{model.summary()}")
        
        return model
    
    def prepare_data(self, df, target_col='Close', feature_cols=None):
        """
        Prepare data for LSTM training
        
        Args:
            df (pd.DataFrame): Input dataframe
            target_col (str): Target column name
            feature_cols (list): List of feature columns
            
        Returns:
            X, y: Prepared sequences
        """
        logger.info("Preparing data...")
        
        if feature_cols is None:
            feature_cols = [
                'Open', 'High', 'Low', 'Close', 'Volume',
                'SMA_5', 'SMA_20', 'RSI', 'MACD', 'BB_Middle'
            ]
        
        # Filter available columns
        available_cols = [col for col in feature_cols if col in df.columns]
        logger.info(f"Using features: {available_cols}")
        
        # Extract features
        data = df[available_cols].values
        
        # Scale data
        scaled_data = self.scaler.fit_transform(data)
        
        # Create sequences
        X, y = [], []
        for i in range(self.sequence_length, len(scaled_data)):
            X.append(scaled_data[i-self.sequence_length:i])
            # Target is the Close price (index depends on column order)
            target_idx = available_cols.index(target_col)
            y.append(scaled_data[i, target_idx])
        
        X = np.array(X)
        y = np.array(y)
        
        self.n_features = X.shape[2]
        
        logger.info(f"Data prepared: X shape={X.shape}, y shape={y.shape}")
        
        return X, y, available_cols
    
    def split_data(self, X, y, test_size=0.2, val_size=0.1):
        """Split data into train, validation, and test sets"""
        logger.info("Splitting data...")
        
        # First split: train+val and test
        X_temp, X_test, y_temp, y_test = train_test_split(
            X, y, test_size=test_size, shuffle=False
        )
        
        # Second split: train and validation
        val_ratio = val_size / (1 - test_size)
        X_train, X_val, y_train, y_val = train_test_split(
            X_temp, y_temp, test_size=val_ratio, shuffle=False
        )
        
        logger.info(f"Train: {X_train.shape}, Val: {X_val.shape}, Test: {X_test.shape}")
        
        return (X_train, y_train), (X_val, y_val), (X_test, y_test)
    
    def train(self, X_train, y_train, X_val, y_val, 
              epochs=100, batch_size=32, verbose=1):
        """
        Train the LSTM model
        
        Args:
            X_train, y_train: Training data
            X_val, y_val: Validation data
            epochs (int): Number of epochs
            batch_size (int): Batch size
        """
        logger.info("Starting model training...")
        
        # Callbacks
        checkpoint = ModelCheckpoint(
            'models/checkpoints/lstm_best.h5',
            monitor='val_loss',
            save_best_only=True,
            mode='min',
            verbose=1
        )
        
        early_stop = EarlyStopping(
            monitor='val_loss',
            patience=15,
            restore_best_weights=True,
            verbose=1
        )
        
        reduce_lr = ReduceLROnPlateau(
            monitor='val_loss',
            factor=0.5,
            patience=5,
            min_lr=1e-6,
            verbose=1
        )
        
        # Train
        self.history = self.model.fit(
            X_train, y_train,
            validation_data=(X_val, y_val),
            epochs=epochs,
            batch_size=batch_size,
            callbacks=[checkpoint, early_stop, reduce_lr],
            verbose=verbose
        )
        
        logger.info("Training completed!")
        
        return self.history
    
    def evaluate(self, X_test, y_test):
        """Evaluate model on test data"""
        logger.info("Evaluating model...")
        
        results = self.model.evaluate(X_test, y_test, verbose=1)
        
        metrics = {
            'loss': results[0],
            'mae': results[1],
            'mape': results[2]
        }
        
        logger.info(f"Test Results: {metrics}")
        
        return metrics
    
    def predict(self, X):
        """Make predictions"""
        predictions = self.model.predict(X)
        return predictions
    
    def predict_next_days(self, last_sequence, n_days=30):
        """
        Predict next n days
        
        Args:
            last_sequence: Last sequence of data
            n_days: Number of days to predict
        """
        logger.info(f"Predicting next {n_days} days...")
        
        predictions = []
        current_sequence = last_sequence.copy()
        
        for _ in range(n_days):
            # Predict next value
            pred = self.model.predict(current_sequence.reshape(1, self.sequence_length, self.n_features))
            predictions.append(pred[0, 0])
            
            # Update sequence
            new_row = current_sequence[-1].copy()
            new_row[0] = pred[0, 0]  # Update Close price
            current_sequence = np.vstack([current_sequence[1:], new_row])
        
        return np.array(predictions)
    
    def inverse_transform_predictions(self, predictions, feature_idx=3):
        """
        Inverse transform predictions to original scale
        
        Args:
            predictions: Scaled predictions
            feature_idx: Index of target feature in scaler
        """
        # Create dummy array with same shape as original features
        dummy = np.zeros((len(predictions), self.scaler.n_features_in_))
        dummy[:, feature_idx] = predictions.flatten()
        
        # Inverse transform
        inversed = self.scaler.inverse_transform(dummy)
        
        return inversed[:, feature_idx]
    
    def save_model(self, filepath='models/saved/lstm_model.h5'):
        """Save model to file"""
        logger.info(f"Saving model to {filepath}")
        self.model.save(filepath)
        
        # Save scaler
        scaler_path = filepath.replace('.h5', '_scaler.pkl')
        joblib.dump(self.scaler, scaler_path)
        
        # Save config
        config = {
            'sequence_length': self.sequence_length,
            'n_features': self.n_features
        }
        config_path = filepath.replace('.h5', '_config.json')
        with open(config_path, 'w') as f:
            json.dump(config, f)
        
        logger.info("Model saved successfully")
    
    def load_model(self, filepath='models/saved/lstm_model.h5'):
        """Load model from file"""
        logger.info(f"Loading model from {filepath}")
        
        self.model = keras.models.load_model(filepath)
        
        # Load scaler
        scaler_path = filepath.replace('.h5', '_scaler.pkl')
        self.scaler = joblib.load(scaler_path)
        
        # Load config
        config_path = filepath.replace('.h5', '_config.json')
        with open(config_path, 'r') as f:
            config = json.load(f)
        
        self.sequence_length = config['sequence_length']
        self.n_features = config['n_features']
        
        logger.info("Model loaded successfully")
    
    def plot_training_history(self):
        """Plot training history"""
        import matplotlib.pyplot as plt
        
        if self.history is None:
            logger.warning("No training history available")
            return
        
        fig, axes = plt.subplots(2, 1, figsize=(12, 10))
        
        # Loss
        axes[0].plot(self.history.history['loss'], label='Train Loss')
        axes[0].plot(self.history.history['val_loss'], label='Val Loss')
        axes[0].set_title('Model Loss')
        axes[0].set_xlabel('Epoch')
        axes[0].set_ylabel('Loss')
        axes[0].legend()
        axes[0].grid(True)
        
        # MAE
        axes[1].plot(self.history.history['mae'], label='Train MAE')
        axes[1].plot(self.history.history['val_mae'], label='Val MAE')
        axes[1].set_title('Mean Absolute Error')
        axes[1].set_xlabel('Epoch')
        axes[1].set_ylabel('MAE')
        axes[1].legend()
        axes[1].grid(True)
        
        plt.tight_layout()
        plt.savefig('models/saved/training_history.png', dpi=300)
        logger.info("Training history plot saved")
        
        return fig


def calculate_metrics(y_true, y_pred):
    """Calculate evaluation metrics"""
    from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score
    
    rmse = np.sqrt(mean_squared_error(y_true, y_pred))
    mae = mean_absolute_error(y_true, y_pred)
    r2 = r2_score(y_true, y_pred)
    
    # Directional accuracy
    direction_true = np.diff(y_true) > 0
    direction_pred = np.diff(y_pred) > 0
    directional_accuracy = np.mean(direction_true == direction_pred)
    
    metrics = {
        'RMSE': rmse,
        'MAE': mae,
        'R2': r2,
        'Directional_Accuracy': directional_accuracy
    }
    
    return metrics
