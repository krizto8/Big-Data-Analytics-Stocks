import React, { useState, useEffect } from 'react';
import {
  Container,
  Grid,
  Paper,
  Typography,
  Box,
  AppBar,
  Toolbar,
  Card,
  CardContent,
  Button,
  Select,
  MenuItem,
  FormControl,
  InputLabel,
  CircularProgress,
  Alert
} from '@mui/material';
import TrendingUpIcon from '@mui/icons-material/TrendingUp';
import TrendingDownIcon from '@mui/icons-material/TrendingDown';
import Plot from 'react-plotly.js';
import axios from 'axios';
import './App.css';

const API_BASE_URL = process.env.REACT_APP_API_URL || 'http://localhost:5000/api';

function App() {
  const [selectedStock, setSelectedStock] = useState('AAPL');
  const [availableStocks, setAvailableStocks] = useState([]);
  const [historicalData, setHistoricalData] = useState(null);
  const [predictions, setPredictions] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(null);
  const [metrics, setMetrics] = useState(null);

  // Fetch available stocks on mount
  useEffect(() => {
    fetchAvailableStocks();
    fetchModelMetrics();
  }, []);

  // Fetch data when stock selection changes
  useEffect(() => {
    if (selectedStock) {
      fetchStockData();
      fetchPredictions();
    }
  }, [selectedStock]);

  const fetchAvailableStocks = async () => {
    try {
      const response = await axios.get(`${API_BASE_URL}/stocks`);
      setAvailableStocks(response.data.stocks);
    } catch (err) {
      console.error('Error fetching stocks:', err);
    }
  };

  const fetchStockData = async () => {
    setLoading(true);
    setError(null);
    try {
      const response = await axios.get(
        `${API_BASE_URL}/stocks/${selectedStock}/history`,
        {
          params: {
            start_date: new Date(Date.now() - 365 * 24 * 60 * 60 * 1000)
              .toISOString()
              .split('T')[0]
          }
        }
      );
      setHistoricalData(response.data);
    } catch (err) {
      setError('Failed to fetch stock data');
      console.error(err);
    } finally {
      setLoading(false);
    }
  };

  const fetchPredictions = async () => {
    try {
      const response = await axios.get(
        `${API_BASE_URL}/stocks/${selectedStock}/predict`,
        {
          params: { days: 30 }
        }
      );
      setPredictions(response.data);
    } catch (err) {
      console.error('Error fetching predictions:', err);
    }
  };

  const fetchModelMetrics = async () => {
    try {
      const response = await axios.get(`${API_BASE_URL}/metrics`);
      setMetrics(response.data);
    } catch (err) {
      console.error('Error fetching metrics:', err);
    }
  };

  // Prepare chart data
  const getCandlestickData = () => {
    if (!historicalData || !historicalData.data) return [];

    const data = historicalData.data;

    return [
      {
        x: data.map(d => d.Date),
        close: data.map(d => d.Close),
        high: data.map(d => d.High),
        low: data.map(d => d.Low),
        open: data.map(d => d.Open),
        type: 'candlestick',
        name: selectedStock,
        increasing: { line: { color: '#26a69a' } },
        decreasing: { line: { color: '#ef5350' } }
      }
    ];
  };

  const getPredictionData = () => {
    if (!predictions || !historicalData) return [];

    const histData = historicalData.data;
    const lastHistDate = histData[histData.length - 1].Date;
    const lastHistPrice = histData[histData.length - 1].Close;

    return [
      {
        x: histData.map(d => d.Date).slice(-30),
        y: histData.map(d => d.Close).slice(-30),
        type: 'scatter',
        mode: 'lines',
        name: 'Historical',
        line: { color: '#1976d2', width: 2 }
      },
      {
        x: predictions.predictions.map(p => p.date),
        y: predictions.predictions.map(p => p.predicted_price),
        type: 'scatter',
        mode: 'lines',
        name: 'Predicted',
        line: { color: '#ff9800', width: 2, dash: 'dash' }
      }
    ];
  };

  const getVolumeData = () => {
    if (!historicalData || !historicalData.data) return [];

    const data = historicalData.data;

    return [
      {
        x: data.map(d => d.Date),
        y: data.map(d => d.Volume),
        type: 'bar',
        name: 'Volume',
        marker: { color: '#1976d2' }
      }
    ];
  };

  return (
    <div className="App">
      <AppBar position="static">
        <Toolbar>
          <TrendingUpIcon sx={{ mr: 2 }} />
          <Typography variant="h6" component="div" sx={{ flexGrow: 1 }}>
            Stock Market Analysis & Prediction Dashboard
          </Typography>
          <Typography variant="body2">Big Data Analytics Project</Typography>
        </Toolbar>
      </AppBar>

      <Container maxWidth="xl" sx={{ mt: 4, mb: 4 }}>
        {/* Stock Selection */}
        <Paper sx={{ p: 2, mb: 3 }}>
          <Grid container spacing={2} alignItems="center">
            <Grid item xs={12} md={4}>
              <FormControl fullWidth>
                <InputLabel>Select Stock</InputLabel>
                <Select
                  value={selectedStock}
                  onChange={(e) => setSelectedStock(e.target.value)}
                  label="Select Stock"
                >
                  {availableStocks.map((stock) => (
                    <MenuItem key={stock.symbol} value={stock.symbol}>
                      {stock.symbol} - {stock.name}
                    </MenuItem>
                  ))}
                </Select>
              </FormControl>
            </Grid>
            <Grid item xs={12} md={8}>
              {historicalData && (
                <Grid container spacing={2}>
                  <Grid item xs={6} md={3}>
                    <Typography variant="body2" color="text.secondary">
                      Current Price
                    </Typography>
                    <Typography variant="h6">
                      ${historicalData.summary.current_price.toFixed(2)}
                    </Typography>
                  </Grid>
                  <Grid item xs={6} md={3}>
                    <Typography variant="body2" color="text.secondary">
                      Change
                    </Typography>
                    <Typography
                      variant="h6"
                      color={
                        historicalData.summary.price_change >= 0
                          ? 'success.main'
                          : 'error.main'
                      }
                    >
                      {historicalData.summary.price_change >= 0 ? (
                        <TrendingUpIcon fontSize="small" />
                      ) : (
                        <TrendingDownIcon fontSize="small" />
                      )}
                      {historicalData.summary.price_change_pct.toFixed(2)}%
                    </Typography>
                  </Grid>
                  <Grid item xs={6} md={3}>
                    <Typography variant="body2" color="text.secondary">
                      High
                    </Typography>
                    <Typography variant="h6">
                      ${historicalData.summary.high.toFixed(2)}
                    </Typography>
                  </Grid>
                  <Grid item xs={6} md={3}>
                    <Typography variant="body2" color="text.secondary">
                      Low
                    </Typography>
                    <Typography variant="h6">
                      ${historicalData.summary.low.toFixed(2)}
                    </Typography>
                  </Grid>
                </Grid>
              )}
            </Grid>
          </Grid>
        </Paper>

        {error && (
          <Alert severity="error" sx={{ mb: 3 }}>
            {error}
          </Alert>
        )}

        {loading ? (
          <Box display="flex" justifyContent="center" alignItems="center" minHeight="400px">
            <CircularProgress />
          </Box>
        ) : (
          <Grid container spacing={3}>
            {/* Price Chart */}
            <Grid item xs={12}>
              <Paper sx={{ p: 2 }}>
                <Typography variant="h6" gutterBottom>
                  Price History
                </Typography>
                <Plot
                  data={getCandlestickData()}
                  layout={{
                    autosize: true,
                    xaxis: { title: 'Date', rangeslider: { visible: false } },
                    yaxis: { title: 'Price ($)' },
                    height: 400,
                    margin: { t: 30, r: 30, b: 50, l: 60 }
                  }}
                  config={{ responsive: true }}
                  style={{ width: '100%' }}
                />
              </Paper>
            </Grid>

            {/* Volume Chart */}
            <Grid item xs={12} md={6}>
              <Paper sx={{ p: 2 }}>
                <Typography variant="h6" gutterBottom>
                  Trading Volume
                </Typography>
                <Plot
                  data={getVolumeData()}
                  layout={{
                    autosize: true,
                    xaxis: { title: 'Date' },
                    yaxis: { title: 'Volume' },
                    height: 300,
                    margin: { t: 30, r: 30, b: 50, l: 60 }
                  }}
                  config={{ responsive: true }}
                  style={{ width: '100%' }}
                />
              </Paper>
            </Grid>

            {/* Predictions Chart */}
            <Grid item xs={12} md={6}>
              <Paper sx={{ p: 2 }}>
                <Typography variant="h6" gutterBottom>
                  30-Day Price Prediction
                </Typography>
                <Plot
                  data={getPredictionData()}
                  layout={{
                    autosize: true,
                    xaxis: { title: 'Date' },
                    yaxis: { title: 'Price ($)' },
                    height: 300,
                    margin: { t: 30, r: 30, b: 50, l: 60 }
                  }}
                  config={{ responsive: true }}
                  style={{ width: '100%' }}
                />
              </Paper>
            </Grid>

            {/* Model Metrics */}
            {metrics && (
              <Grid item xs={12}>
                <Paper sx={{ p: 2 }}>
                  <Typography variant="h6" gutterBottom>
                    Model Performance Metrics
                  </Typography>
                  <Grid container spacing={2}>
                    <Grid item xs={6} md={3}>
                      <Card>
                        <CardContent>
                          <Typography color="text.secondary" gutterBottom>
                            RMSE
                          </Typography>
                          <Typography variant="h5">
                            ${metrics.RMSE?.toFixed(2)}
                          </Typography>
                        </CardContent>
                      </Card>
                    </Grid>
                    <Grid item xs={6} md={3}>
                      <Card>
                        <CardContent>
                          <Typography color="text.secondary" gutterBottom>
                            MAE
                          </Typography>
                          <Typography variant="h5">
                            ${metrics.MAE?.toFixed(2)}
                          </Typography>
                        </CardContent>
                      </Card>
                    </Grid>
                    <Grid item xs={6} md={3}>
                      <Card>
                        <CardContent>
                          <Typography color="text.secondary" gutterBottom>
                            R² Score
                          </Typography>
                          <Typography variant="h5">
                            {metrics.R2?.toFixed(4)}
                          </Typography>
                        </CardContent>
                      </Card>
                    </Grid>
                    <Grid item xs={6} md={3}>
                      <Card>
                        <CardContent>
                          <Typography color="text.secondary" gutterBottom>
                            Directional Accuracy
                          </Typography>
                          <Typography variant="h5">
                            {(metrics.Directional_Accuracy * 100)?.toFixed(1)}%
                          </Typography>
                        </CardContent>
                      </Card>
                    </Grid>
                  </Grid>
                </Paper>
              </Grid>
            )}
          </Grid>
        )}
      </Container>
    </div>
  );
}

export default App;
