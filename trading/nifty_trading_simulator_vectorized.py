#!/usr/bin/env python3
"""
NIFTY 100 Vectorized Trading Simulation Script

This is an optimized version of the trading simulator using vectorbt and pandas_ta
for high-performance vectorized operations. Expected to reduce execution time from
7+ hours to under 30 minutes.

Key Optimizations:
1. Vectorized operations using vectorbt for portfolio simulation
2. Bulk technical indicator calculation using pandas_ta
3. Efficient memory management with chunked processing
4. Parallel processing for multiple symbols
5. Optimized data structures and algorithms

Performance Features:
- Vectorized buy/sell signal generation
- Bulk portfolio calculations
- Memory-efficient data processing
- Fast technical indicator computation
- Parallel symbol processing
"""

import os
import sys
import time
import pandas as pd
import numpy as np
import warnings
import csv
from datetime import datetime, timedelta
from datetime import time as datetime_time
from typing import Dict, List, Tuple, Optional
import logging
from pathlib import Path
import multiprocessing as mp
from functools import partial
from collections import defaultdict

# Suppress warnings for cleaner output
warnings.filterwarnings('ignore')

# Import optimized libraries
try:
    import vectorbt as vbt
    import ta  # Using ta instead of pandas_ta
    from numba import jit, njit
    import requests
except ImportError as e:
    print(f"Missing required libraries for optimization: {e}")
    print("Install with: pip install vectorbt ta numba requests")
    sys.exit(1)

# Import existing utilities
try:
    from trading_utils import NIFTY100_SYMBOLS
    from kite_config import load_access_token
    from telegram_config import get_telegram_config, is_telegram_configured
except ImportError:
    print("Warning: Some utility modules not found. Using defaults.")
    # Use a subset of NIFTY100 symbols if import fails
    NIFTY100_SYMBOLS = [
        'RELIANCE', 'TCS', 'HDFCBANK', 'INFY', 'ICICIBANK', 'KOTAKBANK', 'HINDUNILVR', 'ITC', 'SBIN', 'BHARTIARTL',
        'ASIANPAINT', 'MARUTI', 'BAJFINANCE', 'HCLTECH', 'LT', 'AXISBANK', 'WIPRO', 'ULTRACEMCO', 'DMART', 'ADANIPORTS',
        'POWERGRID', 'SUNPHARMA', 'BAJAJFINSV', 'NTPC', 'ONGC', 'TATAMOTORS', 'TECHM', 'COALINDIA', 'NESTLEIND', 'TITAN',
        'JSWSTEEL', 'INDUSINDBK', 'GRASIM', 'HINDALCO', 'DRREDDY', 'CIPLA', 'BRITANNIA', 'EICHERMOT', 'BPCL', 'TATASTEEL',
        'APOLLOHOSP', 'DIVISLAB', 'BAJAJ-AUTO', 'HDFCLIFE', 'HEROMOTOCO', 'SBILIFE', 'TATACONSUM', 'VEDL', 'GODREJCP', 'ICICIPRULI',
        'ABB', 'ADANIENT', 'ADANIGREEN', 'ADANITRANS', 'AMARAJABAT', 'AMBUJACEM', 'APOLLOTYRE', 'ASHOKLEY', 'AUROPHARMA', 'BALKRISIND',
        'BANDHANBNK', 'BERGEPAINT', 'BIOCON', 'BOSCHLTD', 'CADILAHC', 'CANBK', 'CHOLAFIN', 'COLPAL', 'CONCOR', 'DABUR',
        'GAIL', 'GLAND', 'HAVELLS', 'HDFC', 'HDFCAMC', 'HINDPETRO', 'IBULHSGFIN', 'IDFCFIRSTB', 'INDIGO', 'IOC',
        'IRCTC', 'JINDALSTEL', 'JUBLFOOD', 'LICHSGFIN', 'LUPIN', 'M&M', 'MARICO', 'MCDOWELL-N', 'MINDTREE', 'MOTHERSUMI',
        'MPHASIS', 'MRF', 'NAUKRI', 'NMDC', 'OFSS', 'PAGEIND', 'PEL', 'PETRONET', 'PIDILITIND', 'PNB', 'RAMCO', 'SAIL',
        'SHREECEM', 'SIEMENS', 'UBL', 'UPL', 'VOLTAS', 'ZYDUSLIFE'
    ]

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('vectorized_simulation_logs.log', mode='w'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ==============================================================================
# VECTORIZED TRADING CONFIGURATION
# ==============================================================================

class VectorizedTradingConfig:
    """Optimized configuration for vectorized trading simulation"""
    
    # Data file paths - 15-minute prices and daily indicators
    INTRADAY_DATA_FILE = "output/nifty100_15min_historical_data.parquet"
    DAILY_DATA_FILE = "output/nifty50_historical_data.csv"

    # Date range - Extended historical data
    START_DATE = datetime(2016, 1, 1).date()
    END_DATE = datetime(2025, 10, 17).date()
    
    # Moving Average Type Selection
    MA_TYPE = "SMA"  # Options: "SMA" (Simple/Daily Moving Average) or "EMA" (Exponential Moving Average)
    MA_PERIOD = 50  # Period for moving average (default: 50 days)
    
    # Intraday trading configuration
    INTRADAY_MODE = True  # Enable 15-minute interval trading
    MARKET_OPEN_TIME = datetime.strptime("09:15:00", "%H:%M:%S").time()
    MARKET_CLOSE_TIME = datetime.strptime("15:30:00", "%H:%M:%S").time()
    AVOID_FIRST_LAST_MINUTES = True  # Avoid trading in first/last 15 minutes
    
    # Trading capital
    SEED_AMOUNT = 100000
    
    # Trading rules
    MAX_SINGLE_TRANSACTION = 20000
    MAX_DAILY_INVESTMENT = 60000
    MAX_LOTS_PER_STOCK = 5
    PORTFOLIO_THRESHOLD_FOR_MAX_LOTS = 500000
    
    # Logging and notification controls
    ENABLE_DAILY_SUMMARY_LOGGING = False  # Set to True to enable detailed daily portfolio summary logging (significantly slows down simulation)
    ENABLE_END_OF_DAY_LOGGING = True  # Set to True to enable end-of-day summary logging (significantly slows down simulation)
    SAVE_DAILY_SUMMARIES_CSV = True  # Set to False to skip saving daily_summaries.csv (saves time in results generation)
    ENABLE_TELEGRAM_NOTIFICATIONS = True  # Set to False to disable sending results to Telegram
    
    # Buy/Sell triggers
    PRICE_TOLERANCE_PERCENT = 3.0
    RSI_MIN = 30.0  # Minimum RSI value for buy signal 
    RSI_MAX = 80.0  # Maximum RSI value for buy signal (prevents buying overbought stocks)
    STOP_LOSS_PERCENT = 5.0
    TAKE_PROFIT_PERCENT = 12.5
    
    # Optimization settings
    CHUNK_SIZE = 1000  # Process data in chunks to manage memory
    USE_PARALLEL = True  # Enable parallel processing
    NUM_WORKERS = min(4, mp.cpu_count())  # Number of parallel workers

# ==============================================================================
# OPTIMIZED TECHNICAL INDICATORS
# ==============================================================================

@njit
def fast_sma(prices: np.ndarray, window: int) -> np.ndarray:
    """Fast Simple Moving Average using Numba"""
    result = np.empty_like(prices)
    result[:window-1] = np.nan
    
    for i in range(window-1, len(prices)):
        result[i] = np.mean(prices[i-window+1:i+1])
    
    return result

@njit
def fast_rsi(prices: np.ndarray, window: int = 14) -> np.ndarray:
    """Fast RSI calculation using Numba"""
    deltas = np.diff(prices)
    
    gains = np.where(deltas > 0, deltas, 0.0)
    losses = np.where(deltas < 0, -deltas, 0.0)
    
    avg_gains = np.empty_like(prices)
    avg_losses = np.empty_like(prices)
    avg_gains[:window] = np.nan
    avg_losses[:window] = np.nan
    
    # Initial averages
    avg_gains[window] = np.mean(gains[:window])
    avg_losses[window] = np.mean(losses[:window])
    
    # Exponential moving averages
    alpha = 1.0 / window
    for i in range(window + 1, len(prices)):
        avg_gains[i] = alpha * gains[i-1] + (1 - alpha) * avg_gains[i-1]
        avg_losses[i] = alpha * losses[i-1] + (1 - alpha) * avg_losses[i-1]
    
    rs = avg_gains / avg_losses
    rsi = 100 - (100 / (1 + rs))
    
    return rsi

# Technical indicators are now loaded directly from daily CSV data, 
# no bulk calculation needed for vectorized simulation

# ==============================================================================
# VECTORIZED SIGNAL GENERATION
# ==============================================================================

def check_buy_signal_intraday(current_price: float, indicators: pd.Series, 
                             symbol_data: pd.DataFrame, current_idx: int, current_time: datetime_time) -> Tuple[bool, str]:
    """Check buy signal optimized for 15-minute intervals with Supertrend"""
    
    # Avoid trading in first/last 15 minutes of market
    avoid_start = datetime.strptime("09:30:00", "%H:%M:%S").time()
    avoid_end = datetime.strptime("15:15:00", "%H:%M:%S").time()
    
    if current_time < avoid_start:
        return False, "Market opening period - avoid trading"
    if current_time > avoid_end:
        return False, "Market closing period - avoid trading"
    
    # Use daily indicators from CSV data (merged with 15-minute prices)
    # Select MA type based on configuration (SMA or EMA)
    config = VectorizedTradingConfig()
    if config.MA_TYPE == "EMA":
        # Use EMA
        ma_column = 'ema_50_day_close'
        avg_50_period = indicators.get('ema_50_day_close') or indicators.get('ema_50_day_close_daily')
    else:
        # Use SMA (default)
        ma_column = 'avg_50_day_close'
        avg_50_period = indicators.get('avg_50_day_close') or indicators.get('avg_50_day_close_daily')
    
    close_3_periods_ago = indicators.get('close_3_days_ago') or indicators.get('close_3_days_ago_daily') 
    current_rsi = indicators.get('RSI_daily') or indicators.get('RSI')
    supertrend_direction = indicators.get('supertrend_direction') or indicators.get('supertrend_direction_daily')
    vwap = None  # VWAP not available from daily data, skip this condition
    
    if pd.isna(avg_50_period) or pd.isna(close_3_periods_ago) or pd.isna(current_rsi) or pd.isna(supertrend_direction):
        return False, "Missing technical indicators"
    
    # Intraday criteria - adapted from original logic
    price_diff_percent = abs(current_price - avg_50_period) / avg_50_period * 100
    within_tolerance = price_diff_percent <= config.PRICE_TOLERANCE_PERCENT
    price_above_3periods = current_price > close_3_periods_ago
    
    # Check MA50 slope positive (current MA50 > previous MA50)
    ma50_slope_positive = False
    if current_idx > 0:
        if config.MA_TYPE == "EMA":
            prev_ma50 = symbol_data.iloc[current_idx - 1].get('ema_50_day_close') or symbol_data.iloc[current_idx - 1].get('ema_50_day_close_daily')
        else:
            prev_ma50 = symbol_data.iloc[current_idx - 1].get('avg_50_day_close') or symbol_data.iloc[current_idx - 1].get('avg_50_day_close_daily')
        if not pd.isna(prev_ma50):
            ma50_slope_positive = avg_50_period > prev_ma50
    
    # RSI crosses above threshold
    rsi_in_range = config.RSI_MIN < current_rsi < config.RSI_MAX
    
    # Supertrend uptrend check (direction = 1 means uptrend)
    supertrend_uptrend = supertrend_direction == 1
    
    # Additional intraday conditions (VWAP not available from daily data, so skip it)
    price_above_vwap = True  # Skip VWAP condition since it's not in daily data
    
    # All conditions must be met - adapted for intraday using daily indicators
    if within_tolerance and price_above_3periods and ma50_slope_positive and rsi_in_range and supertrend_uptrend and price_above_vwap:
        ma_type_name = "EMA50" if config.MA_TYPE == "EMA" else "MA50"
        reason = f"INTRADAY BUY - Price {current_price:.2f} within {config.PRICE_TOLERANCE_PERCENT}% of {ma_type_name} {avg_50_period:.2f}, > 3-periods ago {close_3_periods_ago:.2f}, {ma_type_name} slope positive, RSI {current_rsi:.1f} in range ({config.RSI_MIN}-{config.RSI_MAX}), Supertrend uptrend (using daily indicators)"
        return True, reason
    
    # Return detailed failure reason
    ma_type_name = "EMA50" if config.MA_TYPE == "EMA" else "MA50"
    failed_conditions = []
    if not within_tolerance:
        failed_conditions.append(f"Price {current_price:.2f} not within {config.PRICE_TOLERANCE_PERCENT}% of {ma_type_name} {avg_50_period:.2f} (diff: {price_diff_percent:.2f}%)")
    if not price_above_3periods:
        failed_conditions.append(f"Price {current_price:.2f} <= 3-periods ago {close_3_periods_ago:.2f}")
    if not ma50_slope_positive:
        failed_conditions.append(f"{ma_type_name} slope not positive")
    if not rsi_in_range:
        failed_conditions.append(f"RSI {current_rsi:.1f} not in range ({config.RSI_MIN}-{config.RSI_MAX})")
    if not supertrend_uptrend:
        failed_conditions.append(f"Supertrend not in uptrend (direction: {supertrend_direction})")
    # Skip VWAP condition in failed conditions since it's not from daily data
    
    return False, "; ".join(failed_conditions)

def check_buy_signal_original(current_price: float, daily_indicators: pd.Series, 
                             symbol_data: pd.DataFrame, current_idx: int) -> Tuple[bool, str]:
    """Check buy signal using exact original logic (backward compatibility)"""
    # For backward compatibility, use intraday logic with time check
    current_time = daily_indicators.get('time', datetime_time(12, 0, 0))
    return check_buy_signal_intraday(current_price, daily_indicators, symbol_data, current_idx, current_time)

def check_sell_signal_original(position_lot: Dict, current_price: float) -> Tuple[bool, str]:
    """Check sell signal using exact original logic with trailing stop loss"""
    buy_price = position_lot['buy_price']
    highest_price = position_lot.get('highest_price', buy_price)
    trailing_stop_price = position_lot.get('trailing_stop_price', buy_price * (1 - VectorizedTradingConfig.STOP_LOSS_PERCENT / 100))
    
    # Calculate profit/loss percentage
    pl_percent = (current_price - buy_price) / buy_price * 100
    
    # Trailing Stop Loss: Check if current price drops below trailing stop price
    if current_price <= trailing_stop_price:
        trailing_loss_from_high = ((highest_price - current_price) / highest_price) * 100
        return True, f"Trailing Stop Loss: {trailing_loss_from_high:.2f}% drop from high ₹{highest_price:.2f} (Trail: ₹{trailing_stop_price:.2f})"
    
    # Take profit trigger - exact original logic
    if pl_percent >= VectorizedTradingConfig.TAKE_PROFIT_PERCENT:
        return True, f"Take Profit: {pl_percent:.2f}% gain"
    
    return False, ""

def update_trailing_stop_loss(position_lot: Dict, current_price: float) -> None:
    """Update trailing stop loss for position lot - moves up with price, never down"""
    # Update highest price if current price is higher
    if current_price > position_lot.get('highest_price', position_lot['buy_price']):
        position_lot['highest_price'] = current_price
        # Calculate new trailing stop price (STOP_LOSS_PERCENT below the new highest price)
        new_trailing_stop = current_price * (1 - VectorizedTradingConfig.STOP_LOSS_PERCENT / 100)
        # Only update if the new trailing stop is higher (never lower the stop loss)
        if new_trailing_stop > position_lot.get('trailing_stop_price', 0):
            position_lot['trailing_stop_price'] = new_trailing_stop

def calculate_quantity_original(price: float) -> int:
    """Calculate quantity using exact original logic"""
    max_quantity = int(20000 / price)  # MAX_SINGLE_TRANSACTION
    return max(1, max_quantity)  # Ensure at least 1 share

def check_individual_lot_sell_signals(position_lots: List[Dict], current_price: float) -> List[Tuple[Dict, str]]:
    """
    Check which position lots should be sold with proper FIFO constraints.
    
    FIFO Rules from original implementation:
    - Oldest lot (index 0) can always sell independently
    - Newer lots can only sell if ALL older lots are also selling in the same evaluation
    
    Args:
        position_lots: List of position lots (index 0 is oldest)
        current_price: Current stock price
        
    Returns:
        List of (position_lot, sell_reason) tuples that should be sold
    """
    if not position_lots:
        return []
    
    lots_to_sell = []
    all_previous_selling = True  # Track if all lots before current one are selling
    
    for i, position_lot in enumerate(position_lots):
        should_sell, sell_reason = check_sell_signal_original(position_lot, current_price)
        
        if should_sell:
            if i == 0:
                # Oldest lot can always sell
                lots_to_sell.append((position_lot, sell_reason))
            elif all_previous_selling:
                # Newer lot can sell only if all previous lots are selling
                lots_to_sell.append((position_lot, sell_reason))
            else:
                # FIFO constraint violation - newer lot wants to sell but older lots don't
                logger.debug(f"FIFO constraint: Lot {i} wants to sell ({sell_reason}) but older lots are not selling")
                all_previous_selling = False
                break
        else:
            # This lot is not selling, so no newer lots can sell
            all_previous_selling = False
    
    return lots_to_sell

# ==============================================================================
# VECTORIZED PORTFOLIO SIMULATION
# ==============================================================================

class VectorizedTradingSimulator:
    """High-performance vectorized trading simulator"""
    
    def __init__(self):
        self.config = VectorizedTradingConfig()
        self.data = None
        self.results = {}
        
        # Performance tracking
        self.start_time = None
        self.processing_times = {}
        
        # Track missed opportunities
        self.missed_opportunities = []
        
        logger.info("Vectorized Trading Simulator initialized")
    
    def load_and_prepare_data(self) -> pd.DataFrame:
        """Load and merge 15-minute prices with daily technical indicators"""
        logger.info("Loading 15-minute close prices and daily technical indicators...")
        start_time = time.time()
        
        try:
            # 1. Load 15-minute close prices from Parquet file (only close price needed)
            logger.info("Loading 15-minute close prices from parquet file...")
            intraday_df = pd.read_parquet(self.config.INTRADAY_DATA_FILE)
            logger.info(f"Loaded {len(intraday_df):,} 15-minute records from {self.config.INTRADAY_DATA_FILE}")
            
            # Keep only necessary columns from intraday data (symbol, date, time, close, high, low)
            # We need high/low for some calculations but will use daily indicators for signals
            intraday_columns = ['symbol', 'date', 'time', 'close', 'high', 'low']
            if 'datetime' in intraday_df.columns:
                intraday_columns.append('datetime')
            
            # Keep only the columns we need and exclude intraday indicators
            available_intraday_cols = [col for col in intraday_columns if col in intraday_df.columns]
            intraday_df = intraday_df[available_intraday_cols].copy()
            
            # Ensure datetime columns are properly formatted
            if 'datetime' not in intraday_df.columns:
                intraday_df['datetime'] = pd.to_datetime(intraday_df['date'].astype(str) + ' ' + intraday_df['time'].astype(str))
            else:
                intraday_df['datetime'] = pd.to_datetime(intraday_df['datetime'])
            
            # Extract date and time components if not present
            if 'date' not in intraday_df.columns or intraday_df['date'].dtype != 'object':
                intraday_df['date'] = intraday_df['datetime'].dt.date
            if 'time' not in intraday_df.columns:
                intraday_df['time'] = intraday_df['datetime'].dt.time
            
            # 2. Load daily technical indicators from CSV file
            logger.info("Loading daily technical indicators from CSV file...")
            daily_df = pd.read_csv(self.config.DAILY_DATA_FILE)
            logger.info(f"Loaded {len(daily_df):,} daily records from {self.config.DAILY_DATA_FILE}")
            
            # Convert date column to date type for proper merging
            daily_df['date'] = pd.to_datetime(daily_df['date']).dt.date
            
            # Keep only technical indicator columns from daily data (including Supertrend and EMA)
            daily_indicator_columns = [
                'symbol', 'date', 'avg_10_day_close', 'avg_20_day_close', 'avg_50_day_close', 
                'avg_200_day_close', 'ema_50_day_close', 'close_3_days_ago', 'RSI', '52_week_high', '52_week_low',
                'supertrend', 'supertrend_direction'
            ]
            
            # Check which columns exist in daily data and keep only those
            available_daily_columns = [col for col in daily_indicator_columns if col in daily_df.columns]
            daily_df = daily_df[available_daily_columns].copy()
            
            logger.info(f"Available daily indicators: {[col for col in available_daily_columns if col not in ['symbol', 'date']]}")
            
            # 3. Filter both datasets by date range and symbols
            date_filter = (
                (intraday_df['date'] >= self.config.START_DATE) & 
                (intraday_df['date'] <= self.config.END_DATE)
            )
            intraday_df = intraday_df[date_filter].copy()
            
            date_filter_daily = (
                (daily_df['date'] >= self.config.START_DATE) & 
                (daily_df['date'] <= self.config.END_DATE)
            )
            daily_df = daily_df[date_filter_daily].copy()
            
            # Filter for NIFTY100 symbols if available
            if NIFTY100_SYMBOLS:
                intraday_df = intraday_df[intraday_df['symbol'].isin(NIFTY100_SYMBOLS)].copy()
                daily_df = daily_df[daily_df['symbol'].isin(NIFTY100_SYMBOLS)].copy()
            
            # 4. Filter intraday data for market hours only
            if self.config.INTRADAY_MODE:
                intraday_df = intraday_df[
                    (intraday_df['time'] >= self.config.MARKET_OPEN_TIME) & 
                    (intraday_df['time'] <= self.config.MARKET_CLOSE_TIME)
                ].copy()
                
                # Avoid first/last 15 minutes if configured
                if self.config.AVOID_FIRST_LAST_MINUTES:
                    avoid_start = datetime.strptime("09:30:00", "%H:%M:%S").time()
                    avoid_end = datetime.strptime("15:15:00", "%H:%M:%S").time()
                    intraday_df = intraday_df[
                        (intraday_df['time'] >= avoid_start) & 
                        (intraday_df['time'] <= avoid_end)
                    ].copy()
            
            # 5. Merge intraday prices with daily indicators (left join on symbol and date)
            logger.info("Merging 15-minute prices with daily technical indicators...")
            df = intraday_df.merge(
                daily_df, 
                on=['symbol', 'date'], 
                how='left', 
                suffixes=('', '_daily')
            )
            
            logger.info(f"Merged dataset: {len(df):,} records")
            
            # Check merge success - use appropriate MA column based on config
            ma_column_to_check = 'ema_50_day_close' if self.config.MA_TYPE == "EMA" else 'avg_50_day_close'
            missing_indicators = df[[ma_column_to_check, 'RSI', 'close_3_days_ago']].isnull().any(axis=1).sum()
            if missing_indicators > 0:
                logger.warning(f"⚠️  {missing_indicators} records missing daily indicators (will be filtered out during trading)")

            
            # Sort for optimal processing (by symbol and datetime for intraday)
            df = df.sort_values(['symbol', 'datetime']).reset_index(drop=True)
            
            load_time = time.time() - start_time
            self.processing_times['data_loading'] = load_time
            
            logger.info(f"Data loaded, merged and filtered in {load_time:.2f} seconds")
            logger.info(f"Processing {df['symbol'].nunique()} symbols with {len(df):,} 15-minute intervals")
            logger.info(f"Date range: {df['date'].min()} to {df['date'].max()}")
            logger.info(f"Time range: {df['time'].min()} to {df['time'].max()}")
            logger.info(f"Average trading intervals per symbol per day: {len(df) // (df['symbol'].nunique() * len(df['date'].unique()))}")
            
            # Log sample merged data for verification
            sample_data = df[df['symbol'] == df['symbol'].iloc[0]].head(3)
            logger.info("Sample merged data verification:")
            for _, row in sample_data.iterrows():
                # Use appropriate MA column based on config
                if self.config.MA_TYPE == "EMA":
                    ma50 = row.get('ema_50_day_close') or row.get('ema_50_day_close_daily', 'N/A')
                    ma_label = "EMA50"
                else:
                    ma50 = row.get('avg_50_day_close') or row.get('avg_50_day_close_daily', 'N/A')
                    ma_label = "MA50"
                rsi = row.get('RSI_daily') or row.get('RSI', 'N/A')
                close_3d = row.get('close_3_days_ago') or row.get('close_3_days_ago_daily', 'N/A')
                supertrend_dir = row.get('supertrend_direction') or row.get('supertrend_direction_daily', 'N/A')
                logger.info(f"  {row['symbol']} {row['date']} {row['time']}: Close=₹{row['close']:.2f}, "
                          f"{ma_label}=₹{ma50}, RSI={rsi}, Close-3d=₹{close_3d}, Supertrend={supertrend_dir}")
            
            return df
            
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            return pd.DataFrame()
    
    def run_vectorized_simulation(self) -> Dict:
        """Run the complete vectorized simulation"""
        self.start_time = time.time()
        logger.info("Starting vectorized trading simulation...")
        
        # Load and prepare data
        self.data = self.load_and_prepare_data()
        if self.data.empty:
            logger.error("No data available for simulation")
            return {}
        
        # Technical indicators loaded from daily CSV data - no recalculation needed
        indicator_start = time.time()
        logger.info("Technical indicators loaded from daily CSV data - no recalculation needed")
        self.processing_times['indicators'] = time.time() - indicator_start
        
        # Run simulation using vectorbt
        simulation_start = time.time()
        portfolio_results = self._run_vectorbt_simulation()
        self.processing_times['simulation'] = time.time() - simulation_start
        
        # Generate comprehensive results
        results_start = time.time()
        final_results = self._generate_comprehensive_results(portfolio_results)
        self.processing_times['results_generation'] = time.time() - results_start
        
        # Save results
        save_start = time.time()
        self._save_vectorized_results(final_results)
        self.processing_times['saving'] = time.time() - save_start
        
        # Calculate total time
        total_time = time.time() - self.start_time
        self.processing_times['total'] = total_time
        
        # Log performance summary
        self._log_performance_summary()
        
        # Send to Telegram if configured
        if self.config.ENABLE_TELEGRAM_NOTIFICATIONS:
            try:
                self._send_results_to_telegram()
            except Exception as e:
                logger.warning(f"Failed to send results to Telegram: {e}")
        else:
            logger.info("Telegram notifications disabled by configuration")
        
        return final_results
    
    def _generate_comprehensive_daily_summaries(self, results: Dict) -> List[Dict]:
        """Generate comprehensive daily summaries matching exact original format"""
        transactions = results.get('transactions', [])
        positions = results.get('positions', [])
        
        if not transactions:
            return []
        
        # Group transactions by date
        from collections import defaultdict
        daily_transactions = defaultdict(list)
        
        for t in transactions:
            daily_transactions[t['date']].append(t)
        
        # Track running metrics exactly like original
        cumulative_realized_pnl = 0
        cumulative_invested = 0
        cumulative_sold = 0
        running_positions = {}  # symbol -> {'quantity': int, 'avg_price': float, 'total_cost': float}
        
        daily_summaries = []
        
        # Process each trading day
        for date in sorted(daily_transactions.keys()):
            day_transactions = daily_transactions[date]
            
            # Calculate daily metrics
            daily_buys = [t for t in day_transactions if t['action'] == 'BUY']
            daily_sells = [t for t in day_transactions if t['action'] == 'SELL']
            
            daily_invested = sum(t['amount'] for t in daily_buys)
            daily_sold = sum(t['amount'] for t in daily_sells)
            daily_realized_pnl = sum(t.get('pnl', 0) for t in daily_sells)
            
            # Update cumulatives
            cumulative_invested += daily_invested
            cumulative_sold += daily_sold
            cumulative_realized_pnl += daily_realized_pnl
            
            # Update running positions for portfolio value calculation
            for transaction in day_transactions:
                symbol = transaction['symbol']
                
                if transaction['action'] == 'BUY':
                    if symbol not in running_positions:
                        running_positions[symbol] = {'quantity': 0, 'total_cost': 0, 'avg_price': 0}
                    
                    # Update position with new buy
                    old_quantity = running_positions[symbol]['quantity']
                    old_cost = running_positions[symbol]['total_cost']
                    new_quantity = old_quantity + transaction['quantity']
                    new_cost = old_cost + transaction['amount']
                    
                    running_positions[symbol]['quantity'] = new_quantity
                    running_positions[symbol]['total_cost'] = new_cost
                    running_positions[symbol]['avg_price'] = new_cost / new_quantity if new_quantity > 0 else 0
                    
                elif transaction['action'] == 'SELL':
                    if symbol in running_positions:
                        # For sell, reduce position (FIFO assumed)
                        sell_qty = transaction['quantity']
                        if running_positions[symbol]['quantity'] > 0:
                            avg_cost = running_positions[symbol]['total_cost'] / running_positions[symbol]['quantity']
                            cost_reduction = min(sell_qty, running_positions[symbol]['quantity']) * avg_cost
                            
                            running_positions[symbol]['quantity'] -= sell_qty
                            running_positions[symbol]['total_cost'] -= cost_reduction
                            
                            # Update average price
                            if running_positions[symbol]['quantity'] > 0:
                                running_positions[symbol]['avg_price'] = running_positions[symbol]['total_cost'] / running_positions[symbol]['quantity']
                            else:
                                # Position fully closed
                                del running_positions[symbol]
            
            # Calculate portfolio metrics at cost (like original)
            portfolio_value_at_cost = sum(pos['total_cost'] for pos in running_positions.values())
            
            # FIXED: Calculate available capital using cash flow tracking
            # Available Capital = Seed Amount - Total Money Spent on Buys + Total Money Received from Sells
            available_capital = self.config.SEED_AMOUNT - cumulative_invested + cumulative_sold
            
            # Validate that available capital is never negative (safety check)
            if available_capital < -0.01:  # Allow small floating point errors
                logger.error(f"🚨 CRITICAL: Available capital is NEGATIVE on {date}: ₹{available_capital:,.2f}")
                logger.error(f"   Seed: ₹{self.config.SEED_AMOUNT:,.2f}")
                logger.error(f"   Cumulative Invested: ₹{cumulative_invested:,.2f}")
                logger.error(f"   Cumulative Sold: ₹{cumulative_sold:,.2f}")
                logger.error(f"   Portfolio Value (at cost): ₹{portfolio_value_at_cost:,.2f}")
                logger.error(f"   Realized P&L: ₹{cumulative_realized_pnl:,.2f}")
                logger.error(f"   This indicates trades were executed beyond available capital!")
                # Force to zero to prevent further issues
                available_capital = max(0, available_capital)
            
            # Calculate unrealized P&L (would need current prices from data - simplified for now)
            daily_unrealized_pnl = 0  # This would require current market prices
            cumulative_unrealized_pnl = daily_unrealized_pnl
            
            # Calculate total portfolio value (portfolio at cost + available capital)
            end_portfolio_value = portfolio_value_at_cost + available_capital
            
            # Create daily summary matching exact original format
            daily_summary = {
                'date': date,
                'end_portfolio_value': end_portfolio_value,
                'daily_realized_pnl': daily_realized_pnl,
                'daily_realized_pnl_percent': (daily_realized_pnl / self.config.SEED_AMOUNT) * 100,
                'cumulative_realized_pnl': cumulative_realized_pnl,
                'cumulative_realized_pnl_percent': (cumulative_realized_pnl / self.config.SEED_AMOUNT) * 100,
                'daily_unrealized_pnl': daily_unrealized_pnl,
                'daily_unrealized_pnl_percent': (daily_unrealized_pnl / self.config.SEED_AMOUNT) * 100,
                'cumulative_unrealized_pnl': cumulative_unrealized_pnl,
                'cumulative_unrealized_pnl_percent': (cumulative_unrealized_pnl / self.config.SEED_AMOUNT) * 100,
                'daily_invested': daily_invested,
                'cumulative_invested': cumulative_invested,
                'available_capital': available_capital,
                'total_positions': len(running_positions),
                'unique_stocks': len(set(t['symbol'] for t in day_transactions)),
                'daily_sold': daily_sold
            }
            
            daily_summaries.append(daily_summary)
        
        return daily_summaries
    
    def _run_vectorbt_simulation(self) -> Dict:
        """Run portfolio simulation using vectorbt for maximum performance"""
        logger.info("Running vectorbt portfolio simulation...")
        
        # Use the chronological processing with shared capital and scoring prioritization
        results = self._process_all_symbols_with_shared_capital()
        
        return results
    
    def _process_symbol_vectorbt_with_global_capital(self, symbol: str) -> Dict:
        """Process individual symbol using global capital tracking"""
        try:
            # Get symbol data
            symbol_data = self.data[self.data['symbol'] == symbol].copy()
            if symbol_data.empty:
                return {'symbol': symbol, 'transactions': [], 'positions': []}
            
            symbol_data = symbol_data.sort_values('date').reset_index(drop=True)
            transactions = []
            positions = []
            
            # Initialize portfolio tracking for this symbol
            position_lots = []  # FIFO queue of open positions
            
            # Process each row with global capital awareness
            for idx, row in symbol_data.iterrows():
                current_price = row['close']
                trade_date = row['date']
                
                # Check sell signals first (releases capital back to global pool)
                current_rsi = row.get('RSI_daily', row.get('RSI', 50.0))
                lots_to_sell = self._check_sell_signals_with_global_capital(
                    position_lots, current_price, trade_date, symbol, current_rsi
                )
                
                # Execute sells
                for position_to_sell in lots_to_sell:
                    sell_result = self._execute_sell_with_global_capital(
                        position_to_sell, current_price, trade_date, symbol
                    )
                    transactions.extend(sell_result['transactions'])
                    positions.extend(sell_result['positions'])
                    position_lots.remove(position_to_sell)
                
                # Check buy signals with global capital validation
                buy_signal = self._check_buy_signals_with_global_capital(row, symbol)
                if buy_signal:
                    logger.info(f"🔍 BUY SIGNAL DETECTED: {symbol} @ {trade_date} - Price: ₹{current_price:.2f}")
                    buy_result = self._execute_buy_with_global_capital(
                        row, current_price, trade_date, symbol
                    )
                    if buy_result['success']:
                        transactions.extend(buy_result['transactions'])
                        position_lots.extend(buy_result['positions'])
                    else:
                        logger.info(f"   Buy signal found but execution failed")
                elif idx < 10:  # Log first few checks for debugging
                    rsi = row.get('RSI_daily', row.get('RSI', 50))
                    # Use appropriate MA column based on config
                    if self.config.MA_TYPE == "EMA":
                        ma50 = row.get('ema_50_day_close', row.get('ema_50_day_close_daily', current_price))
                        ma_label = "EMA50"
                    else:
                        ma50 = row.get('avg_50_day_close', row.get('avg_50_day_close_daily', current_price))
                        ma_label = "MA50"
                    close_3_ago = row.get('close_3_days_ago', current_price)
                    logger.info(f"   No buy signal: {symbol} @ {trade_date} - RSI: {rsi:.1f}, Price: ₹{current_price:.2f}, {ma_label}: ₹{ma50:.2f}, Close-3: ₹{close_3_ago:.2f}")
            
            # Handle remaining open positions
            if position_lots:
                last_row = symbol_data.iloc[-1]
                for position in position_lots:
                    final_position = self._create_final_position(position, last_row, symbol)
                    positions.append(final_position)
            
            return {'symbol': symbol, 'transactions': transactions, 'positions': positions}
            
        except Exception as e:
            logger.error(f"Error processing {symbol}: {e}")
            return {'symbol': symbol, 'transactions': [], 'positions': []}
    
    def _check_sell_signals_with_global_capital(self, position_lots: list, current_price: float, 
                                              trade_date, symbol: str, current_rsi: float = None) -> list:
        """Check which positions should be sold using complete sell logic"""
        lots_to_sell = []
        for position in position_lots:
            # Update trailing stop
            if current_price > position['highest_price']:
                position['highest_price'] = current_price
                position['trailing_stop_price'] = current_price * (1 - self.config.STOP_LOSS_PERCENT / 100)
            
            # Use the complete sell signal logic from check_sell_signal_original
            should_sell, sell_reason = check_sell_signal_original(position, current_price)
            
            if should_sell:
                # Store sell reason and RSI for transaction logging
                position['sell_reason'] = sell_reason
                position['sell_rsi'] = current_rsi if current_rsi is not None else 0.0
                lots_to_sell.append(position)
        
        return lots_to_sell
    
    def _execute_sell_with_global_capital(self, position: dict, current_price: float, 
                                        trade_date, symbol: str) -> dict:
        """Execute sell transaction and update global capital"""
        from datetime import time as datetime_time
        
        sell_amount = current_price * position['quantity']
        pnl = sell_amount - position['buy_amount']
        pnl_percent = (pnl / position['buy_amount']) * 100
        
        # Capital updates handled by calling function in new shared capital system
        
        trade_datetime = pd.Timestamp.combine(trade_date, datetime_time(12, 30, 0))
        
        # Get sell reason and RSI from position (set by sell signal check)
        sell_reason = position.get('sell_reason', f"Trailing Stop Loss: {pnl_percent:.2f}% P&L")
        sell_rsi = position.get('sell_rsi', 0.0)
        
        sell_transaction = {
            'date': trade_date,
            'timestamp': trade_datetime,
            'symbol': symbol,
            'action': 'SELL',
            'price': current_price,
            'quantity': position['quantity'],
            'amount': sell_amount,
            'avg_price': position['buy_price'],
            'reason': sell_reason,
            'realized_pnl': pnl,
            'realized_pnl_percent': pnl_percent,
            'pnl': pnl,  # Also add as 'pnl' field for compatibility
            'rsi': sell_rsi,  # Add RSI at sell
            'holding_days': (trade_date - position['buy_date']).days
        }
        
        closed_position = {
            'symbol': symbol,
            'entry_date': position['buy_date'],
            'exit_date': trade_date,
            'entry_price': position['buy_price'],
            'exit_price': current_price,
            'quantity': position['quantity'],
            'invested_amount': position['buy_amount'],
            'return_amount': sell_amount,
            'realized_pnl': pnl,
            'realized_pnl_percent': pnl_percent,
            'holding_days': (trade_date - position['buy_date']).days,
            'status': 'CLOSED'
        }
        
        return {'transactions': [sell_transaction], 'positions': [closed_position]}
    
    def _check_buy_signals_with_global_capital(self, row: pd.Series, symbol: str) -> bool:
        """Check if buy signals are met with simplified logic including Supertrend"""
        try:
            current_price = row['close']
            rsi = row.get('RSI_daily', row.get('RSI', 50))
            # Use appropriate MA column based on config
            if self.config.MA_TYPE == "EMA":
                ma50 = row.get('ema_50_day_close', row.get('ema_50_day_close_daily', current_price))
            else:
                ma50 = row.get('avg_50_day_close', row.get('avg_50_day_close_daily', current_price))
            close_3_ago = row.get('close_3_days_ago', current_price)
            supertrend_direction = row.get('supertrend_direction', 0)
            
            # Simplified buy logic - must have valid data
            if pd.isna(rsi) or pd.isna(ma50) or pd.isna(close_3_ago) or pd.isna(supertrend_direction):
                return False
                
            rsi_in_range = self.config.RSI_MIN < rsi < self.config.RSI_MAX
            price_near_ma50 = abs(current_price - ma50) / ma50 <= (self.config.PRICE_TOLERANCE_PERCENT / 100) if ma50 > 0 else False
            price_above_3ago = current_price > close_3_ago
            supertrend_uptrend = supertrend_direction == 1  # Buy only in uptrend
            
            return rsi_in_range and price_near_ma50 and price_above_3ago and supertrend_uptrend
            
        except Exception as e:
            logger.debug(f"Error checking buy signals for {symbol}: {e}")
            return False
    
    def _execute_buy_with_global_capital(self, row: pd.Series, current_price: float, 
                                       trade_date, symbol: str, quantity: int = None) -> dict:
        """Execute buy transaction with global capital validation"""
        from datetime import time as datetime_time
        
        # Use provided quantity or calculate default
        if quantity is None:
            quantity = self._calculate_quantity(current_price)
        
        buy_amount = current_price * quantity
        
        # Capital validation handled by calling function in new shared capital system
        
        trade_datetime = pd.Timestamp.combine(trade_date, datetime_time(12, 30, 0))
        
        # Calculate buy score for prioritization
        buy_score = self.calculate_buy_score(current_price, row)
        
        # Get detailed values for elaborate reason
        rsi_value = float(row.get('RSI_daily', row.get('RSI', 0)))
        # Use appropriate MA column based on config
        if self.config.MA_TYPE == "EMA":
            ma50_value = float(row.get('ema_50_day_close', row.get('ema_50_day_close_daily', 0)))
            ma_label = "EMA50"
        else:
            ma50_value = float(row.get('avg_50_day_close', row.get('avg_50_day_close_daily', 0)))
            ma_label = "MA50"
        close_3_days_ago_value = float(row.get('close_3_days_ago', 0))
        supertrend_direction = float(row.get('supertrend_direction', 0))
        
        # Calculate price vs MA50 percentage
        ma50_diff_percent = ((current_price - ma50_value) / ma50_value * 100) if ma50_value > 0 else 0
        close_3d_diff_percent = ((current_price - close_3_days_ago_value) / close_3_days_ago_value * 100) if close_3_days_ago_value > 0 else 0
        
        elaborate_reason = (
            f"BUY SIGNAL: Price ₹{current_price:.2f} vs {ma_label} ₹{ma50_value:.2f} "
            f"({ma50_diff_percent:+.2f}%), vs 3d-ago ₹{close_3_days_ago_value:.2f} "
            f"({close_3d_diff_percent:+.2f}%), RSI {rsi_value:.1f}, Supertrend {'Uptrend' if supertrend_direction == 1 else 'Downtrend'}, Score {buy_score:.2f}"
        )
        
        buy_transaction = {
            'date': trade_date,
            'timestamp': trade_datetime,
            'symbol': symbol,
            'action': 'BUY',
            'price': current_price,
            'quantity': quantity,
            'amount': buy_amount,
            'reason': elaborate_reason,
            'rsi': rsi_value,
            'avg_50_day': ma50_value,
            'close_3_days_ago': close_3_days_ago_value,
            'supertrend_direction': supertrend_direction,
            'score': buy_score,
            'pnl': 0.0  # Add pnl field for consistency (0 for buys)
        }
        
        new_position = {
            'buy_date': trade_date,
            'buy_timestamp': trade_datetime,
            'buy_price': current_price,
            'quantity': quantity,
            'buy_amount': buy_amount,
            'highest_price': current_price,
            'trailing_stop_price': current_price * (1 - self.config.STOP_LOSS_PERCENT / 100)
        }
        
        logger.debug(f"✅ BUY EXECUTED: {symbol} {quantity} shares @ ₹{current_price:.2f} = ₹{buy_amount:,.2f}")
        
        return {'success': True, 'transactions': [buy_transaction], 'positions': [new_position]}

    def _process_all_symbols_with_shared_capital(self) -> Dict:
        """Process all symbols chronologically with shared capital pool and scoring prioritization"""
        # Validate data has symbol column
        if self.data is None or self.data.empty:
            logger.error("No data available for processing")
            return {}
        
        if 'symbol' not in self.data.columns:
            logger.error(f"'symbol' column not found in data. Available columns: {self.data.columns.tolist()}")
            return {}
        
        symbols = self.data['symbol'].unique()
        logger.info(f"Processing {len(symbols)} symbols with shared capital pool and scoring prioritization")
        
        # Initialize shared state
        shared_capital = self.config.SEED_AMOUNT
        all_symbol_positions = {symbol: [] for symbol in symbols}
        results = {symbol: {'symbol': symbol, 'transactions': [], 'positions': []} for symbol in symbols}
        
        # Get all unique datetime combinations and process chronologically
        if 'time' not in self.data.columns:
            self.data['time'] = '12:00:00'
        
        self.data['datetime_key'] = pd.to_datetime(
            self.data['date'].astype(str) + ' ' + self.data['time'].astype(str)
        )
        
        all_datetimes = sorted(self.data['datetime_key'].unique())
        current_date = None
        daily_investment = 0
        
        # Track end-of-day snapshots for daily summaries
        daily_snapshots = []
        daily_txn_count = 0
        daily_buy_count = 0
        daily_sell_count = 0
        
        # Process each datetime chronologically across all symbols
        for idx, current_datetime in enumerate(all_datetimes):
            datetime_data = self.data[self.data['datetime_key'] == current_datetime].copy()
            
            # Check if this is the last datetime of the day (capture end-of-day snapshot)
            is_last_datetime_of_day = (idx == len(all_datetimes) - 1 or 
                                      all_datetimes[idx + 1].date() != current_datetime.date())
            
            # Reset daily investment on new day
            if current_date != current_datetime.date():
                current_date = current_datetime.date()
                daily_investment = 0
                daily_txn_count = 0
                daily_buy_count = 0
                daily_sell_count = 0
                logger.debug(f"📅 NEW TRADING DAY: {current_date} - Available Capital: ₹{shared_capital:,.2f}")
            
            # STEP 1: Process all SELL signals first (releases capital)
            for _, row in datetime_data.iterrows():
                symbol = row['symbol']
                sell_result = self._process_symbol_sells(symbol, row, all_symbol_positions[symbol])
                
                if sell_result['transactions']:
                    results[symbol]['transactions'].extend(sell_result['transactions'])
                    results[symbol]['positions'].extend(sell_result['positions'])
                    shared_capital += sum(t['amount'] for t in sell_result['transactions'])
                    all_symbol_positions[symbol] = sell_result['updated_positions']
                    # Track daily sells
                    daily_sell_count += len(sell_result['transactions'])
                    daily_txn_count += len(sell_result['transactions'])
                    logger.debug(f"💰 SELL: {symbol} - Capital Released: ₹{sum(t['amount'] for t in sell_result['transactions']):,.2f}")
            
            # STEP 2: Collect all BUY candidates and score them
            buy_candidates = []
            for _, row in datetime_data.iterrows():
                symbol = row['symbol']
                
                # Check if this symbol meets buy criteria
                if self._check_buy_signals_with_global_capital(row, symbol):
                    # Calculate transaction amount
                    quantity = self._calculate_quantity(row['close'])
                    transaction_amount = row['close'] * quantity
                    
                    # Check single transaction limit
                    if transaction_amount > self.config.MAX_SINGLE_TRANSACTION:
                        # Log missed opportunity - Single transaction limit exceeded
                        self._log_missed_opportunity(
                            row=row,
                            symbol=symbol,
                            reason=f"Single transaction limit exceeded (Amount: ₹{transaction_amount:,.2f} > Limit: ₹{self.config.MAX_SINGLE_TRANSACTION:,.2f})",
                            available_capital=shared_capital,
                            daily_investment=daily_investment
                        )
                        logger.debug(f"❌ SKIP BUY: {symbol} - Single transaction limit exceeded (₹{transaction_amount:,.2f} > ₹{self.config.MAX_SINGLE_TRANSACTION:,.2f})")
                        continue
                    
                    # Check position limits dynamically based on portfolio value
                    max_lots = self.get_dynamic_max_lots_per_stock(shared_capital, all_symbol_positions)
                    if len(all_symbol_positions[symbol]) >= max_lots:
                        # Log missed opportunity - Max lots per stock reached
                        self._log_missed_opportunity(
                            row=row,
                            symbol=symbol,
                            reason=f"Max lots per stock reached ({len(all_symbol_positions[symbol])}/{max_lots})",
                            available_capital=shared_capital,
                            daily_investment=daily_investment
                        )
                        logger.debug(f"❌ SKIP BUY: {symbol} - Max lots reached ({len(all_symbol_positions[symbol])}/{max_lots})")
                        continue
                    
                    # Calculate score for prioritization
                    buy_score = self.calculate_buy_score(row['close'], row)
                    
                    candidate = {
                        'symbol': symbol,
                        'row': row,
                        'price': row['close'],
                        'score': buy_score,
                        'estimated_cost': row['close'] * self._calculate_quantity(row['close'])
                    }
                    buy_candidates.append(candidate)
                    logger.debug(f"🎯 BUY CANDIDATE: {symbol} @ ₹{row['close']:.2f} - Score: {buy_score:.2f}")
            
            # STEP 3: Prioritize candidates by score and execute within capital limits
            if buy_candidates:
                prioritized_candidates = self._prioritize_buy_candidates(buy_candidates, shared_capital)
                
                for candidate in prioritized_candidates:
                    symbol = candidate['symbol']
                    row = candidate['row']
                    
                    # Check daily investment limit
                    if daily_investment + candidate['estimated_cost'] > self.config.MAX_DAILY_INVESTMENT:
                        # Log missed opportunity - Daily investment limit exceeded
                        self._log_missed_opportunity(
                            row=candidate['row'],
                            symbol=symbol,
                            reason=f"Daily investment limit exceeded (Current: ₹{daily_investment:,.2f} + Potential: ₹{candidate['estimated_cost']:,.2f} > Limit: ₹{self.config.MAX_DAILY_INVESTMENT:,.2f})",
                            available_capital=shared_capital,
                            daily_investment=daily_investment
                        )
                        logger.debug(f"❌ DAILY LIMIT: {symbol} - Would exceed ₹{self.config.MAX_DAILY_INVESTMENT:,}")
                        continue
                    
                    # Execute the buy
                    buy_result = self._execute_prioritized_buy(symbol, row, shared_capital)
                    
                    if buy_result['success']:
                        results[symbol]['transactions'].extend(buy_result['transactions'])
                        results[symbol]['positions'].extend(buy_result['positions'])
                        
                        # Update shared capital and validate
                        shared_capital -= candidate['estimated_cost']
                        daily_investment += candidate['estimated_cost']
                        
                        # Track daily buys
                        daily_buy_count += len(buy_result['transactions'])
                        daily_txn_count += len(buy_result['transactions'])
                        
                        # CRITICAL: Validate capital never goes negative
                        if shared_capital < -0.01:  # Allow small floating point errors
                            logger.error(f"🚨 CRITICAL: Shared capital went NEGATIVE after buy!")
                            logger.error(f"   Symbol: {symbol}, Amount: ₹{candidate['estimated_cost']:,.2f}")
                            logger.error(f"   Capital before: ₹{shared_capital + candidate['estimated_cost']:,.2f}")
                            logger.error(f"   Capital after: ₹{shared_capital:,.2f}")
                            # Force to zero
                            shared_capital = max(0, shared_capital)
                        
                        all_symbol_positions[symbol].extend(buy_result['positions'])
                        logger.info(f"✅ BUY EXECUTED: {symbol} @ ₹{row['close']:.2f} - Score: {candidate['score']:.2f} - Cost: ₹{candidate['estimated_cost']:,.2f} - Remaining: ₹{shared_capital:,.2f}")
                    else:
                        # Log missed opportunity - Insufficient capital
                        self._log_missed_opportunity(
                            row=candidate['row'],
                            symbol=symbol,
                            reason=f"Insufficient capital (Required: ₹{candidate['estimated_cost']:,.2f}, Available: ₹{shared_capital:,.2f})",
                            available_capital=shared_capital,
                            daily_investment=daily_investment
                        )
                        logger.debug(f"❌ INSUFFICIENT CAPITAL: {symbol} - Required: ₹{candidate['estimated_cost']:,.2f}, Available: ₹{shared_capital:,.2f}")
            
            # STEP 4: Update trailing stops for all positions
            for symbol in symbols:
                for position in all_symbol_positions[symbol]:
                    if symbol in datetime_data['symbol'].values:
                        current_price = datetime_data[datetime_data['symbol'] == symbol]['close'].iloc[0]
                        if current_price > position.get('highest_price', position['buy_price']):
                            position['highest_price'] = current_price
                            position['trailing_stop_price'] = current_price * (1 - self.config.STOP_LOSS_PERCENT / 100)
            
            # STEP 5: Capture end-of-day snapshot (at the last datetime of each trading day)
            if is_last_datetime_of_day:
                # Calculate portfolio value (sum of all open positions' current value)
                portfolio_value = 0
                for symbol in symbols:
                    for position in all_symbol_positions[symbol]:
                        # Get current price for this symbol at end of day
                        if symbol in datetime_data['symbol'].values:
                            current_price = datetime_data[datetime_data['symbol'] == symbol]['close'].iloc[0]
                            current_value = current_price * position['quantity']
                            portfolio_value += current_value
                
                # Count open positions
                total_open_positions = sum(len(positions) for positions in all_symbol_positions.values())
                unique_stocks_held = sum(1 for positions in all_symbol_positions.values() if len(positions) > 0)
                
                # Create daily snapshot
                daily_snapshot = {
                    'date': current_date,
                    'total_transactions': daily_txn_count,
                    'total_buys': daily_buy_count,
                    'total_sells': daily_sell_count,
                    'portfolio_value': portfolio_value,
                    'available_capital': shared_capital,
                    'total_value': portfolio_value + shared_capital,
                    'active_positions': unique_stocks_held,
                    'active_lots': total_open_positions
                }
                daily_snapshots.append(daily_snapshot)
                
                logger.debug(f"📊 END OF DAY: {current_date} - Portfolio: ₹{portfolio_value:,.2f}, Cash: ₹{shared_capital:,.2f}, Total: ₹{portfolio_value + shared_capital:,.2f}")
        
        # Handle remaining open positions
        for symbol in symbols:
            if all_symbol_positions[symbol]:
                last_data = self.data[self.data['symbol'] == symbol].iloc[-1]
                for position in all_symbol_positions[symbol]:
                    final_position = self._create_final_position(position, last_data, symbol)
                    results[symbol]['positions'].append(final_position)
        
        # Add daily snapshots to results
        results['daily_snapshots'] = daily_snapshots
        
        return results
    
    def _process_symbol_at_datetime(self, symbol: str, row: pd.Series, available_capital: float, 
                                   daily_investment: float, position_lots: list, action_type: str) -> Dict:
        """Process a single symbol at a specific datetime with shared capital"""
        from datetime import datetime as datetime_class, time as datetime_time
        
        transactions = []
        positions = []
        updated_capital = available_capital
        updated_daily_investment = daily_investment
        updated_positions = position_lots.copy()
        
        current_price = row['close']
        trade_date = row['date']
        trade_time = row.get('time', datetime_time(12, 0, 0))
        trade_datetime = pd.Timestamp.combine(trade_date, trade_time)
        
        if action_type == 'SELL':
            # Process sell signals first (releases capital)
            lots_to_sell = []
            for position in updated_positions:
                # Check trailing stop loss
                if current_price <= position['trailing_stop_price']:
                    lots_to_sell.append(position)
            
            # Execute sells
            for position in lots_to_sell:
                sell_amount = current_price * position['quantity']
                pnl = sell_amount - position['buy_amount']
                pnl_percent = (pnl / position['buy_amount']) * 100
                
                sell_transaction = {
                    'date': trade_date,
                    'timestamp': trade_datetime,
                    'symbol': symbol,
                    'action': 'SELL',
                    'price': current_price,
                    'quantity': position['quantity'],
                    'amount': sell_amount,
                    'avg_price': position['buy_price'],
                    'reason': f"Trailing Stop Loss: {((position['buy_price'] - current_price) / position['buy_price'] * 100):.2f}% drop from high ₹{position['highest_price']:.2f}",
                    'realized_pnl': pnl,
                    'realized_pnl_percent': pnl_percent,
                    'holding_days': (trade_date - position['buy_date']).days
                }
                
                transactions.append(sell_transaction)
                updated_capital += sell_amount
                updated_positions.remove(position)
                
                # Create closed position record
                closed_position = {
                    'symbol': symbol,
                    'entry_date': position['buy_date'],
                    'exit_date': trade_date,
                    'entry_price': position['buy_price'],
                    'exit_price': current_price,
                    'quantity': position['quantity'],
                    'invested_amount': position['buy_amount'],
                    'return_amount': sell_amount,
                    'realized_pnl': pnl,
                    'realized_pnl_percent': pnl_percent,
                    'holding_days': (trade_date - position['buy_date']).days,
                    'status': 'CLOSED'
                }
                positions.append(closed_position)
        
        elif action_type == 'BUY':
            # Check buy signals with capital validation
            buy_signal, buy_reason = self._check_buy_signals(row, symbol)
            
            if buy_signal:
                quantity = self._calculate_quantity(current_price)
                buy_amount = current_price * quantity
                
                # CRITICAL: Check shared capital availability
                can_afford = updated_capital >= buy_amount
                daily_limit_ok = (updated_daily_investment + buy_amount) <= 60000
                max_lots_ok = len(updated_positions) < self.config.MAX_LOTS_PER_STOCK
                
                if can_afford and daily_limit_ok and max_lots_ok:
                    # Calculate buy score for prioritization
                    buy_score = self.calculate_buy_score(current_price, row)
                    
                    # Execute buy with shared capital
                    buy_transaction = {
                        'date': trade_date,
                        'timestamp': trade_datetime,
                        'symbol': symbol,
                        'action': 'BUY',
                        'price': current_price,
                        'quantity': quantity,
                        'amount': buy_amount,
                        'reason': buy_reason,
                        'rsi': float(row.get('RSI', 0)) if pd.notna(row.get('RSI', 0)) else 0,
                        'avg_50_day': float(row.get('avg_50_day_close_daily', 0)) if pd.notna(row.get('avg_50_day_close_daily', 0)) else 0,
                        'close_3_days_ago': float(row.get('close_3_days_ago_daily', 0)) if pd.notna(row.get('close_3_days_ago_daily', 0)) else 0,
                        'score': buy_score
                    }
                    
                    transactions.append(buy_transaction)
                    updated_capital -= buy_amount
                    updated_daily_investment += buy_amount
                    
                    # Add position - use appropriate MA column based on config
                    if self.config.MA_TYPE == "EMA":
                        ma50_at_buy = row.get('ema_50_day_close_daily', row.get('ema_50_day_close', current_price))
                    else:
                        ma50_at_buy = row.get('avg_50_day_close_daily', row.get('avg_50_day_close', current_price))
                    
                    new_position = {
                        'buy_date': trade_date,
                        'buy_timestamp': trade_datetime,
                        'buy_price': current_price,
                        'quantity': quantity,
                        'buy_amount': buy_amount,
                        'highest_price': current_price,
                        'trailing_stop_price': current_price * (1 - self.config.STOP_LOSS_PERCENT / 100),
                        'avg_50_day_at_buy': ma50_at_buy,
                        'close_3_days_ago_at_buy': row.get('close_3_days_ago_daily', current_price),
                        'rsi_at_buy': row.get('RSI_daily', 50)
                    }
                    updated_positions.append(new_position)
        
        # Update trailing stops for all positions
        for position in updated_positions:
            if current_price > position['highest_price']:
                position['highest_price'] = current_price
                position['trailing_stop_price'] = current_price * (1 - self.config.STOP_LOSS_PERCENT / 100)
        
        return {
            'transactions': transactions,
            'positions': positions,
            'updated_capital': updated_capital,
            'updated_daily_investment': updated_daily_investment,
            'updated_positions': updated_positions
        }
    
    def _create_final_position(self, position: dict, last_data: pd.Series, symbol: str) -> dict:
        """Create final position record for remaining open positions"""
        current_price = last_data['close']
        unrealized_pnl = (current_price - position['buy_price']) * position['quantity']
        unrealized_pnl_percent = (unrealized_pnl / position['buy_amount']) * 100
        holding_days = (last_data['date'] - position['buy_date']).days
        
        return {
            'symbol': symbol,
            'entry_date': position['buy_date'],
            'exit_date': None,
            'entry_price': position['buy_price'],
            'exit_price': None,
            'current_price': current_price,
            'quantity': position['quantity'],
            'invested_amount': position['buy_amount'],
            'current_value': current_price * position['quantity'],
            'unrealized_pnl': unrealized_pnl,
            'unrealized_pnl_percent': unrealized_pnl_percent,
            'holding_days': holding_days,
            'status': 'OPEN'
        }
    
    def _check_buy_signals(self, row: pd.Series, symbol: str) -> tuple:
        """Check if buy signals are met for the current row"""
        try:
            current_price = row['close']
            rsi = row.get('RSI_daily', 50)
            # Use appropriate MA column based on config
            if self.config.MA_TYPE == "EMA":
                ma50 = row.get('ema_50_day_close_daily', row.get('ema_50_day_close', current_price))
                ma_label = "EMA50"
            else:
                ma50 = row.get('avg_50_day_close_daily', row.get('avg_50_day_close', current_price))
                ma_label = "MA50"
            close_3_ago = row.get('close_3_days_ago_daily', current_price)
            
            # Original buy logic: RSI in range, price within tolerance of MA50, price > 3-days ago, MA50 slope positive
            rsi_in_range = self.config.RSI_MIN < rsi < self.config.RSI_MAX
            price_near_ma50 = abs(current_price - ma50) / ma50 <= (self.config.PRICE_TOLERANCE_PERCENT / 100)
            price_above_3ago = current_price > close_3_ago
            ma50_slope_positive = ma50 > close_3_ago  # Simplified slope check
            
            buy_signal = rsi_in_range and price_near_ma50 and price_above_3ago and ma50_slope_positive
            
            if buy_signal:
                buy_reason = (f"INTRADAY BUY - Price {current_price:.2f} within {self.config.PRICE_TOLERANCE_PERCENT}% of {ma_label} {ma50:.2f}, "
                             f"> 3-periods ago {close_3_ago:.2f}, {ma_label} slope positive, RSI {rsi:.1f} in range ({self.config.RSI_MIN}-{self.config.RSI_MAX}) "
                             f"(using daily indicators)")
                return True, buy_reason
            
            return False, ""
            
        except Exception as e:
            logger.debug(f"Error checking buy signals for {symbol}: {e}")
            return False, ""
    
    def _calculate_quantity(self, price: float, available_capital: float = None) -> int:
        """
        Calculate quantity to buy based on price, targeting ~20k investment
        If available_capital is provided and less than 20k, buy what's affordable
        """
        target_amount = 20000
        
        # If available capital is limited, adjust target amount
        if available_capital is not None and available_capital < target_amount:
            if available_capital < price:
                # Can't even afford 1 share
                return 0
            # Buy what we can afford
            quantity = max(1, int(available_capital / price))
            return quantity
        
        # Standard calculation: target 20k investment
        quantity = max(1, int(target_amount / price))
        return quantity
    
    def calculate_buy_score(self, current_price: float, daily_indicators: pd.Series) -> float:
        """
        Calculate a score for buy priority based on technical indicators
        
        Score components (100% total):
        - 50% weightage: % difference between current price and 50-day average (higher difference = higher score)
        - 50% weightage: % difference between current price and 3-day ago price (higher difference = higher score)
        
        Returns:
            float: Combined score for buy prioritization (higher is better)
        """
        try:
            # Use appropriate MA column based on config
            if self.config.MA_TYPE == "EMA":
                avg_50_day = daily_indicators.get('ema_50_day_close') or daily_indicators.get('ema_50_day_close_daily')
            else:
                avg_50_day = daily_indicators.get('avg_50_day_close') or daily_indicators.get('avg_50_day_close_daily')
            
            close_3_days_ago = daily_indicators.get('close_3_days_ago') or daily_indicators.get('close_3_days_ago_daily')
            
            if pd.isna(avg_50_day) or pd.isna(close_3_days_ago) or avg_50_day <= 0 or close_3_days_ago <= 0:
                return 0.0
            
            # Calculate % difference from 50-day average (50% weightage)
            # Higher price vs 50-day average = higher score (upward momentum from MA50)
            price_vs_50day_percent = ((current_price - avg_50_day) / avg_50_day) * 100
            
            # Calculate % difference from 3-day ago price (50% weightage)  
            # Higher price vs 3-day ago = higher score (recent momentum)
            price_vs_3day_percent = ((current_price - close_3_days_ago) / close_3_days_ago) * 100
            
            # Combined score with 50% weightage each
            # Only positive differences contribute to score (we want upward momentum)
            score_50day = max(0, price_vs_50day_percent) * 0.5
            score_3day = max(0, price_vs_3day_percent) * 0.5
            
            total_score = score_50day + score_3day
            
            return total_score
            
        except Exception as e:
            logger.debug(f"Error calculating buy score: {e}")
            return 0.0
    
    def get_dynamic_max_lots_per_stock(self, available_capital: float = 0, all_positions: dict = None) -> int:
        """
        Calculate dynamic maximum lots per stock based on total portfolio value.
        Returns 10 if total value >= 500,000, otherwise returns 5.
        """
        try:
            # Calculate total portfolio value (available capital + invested amount)
            total_value = available_capital
            
            # Add value of all open positions
            if all_positions:
                for symbol_positions in all_positions.values():
                    for position in symbol_positions:
                        if isinstance(position, dict):
                            total_value += position.get('buy_price', 0) * position.get('quantity', 0)
                        else:
                            # Handle position objects
                            total_value += getattr(position, 'buy_price', 0) * getattr(position, 'quantity', 0)
            
            if total_value >= self.config.PORTFOLIO_THRESHOLD_FOR_MAX_LOTS:
                return 10
            else:
                return self.config.MAX_LOTS_PER_STOCK
                
        except Exception as e:
            logger.debug(f"Error calculating dynamic max lots: {e}")
            return self.config.MAX_LOTS_PER_STOCK
    
    def _log_missed_opportunity(self, row: pd.Series, symbol: str, reason: str, 
                              available_capital: float = 0, daily_investment: float = 0) -> None:
        """Log a missed trading opportunity with detailed information"""
        from datetime import time as datetime_time
        
        try:
            current_price = row['close']
            quantity = self._calculate_quantity(current_price)
            transaction_amount = current_price * quantity
            trade_date = row['date']
            trade_time = row.get('time', datetime_time(12, 0, 0))
            trade_datetime = pd.Timestamp.combine(trade_date, trade_time)
            
            # Get technical indicators
            avg_50_day = row.get('avg_50_day_close', row.get('avg_50_day_close_daily', 0))
            close_3_days_ago = row.get('close_3_days_ago', row.get('close_3_days_ago_daily', 0))
            
            missed_opportunity = {
                'date': trade_date,
                'timestamp': trade_datetime,
                'symbol': symbol,
                'action': 'BUY_MISSED',
                'price': current_price,
                'quantity': quantity,
                'potential_amount': transaction_amount,
                'reason': reason,
                'avg_50_day_close': avg_50_day,
                'close_3_days_ago': close_3_days_ago,
                'available_capital': available_capital,
                'daily_investment_so_far': daily_investment
            }
            
            self.missed_opportunities.append(missed_opportunity)
            logger.debug(f"Missed opportunity logged for {symbol}: {reason}")
            
        except Exception as e:
            logger.debug(f"Error logging missed opportunity for {symbol}: {e}")
    
    def _prioritize_buy_candidates(self, buy_candidates: List[Dict], available_capital: float) -> List[Dict]:
        """
        Prioritize buy candidates based on their scores when capital is limited
        
        Args:
            buy_candidates: List of buy candidate dictionaries with 'symbol', 'price', 'score', etc.
            available_capital: Available capital for buying
            
        Returns:
            List of prioritized buy candidates that fit within available capital
        """
        if not buy_candidates:
            return []
        
        # Sort by score in descending order (highest score first)
        prioritized_candidates = sorted(buy_candidates, key=lambda x: x.get('score', 0), reverse=True)
        
        # Select candidates that fit within available capital
        selected_candidates = []
        remaining_capital = available_capital
        
        for candidate in prioritized_candidates:
            estimated_cost = candidate['price'] * self._calculate_quantity(candidate['price'])
            
            if remaining_capital >= estimated_cost:
                selected_candidates.append(candidate)
                remaining_capital -= estimated_cost
                logger.info(f"✅ SELECTED: {candidate['symbol']} (Score: {candidate.get('score', 0):.2f}) - Est. Cost: ₹{estimated_cost:,.2f}")
            else:
                logger.info(f"❌ SKIPPED: {candidate['symbol']} (Score: {candidate.get('score', 0):.2f}) - Insufficient Capital (Need: ₹{estimated_cost:,.2f}, Have: ₹{remaining_capital:,.2f})")
        
        logger.info(f"📊 BUY PRIORITIZATION: Selected {len(selected_candidates)}/{len(buy_candidates)} candidates based on scores")
        
        return selected_candidates
    
    def _process_symbol_sells(self, symbol: str, row: pd.Series, position_lots: list) -> dict:
        """Process sell signals for a single symbol at current datetime"""
        transactions = []
        positions = []
        updated_positions = position_lots.copy()
        
        current_price = row['close']
        trade_date = row['date']
        
        # Check each position for sell signals
        lots_to_sell = []
        current_rsi = row.get('RSI_daily', row.get('RSI', 50.0))
        
        for i, position in enumerate(updated_positions):
            # Update trailing stop
            if current_price > position.get('highest_price', position['buy_price']):
                position['highest_price'] = current_price
                position['trailing_stop_price'] = current_price * (1 - self.config.STOP_LOSS_PERCENT / 100)
            
            # Check sell conditions
            should_sell, sell_reason = check_sell_signal_original(position, current_price)
            if should_sell:
                # Store sell reason and RSI for transaction logging
                position['sell_reason'] = sell_reason
                position['sell_rsi'] = current_rsi
                lots_to_sell.append((i, position, sell_reason))
        
        # Execute sells (reverse order to maintain indices)
        for i, position, sell_reason in reversed(lots_to_sell):
            sell_result = self._execute_sell_with_global_capital(position, current_price, trade_date, symbol)
            transactions.extend(sell_result['transactions'])
            positions.extend(sell_result['positions'])
            updated_positions.pop(i)  # Remove sold position
        
        return {
            'transactions': transactions,
            'positions': positions,
            'updated_positions': updated_positions
        }
    
    def _execute_prioritized_buy(self, symbol: str, row: pd.Series, available_capital: float) -> dict:
        """Execute a prioritized buy order with strict capital validation and partial buys support"""
        current_price = row['close']
        
        # CRITICAL: Prevent negative capital with strict validation
        if available_capital < 0:
            logger.error(f"🚨 CRITICAL: Available capital is already negative: ₹{available_capital:,.2f}")
            return {'success': False, 'transactions': [], 'positions': []}
        
        # Calculate quantity based on available capital (supports partial buys)
        quantity = self._calculate_quantity(current_price, available_capital)
        
        if quantity == 0:
            logger.debug(f"⚠️ Cannot afford even 1 share of {symbol} at ₹{current_price:.2f} with available capital ₹{available_capital:,.2f}")
            return {'success': False, 'transactions': [], 'positions': []}
        
        buy_amount = current_price * quantity
        
        # Final capital check - ensure sufficient funds
        if available_capital < buy_amount:
            logger.debug(f"⚠️ Insufficient capital: {symbol} requires ₹{buy_amount:,.2f} but only ₹{available_capital:,.2f} available")
            return {'success': False, 'transactions': [], 'positions': []}
        
        # Log partial buy if applicable
        if available_capital < 20000:
            logger.info(f"📊 PARTIAL BUY: {symbol} - buying {quantity} shares for ₹{buy_amount:,.2f} (available capital: ₹{available_capital:,.2f})")
        
        # Execute the buy
        return self._execute_buy_with_global_capital(row, current_price, row['date'], symbol, quantity=quantity)

    def _process_symbol_vectorbt(self, symbol: str) -> Dict:
        """Process individual symbol using EXACT original trading logic"""
        try:
            # Get symbol data
            symbol_data = self.data[self.data['symbol'] == symbol].copy()
            if symbol_data.empty:
                return {'symbol': symbol, 'transactions': [], 'positions': []}
            
            symbol_data = symbol_data.sort_values('date').reset_index(drop=True)
            transactions = []
            positions = []
            
            # Initialize portfolio tracking (following original simulator logic)
            position_lots = []  # FIFO queue of open positions
            available_capital = self.config.SEED_AMOUNT  # Use full seed amount (matches original simulator)
            daily_investment = 0
            current_date = None
            
            # Simulate 15-minute interval trading using adapted original logic
            for idx, row in symbol_data.iterrows():
                current_price = row['close']
                trade_date = row['date']
                trade_time = row['time'] if 'time' in row else datetime_time(12, 0, 0)
                trade_datetime = row['datetime'] if 'datetime' in row else pd.Timestamp.combine(trade_date, trade_time)
                
                # Reset daily investment counter on new day
                if current_date != trade_date:
                    daily_investment = 0
                    current_date = trade_date
                
                # Update trailing stop loss for all positions before checking sells
                for position in position_lots:
                    update_trailing_stop_loss(position, current_price)
                
                # Check for sell signals with proper FIFO constraints
                lots_to_sell = check_individual_lot_sell_signals(position_lots, current_price)
                positions_to_close = []
                
                # Process lots that meet FIFO constraints
                for position, sell_reason in lots_to_sell:
                    # Find position index for removal
                    pos_idx = next(i for i, p in enumerate(position_lots) if p is position)
                    
                    # Calculate sell transaction details
                    sell_amount = current_price * position['quantity']
                    pnl = sell_amount - position['buy_amount']
                    pnl_percent = (pnl / position['buy_amount']) * 100
                    holding_days = (trade_date - position['buy_date']).days
                    
                    # Create sell transaction (with actual 15-minute timestamp)
                    sell_transaction = {
                        'date': trade_date,
                        'timestamp': trade_datetime,
                        'symbol': symbol,
                        'action': 'SELL',
                        'price': current_price,
                        'quantity': position['quantity'],
                        'amount': sell_amount,
                        'reason': sell_reason,
                        'buy_price': position['buy_price'],
                        'buy_date': position['buy_date'],
                        'buy_timestamp': position.get('buy_timestamp'),
                        'buy_amount': position['buy_amount'],
                        'pnl': pnl,
                        'pnl_percent': pnl_percent,
                        'holding_days': holding_days,
                        'avg_50_day_at_buy': position.get('avg_50_day_at_buy', position['buy_price']),
                        'close_3_days_ago_at_buy': position.get('close_3_days_ago_at_buy', position['buy_price']),
                        'rsi_at_buy': position.get('rsi_at_buy', 50),
                        'avg_50_day_at_sell': row.get('avg_50_day_close') or row.get('avg_50_day_close_daily', current_price),
                        'close_3_days_ago_at_sell': row.get('close_3_days_ago') or row.get('close_3_days_ago_daily', current_price),
                        'rsi_at_sell': row.get('RSI_daily') or row.get('RSI', 50),
                        # Trailing stop loss tracking
                        'highest_price': position.get('highest_price', position['buy_price']),
                        'trailing_stop_price': position.get('trailing_stop_price', position['buy_price'] * (1 - self.config.STOP_LOSS_PERCENT / 100))
                    }
                    transactions.append(sell_transaction)
                    
                    # Log transaction activity
                    try:
                        self.log_transaction_activity(sell_transaction)
                    except Exception as e:
                        logger.debug(f"Transaction logging failed: {e}")
                    
                    # Add closed position record
                    closed_position = {
                        'symbol': symbol,
                        'entry_date': position['buy_date'],
                        'exit_date': trade_date,
                        'entry_price': position['buy_price'],
                        'exit_price': current_price,
                        'quantity': position['quantity'],
                        'pnl': pnl,
                        'pnl_percent': pnl_percent,
                        'holding_days': holding_days,
                        'status': 'CLOSED'
                    }
                    positions.append(closed_position)
                    
                    # Update available capital
                    prev_capital = available_capital
                    available_capital += sell_amount
                    logger.debug(f"💰 CAPITAL UPDATE (SELL): ₹{prev_capital:,.2f} + ₹{sell_amount:,.2f} = ₹{available_capital:,.2f}")
                    
                    # Mark position for removal
                    positions_to_close.append(pos_idx)
                
                # Remove closed positions (in reverse order to maintain indices)
                for pos_idx in reversed(positions_to_close):
                    del position_lots[pos_idx]
                
                # Check for buy signals (using intraday-adapted logic)
                should_buy, buy_reason = check_buy_signal_intraday(current_price, row, symbol_data, idx, trade_time)
                
                # Execute buy/sell logic based on signals
                
                if should_buy:
                    # Calculate quantity using original logic
                    quantity = calculate_quantity_original(current_price)
                    buy_amount = current_price * quantity
                    
                    # Check capital and daily limits with enhanced validation
                    can_afford = available_capital >= buy_amount
                    daily_limit_ok = (daily_investment + buy_amount) <= 60000  # MAX_DAILY_INVESTMENT
                    max_lots_ok = len(position_lots) < self.config.MAX_LOTS_PER_STOCK
                    
                    # Enhanced capital validation - prevent negative available capital
                    if available_capital < buy_amount:
                        logger.debug(f"❌ TRADE REJECTED - Insufficient Capital: {symbol} @ {trade_datetime}")
                        logger.debug(f"   Required: ₹{buy_amount:,.2f}, Available: ₹{available_capital:,.2f}")
                        continue  # Skip this trade
                    
                    if not daily_limit_ok:
                        logger.debug(f"❌ TRADE REJECTED - Daily Limit: {symbol} @ {trade_datetime}")
                        logger.debug(f"   Daily Investment: ₹{daily_investment:,.2f} + ₹{buy_amount:,.2f} > ₹60,000")
                        continue  # Skip this trade
                        
                    if not max_lots_ok:
                        logger.debug(f"❌ TRADE REJECTED - Max Lots: {symbol} @ {trade_datetime}")
                        logger.debug(f"   Current Lots: {len(position_lots)} >= 5")
                        continue  # Skip this trade
                    
                    # All capital and limits check passed - execute buy transaction
                    if can_afford and daily_limit_ok and max_lots_ok:
                        # Calculate buy score for prioritization
                        buy_score = self.calculate_buy_score(current_price, row)
                        
                        # Execute buy transaction (with actual 15-minute timestamp)
                        buy_transaction = {
                            'date': trade_date,
                            'timestamp': trade_datetime,
                            'symbol': symbol,
                            'action': 'BUY',
                            'price': current_price,
                            'quantity': quantity,
                            'amount': buy_amount,
                            'reason': buy_reason,
                            'rsi': float(row.get('RSI', 0)) if pd.notna(row.get('RSI', 0)) else 0,
                            'avg_50_day': float(row.get('avg_50_day_close') or row.get('avg_50_day_close_daily', 0)) if pd.notna(row.get('avg_50_day_close') or row.get('avg_50_day_close_daily', 0)) else 0,
                            'close_3_days_ago': float(row.get('close_3_days_ago') or row.get('close_3_days_ago_daily', 0)) if pd.notna(row.get('close_3_days_ago') or row.get('close_3_days_ago_daily', 0)) else 0,
                            'score': buy_score
                        }
                        transactions.append(buy_transaction)
                        
                        # Log transaction activity
                        try:
                            self.log_transaction_activity(buy_transaction)
                        except Exception as e:
                            logger.debug(f"Transaction logging failed: {e}")
                        
                        # Add to position lots (FIFO) with trailing stop loss tracking
                        new_position = {
                            'buy_date': trade_date,
                            'buy_timestamp': trade_datetime,
                            'buy_price': current_price,
                            'quantity': quantity,
                            'buy_amount': buy_amount,
                            'highest_price': current_price,  # Track highest price achieved
                            'trailing_stop_price': current_price * (1 - self.config.STOP_LOSS_PERCENT / 100),  # Initial trailing stop (STOP_LOSS_PERCENT below buy price)
                            'avg_50_day_at_buy': row.get('avg_50_day_close') or row.get('avg_50_day_close_daily', current_price),
                            'close_3_days_ago_at_buy': row.get('close_3_days_ago') or row.get('close_3_days_ago_daily', current_price),
                            'rsi_at_buy': row.get('RSI_daily') or row.get('RSI', 50)
                        }
                        position_lots.append(new_position)
                        
                        # Update tracking with additional safety check
                        if available_capital >= buy_amount:
                            prev_capital = available_capital
                            available_capital -= buy_amount
                            daily_investment += buy_amount
                            logger.debug(f"💰 CAPITAL UPDATE (BUY): ₹{prev_capital:,.2f} - ₹{buy_amount:,.2f} = ₹{available_capital:,.2f}")
                        else:
                            logger.error(f"🚨 CRITICAL ERROR: Attempting to deduct ₹{buy_amount:,.2f} from ₹{available_capital:,.2f}")
                            logger.error(f"   This should never happen - trade validation failed!")
                            # Don't deduct capital and remove the transaction
                            transactions.pop()  # Remove the last added transaction
                            position_lots.pop()  # Remove the last added position
            
            # Handle any remaining open positions
            for position in position_lots:
                last_row = symbol_data.iloc[-1]
                current_price = last_row['close']
                unrealized_pnl = (current_price - position['buy_price']) * position['quantity']
                unrealized_pnl_percent = (unrealized_pnl / position['buy_amount']) * 100
                holding_days = (last_row['date'] - position['buy_date']).days
                
                open_position = {
                    'symbol': symbol,
                    'entry_date': position['buy_date'],
                    'exit_date': None,
                    'entry_price': position['buy_price'],
                    'exit_price': None,
                    'current_price': current_price,
                    'quantity': position['quantity'],
                    'pnl': unrealized_pnl,
                    'pnl_percent': unrealized_pnl_percent,
                    'holding_days': holding_days,
                    'status': 'OPEN'
                }
                positions.append(open_position)
            
            # Calculate summary stats
            buy_transactions = [t for t in transactions if t['action'] == 'BUY']
            sell_transactions = [t for t in transactions if t['action'] == 'SELL']
            winning_trades = [t for t in sell_transactions if t.get('pnl', 0) > 0]
            
            total_trades = len(sell_transactions)
            win_rate = (len(winning_trades) / total_trades * 100) if total_trades > 0 else 0
            total_return = sum(t.get('pnl', 0) for t in sell_transactions)
            
            return {
                'symbol': symbol,
                'total_return': total_return,
                'total_trades': total_trades,
                'win_rate': win_rate,
                'sharpe_ratio': 0,  # Not calculated in this simple version
                'max_drawdown': 0,  # Not calculated in this simple version
                'final_value': available_capital,
                'start_value': self.config.SEED_AMOUNT / len(self.data['symbol'].unique()),
                'num_signals': len(buy_transactions),
                'num_sell_signals': len(sell_transactions),
                'avg_score': 0,
                'transactions': transactions,
                'positions': positions
            }
            
        except Exception as e:
            logger.warning(f"Error processing symbol {symbol}: {e}")
            return {
                'symbol': symbol,
                'total_return': 0,
                'total_trades': 0,
                'win_rate': 0,
                'sharpe_ratio': 0,
                'max_drawdown': 0,
                'final_value': 0,
                'start_value': 0,
                'num_signals': 0,
                'avg_score': 0
            }
            return {}
    
    def _calculate_position_sizes(self, prices: np.ndarray) -> np.ndarray:
        """Calculate dynamic position sizes based on price and limits (original logic)"""
        # This method is no longer used in the new implementation
        # Kept for compatibility
        quantities = np.floor(20000 / prices)  # MAX_SINGLE_TRANSACTION = 20000
        quantities = np.maximum(1, quantities)  # Ensure at least 1 share
        return quantities
    
    def _generate_comprehensive_results(self, portfolio_results: Dict) -> Dict:
        """Generate comprehensive simulation results with detailed transaction logs"""
        logger.info("Generating comprehensive results...")
        
        # OPTIMIZATION 1: Pre-index market data for fast price lookups
        # This runs ONCE instead of 50,000+ times inside the loop
        price_lookup = {}
        if hasattr(self, 'data') and self.data is not None and not self.data.empty:
            logger.info("Building price lookup index for unrealized P&L calculation...")
            price_index_start = time.time()
            
            # Create a multi-level dictionary: {symbol: {date: price}}
            for symbol in self.data['symbol'].unique():
                symbol_data = self.data[self.data['symbol'] == symbol]
                # Group by date and take the last close price of each day
                price_lookup[symbol] = symbol_data.groupby('date')['close'].last().to_dict()
            
            price_index_time = time.time() - price_index_start
            logger.info(f"Price lookup index built for {len(price_lookup)} symbols in {price_index_time:.2f}s")
        
        # Store for use in _generate_daily_summaries_from_transactions
        self._price_lookup_cache = price_lookup
        
        # Combine all portfolio results
        all_transactions = []
        all_positions = []
        daily_summaries = []
        
        total_trades = 0
        total_return = 0
        winning_symbols = 0
        total_final_value = 0
        all_sharpe_ratios = []
        all_max_drawdowns = []
        
        # Aggregate all transactions and positions
        daily_snapshots = []
        for symbol, result in portfolio_results.items():
            # Check if this is the daily_snapshots key
            if symbol == 'daily_snapshots':
                if isinstance(result, list):
                    daily_snapshots = result
                continue
            
            if not result or not isinstance(result, dict) or 'symbol' not in result:
                continue
            
            # Extract transactions and positions
            symbol_transactions = result.get('transactions', [])
            symbol_positions = result.get('positions', [])
            
            all_transactions.extend(symbol_transactions)
            all_positions.extend(symbol_positions)
            
            # Extract metrics from result for aggregation
            symbol_return = result.get('total_return', 0)
            symbol_trades = result.get('total_trades', 0)
            symbol_sharpe = result.get('sharpe_ratio', 0)
            symbol_drawdown = result.get('max_drawdown', 0)
            final_value = result.get('final_value', 0)
            
            # Accumulate totals
            total_trades += symbol_trades
            total_return += symbol_return
            total_final_value += final_value
            
            if symbol_return > 0:
                winning_symbols += 1
            
            if symbol_sharpe != 0:
                all_sharpe_ratios.append(symbol_sharpe)
            
            if symbol_drawdown != 0:
                all_max_drawdowns.append(abs(symbol_drawdown))
        
        # OPTIMIZATION 2: Use pandas for faster sorting and filtering
        if all_transactions:
            logger.info("Processing transaction statistics...")
            transactions_df = pd.DataFrame(all_transactions)
            
            # Debug: Check available columns
            logger.info(f"Transaction columns: {transactions_df.columns.tolist()}")
            
            # Sort once using pandas (much faster than Python sort)
            # Use 'date' if 'timestamp' is not available
            sort_column = 'timestamp' if 'timestamp' in transactions_df.columns else 'date'
            transactions_df = transactions_df.sort_values(sort_column)
            all_transactions = transactions_df.to_dict('records')
            
            # Single-pass filtering using pandas (vectorized operations)
            buy_transactions = transactions_df[transactions_df['action'] == 'BUY'].to_dict('records')
            sell_transactions = transactions_df[transactions_df['action'] == 'SELL'].to_dict('records')
            
            # Filter profitable and losing trades
            sell_df = transactions_df[transactions_df['action'] == 'SELL'].copy()
            sell_df['pnl'] = sell_df['pnl'].fillna(0)  # Handle NaN values
            profitable_trades = sell_df[sell_df['pnl'] > 0].to_dict('records')
            losing_trades = sell_df[sell_df['pnl'] < 0].to_dict('records')
            
            # Calculate statistics using pandas (vectorized - much faster)
            total_invested = transactions_df[transactions_df['action'] == 'BUY']['amount'].sum()
            total_sold = transactions_df[transactions_df['action'] == 'SELL']['amount'].sum()
            total_pnl = sell_df['pnl'].sum()
        else:
            buy_transactions = []
            sell_transactions = []
            profitable_trades = []
            losing_trades = []
            total_invested = 0
            total_sold = 0
            total_pnl = 0
        
        # Use daily snapshots captured during simulation (simple and accurate!)
        if daily_snapshots:
            logger.info(f"Using {len(daily_snapshots)} daily snapshots for summary")
            # Add cumulative metrics to daily snapshots
            cumulative_invested = 0
            cumulative_sold = 0
            cumulative_realized_pnl = 0
            
            for snapshot in daily_snapshots:
                # Calculate cumulative amounts up to this date
                date_transactions = [t for t in all_transactions if t['date'] == snapshot['date']]
                daily_invested = sum(t['amount'] for t in date_transactions if t['action'] == 'BUY')
                daily_sold = sum(t['amount'] for t in date_transactions if t['action'] == 'SELL')
                daily_realized_pnl = sum(t.get('pnl', 0) for t in date_transactions if t['action'] == 'SELL')
                
                cumulative_invested += daily_invested
                cumulative_sold += daily_sold
                cumulative_realized_pnl += daily_realized_pnl
                
                # Enhance snapshot with cumulative data
                snapshot['total_invested'] = cumulative_invested
                snapshot['total_sold'] = cumulative_sold
                snapshot['realized_pnl'] = cumulative_realized_pnl
                snapshot['total_pnl'] = cumulative_realized_pnl  # Can add unrealized later if needed
                
                # Calculate percentages
                if snapshot['total_value'] > 0:
                    snapshot['available_capital_percent'] = (snapshot['available_capital'] / snapshot['total_value']) * 100
                    snapshot['portfolio_value_percent'] = (snapshot['portfolio_value'] / snapshot['total_value']) * 100
                else:
                    snapshot['available_capital_percent'] = 0
                    snapshot['portfolio_value_percent'] = 0
                
                if self.config.SEED_AMOUNT > 0:
                    snapshot['total_value_percent'] = ((snapshot['total_value'] - self.config.SEED_AMOUNT) / self.config.SEED_AMOUNT) * 100
                    snapshot['total_pnl_percent'] = (snapshot['total_pnl'] / self.config.SEED_AMOUNT) * 100
                else:
                    snapshot['total_value_percent'] = 0
                    snapshot['total_pnl_percent'] = 0
            
            daily_summaries = daily_snapshots
        else:
            logger.warning("No daily snapshots available")
            daily_summaries = []
        
        # Calculate comprehensive performance metrics
        num_symbols = len([r for r in portfolio_results.values() if r])
        avg_return = total_return / num_symbols if num_symbols > 0 else 0
        symbol_win_rate = (winning_symbols / num_symbols * 100) if num_symbols > 0 else 0
        avg_sharpe = sum(all_sharpe_ratios) / len(all_sharpe_ratios) if all_sharpe_ratios else 0
        avg_max_drawdown = sum(all_max_drawdowns) / len(all_max_drawdowns) if all_max_drawdowns else 0
        
        # Calculate win percentage (% of sell transactions that were profitable)
        win_percentage = (len(profitable_trades) / len(sell_transactions) * 100) if len(sell_transactions) > 0 else 0
        
        # Calculate final portfolio statistics
        open_positions = [p for p in all_positions if p.get('status') == 'OPEN']
        closed_positions = [p for p in all_positions if p.get('status') == 'CLOSED']
        
        # Calculate final portfolio value and total value
        current_portfolio_value = sum(p.get('current_value', 0) for p in open_positions)
        available_capital = self.config.SEED_AMOUNT - total_invested + total_sold
        final_total_value = current_portfolio_value + available_capital
        unrealized_pnl = sum(p.get('unrealized_pnl', 0) for p in open_positions)
        total_pnl_with_unrealized = total_pnl + unrealized_pnl
        
        # Log comprehensive summary
        logger.info("="*80)
        logger.info("SIMULATION COMPLETED - COMPREHENSIVE SUMMARY")
        logger.info("="*80)
        logger.info(f"📊 TRADING ACTIVITY:")
        logger.info(f"   • Total Transactions: {len(all_transactions):,}")
        logger.info(f"   • Buy Orders: {len(buy_transactions):,}")
        logger.info(f"   • Sell Orders: {len(sell_transactions):,}")
        logger.info(f"   • Completed Trades: {len(closed_positions):,}")
        logger.info(f"   • Open Positions: {len(open_positions):,}")
        
        logger.info(f"💰 FINANCIAL PERFORMANCE:")
        logger.info(f"   • Total Invested: ₹{total_invested:,.2f}")
        logger.info(f"   • Total Sold: ₹{total_sold:,.2f}")
        logger.info(f"   • Realized P&L: ₹{total_pnl:,.2f}")
        logger.info(f"   • Unrealized P&L: ₹{unrealized_pnl:,.2f}")
        logger.info(f"   • Total P&L (Realized + Unrealized): ₹{total_pnl_with_unrealized:,.2f}")
        logger.info(f"   • Current Portfolio Value: ₹{current_portfolio_value:,.2f}")
        logger.info(f"   • Available Capital: ₹{available_capital:,.2f}")
        logger.info(f"   • Total Value (Portfolio + Cash): ₹{final_total_value:,.2f}")
        logger.info(f"   • Overall Return: {((final_total_value - self.config.SEED_AMOUNT) / self.config.SEED_AMOUNT * 100):.2f}%")
        logger.info(f"   • Win Rate: {win_percentage:.1f}% ({len(profitable_trades)}/{len(sell_transactions)} trades)" if sell_transactions else "   • Win Rate: N/A")
        logger.info(f"   • Avg Profit per Win: ₹{sum(t.get('pnl', 0) for t in profitable_trades)/len(profitable_trades):.2f}" if profitable_trades else "   • Avg Profit per Win: N/A")
        logger.info(f"   • Avg Loss per Loss: ₹{sum(t.get('pnl', 0) for t in losing_trades)/len(losing_trades):.2f}" if losing_trades else "   • Avg Loss per Loss: N/A")
        
        logger.info(f"📈 PORTFOLIO METRICS:")
        logger.info(f"   • Symbols Traded: {num_symbols}")
        logger.info(f"   • Winning Symbols: {winning_symbols} ({symbol_win_rate:.1f}%)")
        logger.info(f"   • Average Return: {avg_return:.2f}%")
        logger.info(f"   • Average Sharpe Ratio: {avg_sharpe:.2f}" if avg_sharpe else "   • Average Sharpe Ratio: N/A")
        logger.info("="*80)
        
        # Store performance metrics for logging but don't include in return
        self._performance_metrics = {
            'total_trades': len(sell_transactions),  # Count actual completed trades
            'total_transactions': len(all_transactions),
            'buy_orders': len(buy_transactions),
            'sell_orders': len(sell_transactions),
            'winning_trades': len(profitable_trades),
            'losing_trades': len(losing_trades),
            'win_rate': win_percentage,
            'win_percentage': win_percentage,  # Explicit win percentage field
            'avg_profit_per_win': sum(t.get('pnl', 0) for t in profitable_trades)/len(profitable_trades) if profitable_trades else 0,
            'avg_loss_per_loss': sum(t.get('pnl', 0) for t in losing_trades)/len(losing_trades) if losing_trades else 0,
            'total_invested': total_invested,
            'total_sold': total_sold,
            'total_pnl': total_pnl,
            'unrealized_pnl': unrealized_pnl,
            'total_pnl_with_unrealized': total_pnl_with_unrealized,
            'current_portfolio_value': current_portfolio_value,
            'available_capital': available_capital,
            'final_total_value': final_total_value,
            'overall_return_percent': ((final_total_value - self.config.SEED_AMOUNT) / self.config.SEED_AMOUNT * 100) if self.config.SEED_AMOUNT > 0 else 0,
            'total_symbols': num_symbols,
            'winning_symbols': winning_symbols,
            'symbol_win_rate': symbol_win_rate,
            'average_return': avg_return,
            'average_sharpe_ratio': avg_sharpe,
            'average_max_drawdown': avg_max_drawdown,
            'open_positions': len(open_positions),
            'closed_positions': len(closed_positions)
        }
        
        self._simulation_summary = {
            'symbols_processed': num_symbols,
            'total_signals_generated': sum(r.get('num_signals', 0) for r in portfolio_results.values() if r and isinstance(r, dict)),
            'successful_symbols': len([r for r in portfolio_results.values() if r and isinstance(r, dict) and r.get('total_trades', 0) > 0]),
            'date_range': f"{self.config.START_DATE} to {self.config.END_DATE}",
            'total_trading_days': len(set(t['date'] for t in all_transactions)) if all_transactions else 0
        }
        
        # Calculate simulation duration for CAGR calculation
        simulation_days = (self.config.END_DATE - self.config.START_DATE).days
        simulation_years = simulation_days / 365.25

        return {
            'transactions': all_transactions,
            'positions': all_positions,
            'daily_summaries': daily_summaries,
            'active_portfolio': open_positions,  # Current open positions
            'processing_times': self.processing_times,
            'simulation_days': simulation_days,
            'simulation_years': simulation_years,
            'start_date': self.config.START_DATE.strftime('%d %b %Y'),
            'end_date': self.config.END_DATE.strftime('%d %b %Y')
        }
    
    def _generate_daily_summaries_from_transactions(self, transactions: List[Dict], positions: List[Dict]) -> List[Dict]:
        """
        Generate daily portfolio summaries from transaction data.
        Uses the EXACT SAME source data as COMPREHENSIVE SUMMARY - the position objects from simulation.
        
        CRITICAL: This method now uses the actual position objects with their current_value fields,
        ensuring 100% consistency with COMPREHENSIVE SUMMARY calculations.
        """
        if not transactions:
            return []
        
        daily_summaries = []
        
        # Group transactions by date
        from collections import defaultdict
        daily_transactions = defaultdict(list)
        
        for transaction in transactions:
            # Handle potential KeyError by checking if 'date' exists
            if 'date' not in transaction:
                logger.warning(f"Transaction missing 'date' key: {transaction.keys()}")
                continue
            daily_transactions[transaction['date']].append(transaction)
        
        # Group positions by their entry/exit dates to track which were open on each day
        # CRITICAL: Use the actual position objects with their current_value, NOT reconstructed positions
        positions_by_date = defaultdict(lambda: {'opened': [], 'closed': []})
        
        for pos in positions:
            if not isinstance(pos, dict):
                logger.warning(f"Skipping invalid position object: {pos}")
                continue
            
            # Handle both 'entry_date' and 'buy_date' for compatibility
            entry_date = pos.get('entry_date') or pos.get('buy_date')
            exit_date = pos.get('exit_date')
            
            if not entry_date:
                logger.warning(f"Position missing entry_date/buy_date: {pos}")
                continue
            
            # Track when position opened
            positions_by_date[entry_date]['opened'].append(pos)
            
            # Track when position closed (if applicable)
            if exit_date:
                positions_by_date[exit_date]['closed'].append(pos)
        
        # Track currently open positions (actual position objects)
        currently_open_positions = []
        
        # Track cumulative metrics (same as COMPREHENSIVE SUMMARY)
        cumulative_invested = 0  # Total amount spent on buys
        cumulative_sold = 0  # Total amount received from sells
        cumulative_realized_pnl = 0  # Total realized profit/loss from sells
        
        # Process each trading day (union of transaction dates and position change dates)
        all_dates = sorted(set(list(daily_transactions.keys()) + list(positions_by_date.keys())))
        
        for trade_date in all_dates:
            # Update currently open positions based on this date's position changes
            if trade_date in positions_by_date:
                # Add newly opened positions
                for pos in positions_by_date[trade_date]['opened']:
                    currently_open_positions.append(pos)
                
                # Remove closed positions
                for pos in positions_by_date[trade_date]['closed']:
                    # Find and remove this position from currently_open_positions
                    # Handle both entry_date and buy_date for compatibility
                    pos_entry_date = pos.get('entry_date') or pos.get('buy_date')
                    pos_symbol = pos.get('symbol')
                    
                    if not pos_symbol:
                        logger.warning(f"Position missing 'symbol' key: {pos.keys()}")
                        continue
                    
                    currently_open_positions = [
                        p for p in currently_open_positions 
                        if not (p.get('symbol') == pos_symbol and 
                               (p.get('entry_date') or p.get('buy_date')) == pos_entry_date)
                    ]
            
            # Process transactions for this date (if any)
            if trade_date in daily_transactions:
                day_transactions = daily_transactions[trade_date]
                
                # Separate buys and sells for this day
                daily_buys = [t for t in day_transactions if t['action'] == 'BUY']
                daily_sells = [t for t in day_transactions if t['action'] == 'SELL']
                
                # Calculate daily amounts (actual money flow for THIS day only)
                daily_invested = sum(t['amount'] for t in daily_buys)
                daily_sold = sum(t['amount'] for t in daily_sells)
                daily_realized_pnl = sum(t.get('pnl', 0) for t in daily_sells)
                
                # Update cumulative totals (same as COMPREHENSIVE SUMMARY)
                cumulative_invested += daily_invested
                cumulative_sold += daily_sold
                cumulative_realized_pnl += daily_realized_pnl
            else:
                # No transactions on this date
                day_transactions = []
                daily_buys = []
                daily_sells = []
                daily_invested = 0
                daily_sold = 0
                daily_realized_pnl = 0
            
            # Calculate available capital (same as COMPREHENSIVE SUMMARY)
            # Available Capital = Seed Amount - Total Invested + Total Sold
            available_capital = self.config.SEED_AMOUNT - cumulative_invested + cumulative_sold
            
            # Validate that available capital is never negative (safety check)
            if available_capital < -0.01:  # Allow small floating point errors
                logger.error(f"🚨 CRITICAL: Available capital is NEGATIVE on {trade_date}: ₹{available_capital:,.2f}")
                logger.error(f"   Seed: ₹{self.config.SEED_AMOUNT:,.2f}")
                logger.error(f"   Cumulative Invested: ₹{cumulative_invested:,.2f}")
                logger.error(f"   Cumulative Sold: ₹{cumulative_sold:,.2f}")
                logger.error(f"   Realized P&L: ₹{cumulative_realized_pnl:,.2f}")
                logger.error(f"   This indicates trades were executed beyond available capital!")
                # Force to zero to prevent further issues
                available_capital = max(0, available_capital)
            
            # CRITICAL: Calculate portfolio value using ACTUAL position objects with current_value
            # This matches EXACTLY how COMPREHENSIVE SUMMARY calculates it:
            # current_portfolio_value = sum(p.get('current_value', 0) for p in open_positions)
            # Only sum positions that are actually OPEN (have current_value field)
            portfolio_value = 0
            unrealized_pnl = 0
            
            for p in currently_open_positions:
                # Skip if this is not an open position (defensive programming)
                if p.get('status') == 'CLOSED':
                    continue
                    
                # Get current_value (OPEN positions have this)
                curr_value = p.get('current_value', 0)
                portfolio_value += curr_value
                
                # Get unrealized P&L (OPEN positions have this)
                unrealized_pnl += p.get('unrealized_pnl', 0)
            
            # Count active positions (only from OPEN positions)
            open_only = [p for p in currently_open_positions if p.get('status') != 'CLOSED']
            unique_stocks = len(set(p.get('symbol', '') for p in open_only if p.get('symbol')))
            total_lots = len(open_only)
            
            # Calculate total value (same as COMPREHENSIVE SUMMARY)
            # Total Value = Current Portfolio Value + Available Capital
            total_value = portfolio_value + available_capital
            
            # Calculate total P&L (same as COMPREHENSIVE SUMMARY)
            # Total P&L = Realized P&L + Unrealized P&L
            total_pnl = cumulative_realized_pnl + unrealized_pnl
            
            # Calculate percentage metrics (same as COMPREHENSIVE SUMMARY)
            if self.config.SEED_AMOUNT > 0:
                available_capital_percent = (available_capital / total_value * 100) if total_value > 0 else 0
                portfolio_value_percent = (portfolio_value / total_value * 100) if total_value > 0 else 0
                total_value_percent = ((total_value - self.config.SEED_AMOUNT) / self.config.SEED_AMOUNT * 100)
                realized_pnl_percent = (cumulative_realized_pnl / self.config.SEED_AMOUNT * 100)
                unrealized_pnl_percent = (unrealized_pnl / self.config.SEED_AMOUNT * 100)
                total_pnl_percent = (total_pnl / self.config.SEED_AMOUNT * 100)
            else:
                available_capital_percent = 0
                portfolio_value_percent = 0
                total_value_percent = 0
                realized_pnl_percent = 0
                unrealized_pnl_percent = 0
                total_pnl_percent = 0
            
            # Create daily summary matching COMPREHENSIVE SUMMARY format
            daily_summary = {
                'date': trade_date,
                'total_buys': len(daily_buys),
                'total_sells': len(daily_sells),
                'total_invested': cumulative_invested,
                'total_sold': cumulative_sold,
                'realized_pnl': cumulative_realized_pnl,
                'unrealized_pnl': unrealized_pnl,
                'portfolio_value': portfolio_value,
                'active_positions': unique_stocks,
                'active_lots': total_lots,
                'unique_stocks': unique_stocks,
                'missed_opportunities': 0,  # Not tracked in current implementation
                'missed_potential_investment': 0,  # Not tracked in current implementation
                'available_capital': available_capital,
                'available_capital_percent': available_capital_percent,
                'portfolio_value_percent': portfolio_value_percent,
                'total_value': total_value,
                'total_value_percent': total_value_percent,
                'total_pnl': total_pnl,
                'total_pnl_percent': total_pnl_percent,
                'realized_pnl_percent': realized_pnl_percent,
                'unrealized_pnl_percent': unrealized_pnl_percent,
                # Additional fields for backwards compatibility
                'daily_invested': daily_invested,
                'daily_sold': daily_sold,
                'daily_pnl': daily_realized_pnl,
                'total_transactions': len(day_transactions)
            }
            
            daily_summaries.append(daily_summary)
            
            # Optional logging (skipped if disabled for performance)
            if self.config.ENABLE_DAILY_SUMMARY_LOGGING or self.config.ENABLE_END_OF_DAY_LOGGING:
                # Build positions aggregated by symbol for logging
                positions_for_logging = {}
                
                # Create a symbol lookup from transactions for positions without symbol
                symbol_lookup = {}  # (buy_date, buy_price, quantity) -> symbol
                if trade_date in daily_transactions:
                    for t in daily_transactions[trade_date]:
                        if t['action'] == 'BUY':
                            key = (t['date'], t['price'], t['quantity'])
                            symbol_lookup[key] = t['symbol']
                
                for pos in currently_open_positions:
                    if not isinstance(pos, dict):
                        logger.warning(f"Skipping non-dict position for logging: {type(pos)}")
                        continue
                    
                    # Get symbol - either from position object or lookup from transactions
                    symbol = pos.get('symbol')
                    if not symbol:
                        # Try to lookup symbol from transaction data
                        buy_date = pos.get('buy_date') or pos.get('entry_date')
                        buy_price = pos.get('buy_price') or pos.get('entry_price')
                        quantity = pos.get('quantity')
                        
                        if buy_date and buy_price and quantity:
                            lookup_key = (buy_date, buy_price, quantity)
                            symbol = symbol_lookup.get(lookup_key)
                        
                        if not symbol:
                            # Last resort: search all transactions for matching buy
                            for date_trans in daily_transactions.values():
                                for t in date_trans:
                                    if (t.get('action') == 'BUY' and 
                                        t.get('price') == buy_price and 
                                        t.get('quantity') == quantity):
                                        symbol = t.get('symbol')
                                        break
                                if symbol:
                                    break
                        
                        if not symbol:
                            # If we still can't find symbol, we have to skip but log details
                            logger.warning(f"Cannot determine symbol for position - keys available: {pos.keys()}")
                            continue
                    if symbol not in positions_for_logging:
                        positions_for_logging[symbol] = {
                            'quantity': 0,
                            'total_cost': 0,
                            'current_value': 0,
                            'pnl': 0
                        }
                    positions_for_logging[symbol]['quantity'] += pos.get('quantity', 0)
                    positions_for_logging[symbol]['total_cost'] += pos.get('invested_amount', 0)
                    positions_for_logging[symbol]['current_value'] += pos.get('current_value', 0)
                    positions_for_logging[symbol]['pnl'] += pos.get('unrealized_pnl', 0)
                
                # Calculate avg_price and current_price for each symbol
                for symbol, pos_data in positions_for_logging.items():
                    qty = pos_data['quantity']
                    pos_data['avg_price'] = pos_data['total_cost'] / qty if qty > 0 else 0
                    pos_data['current_price'] = pos_data['current_value'] / qty if qty > 0 else 0
                    pos_data['position_value'] = pos_data['current_value']
                
                # Log daily portfolio summary (detailed financial overview)
                if self.config.ENABLE_DAILY_SUMMARY_LOGGING:
                    try:
                        portfolio_data = {
                            'total_portfolio_value': total_value,
                            'available_capital': available_capital,
                            'available_capital_percent': (available_capital / self.config.SEED_AMOUNT * 100) if self.config.SEED_AMOUNT > 0 else 0,
                            'total_invested': cumulative_invested,
                            'invested_percent': (cumulative_invested / self.config.SEED_AMOUNT * 100) if self.config.SEED_AMOUNT > 0 else 0,
                            'unrealized_pnl': unrealized_pnl,
                            'unrealized_pnl_percent': unrealized_pnl_percent,
                            'realized_pnl': cumulative_realized_pnl,
                            'realized_pnl_percent': realized_pnl_percent,
                            'total_pnl': total_pnl,
                            'total_pnl_percent': total_pnl_percent,
                            'portfolio_value_percent': total_value_percent,
                            'positions': [{'symbol': symbol, 'quantity': pos['quantity'], 'avg_price': pos['avg_price'], 
                                          'current_price': pos['current_price'], 
                                          'position_value': pos['position_value'],
                                          'pnl': pos['pnl']} 
                                          for symbol, pos in positions_for_logging.items()]
                        }
                        self.log_daily_portfolio_summary(trade_date, portfolio_data)
                    except Exception as e:
                        logger.debug(f"Daily portfolio logging failed: {e}")
                
                # Log end-of-day summary (trading activity summary)
                if self.config.ENABLE_END_OF_DAY_LOGGING:
                    try:
                        daily_stats = {
                            'total_transactions': len(day_transactions),
                            'buy_orders': len(daily_buys),
                            'sell_orders': len(daily_sells),
                            'daily_invested': daily_invested,
                            'daily_sold': daily_sold,
                            'daily_pnl': daily_realized_pnl,
                            'active_positions': unique_stocks,
                            'portfolio_value': total_value,
                            'available_capital': available_capital,
                            'signals_generated': 0,  # Not tracked in current implementation
                            'missed_opportunities': 0  # Not tracked in current implementation
                        }
                        self.log_end_of_day_summary(trade_date, daily_stats)
                    except Exception as e:
                        logger.debug(f"End of day logging failed: {e}")
        
        return daily_summaries
    
    def _save_vectorized_results(self, results: Dict):
        """Save results in the same format as original simulator"""
        logger.info("Saving vectorized simulation results...")
        
        # Ensure output directory exists
        os.makedirs('trading_results', exist_ok=True)
        
        # Save detailed transactions (EXACT original format)
        transactions = results.get('transactions', [])
        if transactions:
            # Track positions to calculate currently_held_qty for each transaction
            position_tracker = {}  # symbol -> quantity
            
            transactions_data = []
            for t in transactions:
                symbol = t['symbol']
                
                # Update position tracking
                if t['action'] == 'BUY':
                    position_tracker[symbol] = position_tracker.get(symbol, 0) + t['quantity']
                    currently_held_qty = position_tracker[symbol]
                    avg_buying_price = t['price']  # For buy transactions
                elif t['action'] == 'SELL':
                    position_tracker[symbol] = position_tracker.get(symbol, 0) - t['quantity']
                    currently_held_qty = position_tracker[symbol]
                    avg_buying_price = t.get('buy_price', t['price'])  # Use original buy price
                else:
                    currently_held_qty = 0
                    avg_buying_price = t['price']
                
                # Format timestamp exactly like original (YYYY-MM-DD HH:MM:SS)
                if hasattr(t['timestamp'], 'strftime'):
                    timestamp_str = t['timestamp'].strftime('%Y-%m-%d %H:%M:%S')
                else:
                    timestamp_str = str(t['timestamp'])
                
                # EXACT original CSV row format
                row = {
                    'date': t['date'],
                    'timestamp': timestamp_str,
                    'stock_name': t['symbol'],
                    'action': t['action'],
                    'price': round(t['price'], 2),
                    'quantity': t['quantity'],
                    'total_amount': round(t['amount'], 2),
                    'currently_held_qty': currently_held_qty,
                    'avg_buying_price': round(avg_buying_price, 2),
                    'reason': t['reason'],
                    'rsi_at_transaction': f"{round(t.get('rsi', 0), 1)}" if t.get('rsi', 0) != 0 else 'N/A',
                    'pnl': round(t.get('pnl', t.get('realized_pnl', 0)), 2) if t['action'] == 'SELL' else '',
                    'pnl_percent': round(t.get('pnl_percent', t.get('realized_pnl_percent', 0)), 2) if t['action'] == 'SELL' else '',
                    'days_held': t.get('holding_days', 0) if t['action'] == 'SELL' else ''
                }
                transactions_data.append(row)
            
            transactions_df = pd.DataFrame(transactions_data)
            transactions_df.to_csv('trading_results/transactions.csv', index=False)
            logger.info(f"Saved {len(transactions_df)} transactions to CSV")
        else:
            # Create empty file with headers
            empty_df = pd.DataFrame(columns=[
                'date', 'timestamp', 'stock_name', 'action', 'price', 'quantity', 
                'total_amount', 'currently_held_qty', 'avg_buying_price', 'reason', 
                'rsi_at_transaction', 'pnl', 'pnl_percent', 'days_held'
            ])
            empty_df.to_csv('trading_results/transactions.csv', index=False)
        
        # Generate and save enhanced daily summaries with all requested fields
        enhanced_daily_summaries = results.get('daily_summaries', [])
        if enhanced_daily_summaries:
            daily_data = []
            
            for summary in enhanced_daily_summaries:
                row = {
                    'date': summary['date'],
                    'total_buys': summary.get('total_buys', 0),
                    'total_sells': summary.get('total_sells', 0),
                    'total_invested': round(summary.get('total_invested', 0), 2),
                    'total_sold': round(summary.get('total_sold', 0), 2),
                    'realized_pnl': round(summary.get('realized_pnl', 0), 2),
                    'unrealized_pnl': round(summary.get('unrealized_pnl', 0), 2),
                    'portfolio_value': round(summary.get('portfolio_value', 0), 2),
                    'active_positions': summary.get('active_positions', 0),
                    'active_lots': summary.get('active_lots', 0),
                    'unique_stocks': summary.get('unique_stocks', 0),
                    'missed_opportunities': summary.get('missed_opportunities', 0),
                    'missed_potential_investment': round(summary.get('missed_potential_investment', 0), 2),
                    'available_capital': round(summary.get('available_capital', 0), 2),
                    'available_capital_percent': round(summary.get('available_capital_percent', 0), 2),
                    'portfolio_value_percent': round(summary.get('portfolio_value_percent', 0), 2),
                    'total_value': round(summary.get('total_value', 0), 2),
                    'total_value_percent': round(summary.get('total_value_percent', 0), 2),
                    'total_pnl': round(summary.get('total_pnl', 0), 2),
                    'total_pnl_percent': round(summary.get('total_pnl_percent', 0), 2)
                }
                daily_data.append(row)
            
            if self.config.SAVE_DAILY_SUMMARIES_CSV:
                daily_df = pd.DataFrame(daily_data)
                daily_df.to_csv('trading_results/daily_summaries.csv', index=False)
                logger.info(f"Saved {len(daily_df)} daily summaries to CSV")
            else:
                logger.info(f"Skipping daily_summaries.csv (disabled by configuration)")
        else:
            if self.config.SAVE_DAILY_SUMMARIES_CSV:
                # Create empty file with headers
                empty_df = pd.DataFrame(columns=[
                    'date', 'start_portfolio_value', 'end_portfolio_value', 
                    'daily_realized_pnl', 'daily_realized_pnl_percent', 'cumulative_realized_pnl', 'cumulative_realized_pnl_percent',
                    'daily_unrealized_pnl', 'daily_unrealized_pnl_percent', 'cumulative_unrealized_pnl', 'cumulative_unrealized_pnl_percent',
                    'daily_invested', 'cumulative_invested', 'available_capital',
                    'total_positions', 'unique_stocks', 'daily_sold'
                ])
                empty_df.to_csv('trading_results/daily_summaries.csv', index=False)
        
        # Save active portfolio (open positions)
        active_portfolio = results.get('active_portfolio', [])
        if active_portfolio:
            portfolio_data = []
            for pos in active_portfolio:
                row = {
                    'symbol': pos['symbol'],
                    'entry_date': pos['entry_date'],
                    'entry_price': round(pos['entry_price'], 2),
                    'current_price': round(pos.get('current_price', pos['entry_price']), 2),
                    'quantity': pos['quantity'],
                    'invested_amount': round(pos.get('invested_amount', pos['entry_price'] * pos['quantity']), 2),
                    'current_value': round(pos.get('current_value', pos.get('current_price', pos['entry_price']) * pos['quantity']), 2),
                    'unrealized_pnl': round(pos.get('unrealized_pnl', 0), 2),
                    'unrealized_pnl_percent': round(pos.get('unrealized_pnl_percent', 0), 2),
                    'holding_days': pos.get('holding_days', 0),
                    'status': pos.get('status', 'OPEN')
                }
                portfolio_data.append(row)
            
            portfolio_df = pd.DataFrame(portfolio_data)
            portfolio_df.to_csv('trading_results/active_portfolio.csv', index=False)
            logger.info(f"Saved {len(portfolio_df)} active positions to CSV")
        else:
            # Create empty file with headers
            empty_df = pd.DataFrame(columns=[
                'symbol', 'entry_date', 'entry_price', 'current_price', 'quantity',
                'invested_amount', 'current_value', 'unrealized_pnl', 'unrealized_pnl_percent',
                'holding_days', 'status'
            ])
            empty_df.to_csv('trading_results/active_portfolio.csv', index=False)
        

        
        # Save missed opportunities
        if self.missed_opportunities:
            missed_data = []
            for opportunity in self.missed_opportunities:
                row = {
                    'date': opportunity['date'],
                    'timestamp': opportunity['timestamp'].strftime('%Y-%m-%d %H:%M:%S'),
                    'symbol': opportunity['symbol'],
                    'action': opportunity['action'],
                    'price': round(opportunity['price'], 2),
                    'quantity': opportunity['quantity'],
                    'potential_amount': round(opportunity['potential_amount'], 2),
                    'reason': opportunity['reason'],
                    'avg_50_day_close': round(opportunity.get('avg_50_day_close', 0), 2),
                    'close_3_days_ago': round(opportunity.get('close_3_days_ago', 0), 2),
                    'available_capital': round(opportunity['available_capital'], 2),
                    'daily_investment_so_far': round(opportunity['daily_investment_so_far'], 2)
                }
                missed_data.append(row)
            
            missed_df = pd.DataFrame(missed_data)
            missed_df.to_csv('trading_results/missed_opportunities.csv', index=False)
            logger.info(f"Saved {len(missed_df)} missed opportunities to CSV")
        else:
            # Create empty file with headers
            empty_missed = pd.DataFrame(columns=[
                'date', 'timestamp', 'symbol', 'action', 'price', 'quantity', 'potential_amount', 
                'reason', 'avg_50_day_close', 'close_3_days_ago', 'available_capital', 'daily_investment_so_far'
            ])
            empty_missed.to_csv('trading_results/missed_opportunities.csv', index=False)
        
        # Calculate and save year-by-year CAGR
        if enhanced_daily_summaries:
            logger.info("Calculating year-by-year CAGR...")
            yearly_cagr = self._calculate_year_by_year_cagr(enhanced_daily_summaries)
            
            if yearly_cagr:
                cagr_df = pd.DataFrame(yearly_cagr)
                cagr_df.to_csv('trading_results/yearly_cagr.csv', index=False)
                logger.info(f"Saved {len(cagr_df)} year-by-year CAGR records to CSV")
                
                # Log year-by-year CAGR for quick reference
                logger.info("=" * 80)
                logger.info("YEAR-BY-YEAR CAGR SUMMARY")
                logger.info("=" * 80)
                for record in yearly_cagr:
                    logger.info(f"{record['period']}: {record['cagr_percent']:.2f}% CAGR "
                              f"(Simple Return: {record['simple_return_percent']:.2f}%, "
                              f"₹{record['start_value']:,.0f} → ₹{record['end_value']:,.0f})")
                logger.info("=" * 80)
            else:
                logger.info("No yearly CAGR data available")
        
        # Save simulation metadata for Telegram script
        metadata = {
            'start_date': results.get('start_date', self.config.START_DATE.strftime('%d %b %Y')),
            'end_date': results.get('end_date', self.config.END_DATE.strftime('%d %b %Y')),
            'simulation_days': results.get('simulation_days', (self.config.END_DATE - self.config.START_DATE).days),
            'simulation_years': results.get('simulation_years', (self.config.END_DATE - self.config.START_DATE).days / 365.25),
            'execution_time_seconds': self.processing_times.get('total', 0)
        }
        metadata_df = pd.DataFrame([metadata])
        metadata_df.to_csv('trading_results/simulation_metadata.csv', index=False)
        logger.info(f"Saved simulation metadata: {metadata['simulation_years']:.2f} years ({metadata['simulation_days']} days)")
        
        logger.info("All results saved successfully")
    
    def _calculate_year_by_year_cagr(self, daily_summaries: List[Dict]) -> List[Dict]:
        """
        Calculate year-by-year CAGR (Compound Annual Growth Rate) from Jan 1 to Jan 1 of each year.
        
        Args:
            daily_summaries: List of daily summary dictionaries
            
        Returns:
            List of year-by-year CAGR dictionaries with start_date, end_date, start_value, end_value, cagr
        """
        if not daily_summaries:
            return []
        
        # Convert to DataFrame for easier date manipulation
        df = pd.DataFrame(daily_summaries)
        df['date'] = pd.to_datetime(df['date'])
        df = df.sort_values('date')
        
        # Get all years in the data
        years = sorted(df['date'].dt.year.unique())
        
        yearly_cagr = []
        
        for i in range(len(years)):
            current_year = years[i]
            
            # Define start and end dates for this period
            start_date = pd.Timestamp(f'{current_year}-01-01')
            
            # If this is not the last year, end_date is Jan 1 of next year
            # If this is the last year, end_date is Dec 31 of current year
            if i < len(years) - 1:
                end_date = pd.Timestamp(f'{years[i+1]}-01-01')
            else:
                end_date = pd.Timestamp(f'{current_year}-12-31')
            
            # Find the closest date in data for start_date (on or after Jan 1)
            start_data = df[df['date'] >= start_date].head(1)
            if start_data.empty:
                continue
            
            start_value = float(start_data.iloc[0]['total_value'])
            actual_start_date = start_data.iloc[0]['date']
            
            # Find the closest date in data for end_date (on or before end_date)
            end_data = df[df['date'] <= end_date].tail(1)
            if end_data.empty:
                continue
            
            end_value = float(end_data.iloc[0]['total_value'])
            actual_end_date = end_data.iloc[0]['date']
            
            # Calculate CAGR for this period
            # CAGR = (End Value / Start Value) ^ (1 / Years) - 1
            # For year-by-year, years = 1, so CAGR = (End Value / Start Value - 1) * 100
            if start_value > 0:
                # Calculate the number of years (as a fraction)
                days_diff = (actual_end_date - actual_start_date).days
                years_fraction = days_diff / 365.25
                
                if years_fraction > 0:
                    cagr = ((end_value / start_value) ** (1 / years_fraction) - 1) * 100
                else:
                    cagr = 0.0
                
                # For display purposes, also calculate simple return
                simple_return = ((end_value - start_value) / start_value) * 100
                
                yearly_cagr.append({
                    'period': f'{actual_start_date.strftime("%Y-%m-%d")} to {actual_end_date.strftime("%Y-%m-%d")}',
                    'start_date': actual_start_date.strftime("%Y-%m-%d"),
                    'end_date': actual_end_date.strftime("%Y-%m-%d"),
                    'start_value': round(start_value, 2),
                    'end_value': round(end_value, 2),
                    'simple_return_percent': round(simple_return, 2),
                    'cagr_percent': round(cagr, 2),
                    'days': days_diff,
                    'years': round(years_fraction, 2)
                })
        
        return yearly_cagr
    
    def _log_performance_summary(self):
        """Log detailed performance summary"""
        logger.info("=" * 80)
        logger.info("VECTORIZED SIMULATION PERFORMANCE SUMMARY")
        logger.info("=" * 80)
        
        for stage, duration in self.processing_times.items():
            logger.info(f"{stage.replace('_', ' ').title()}: {duration:.2f} seconds ({duration/60:.1f} minutes)")
        
        # logger.info(f"Total Speedup vs Original: ~{420*60/self.processing_times['total']:.0f}x faster")  # Assuming 7 hours = 420 minutes original
        # logger.info("=" * 80)
    
    def log_daily_portfolio_summary(self, date: str, portfolio_data: Dict) -> None:
        """Log daily portfolio summary with comprehensive metrics"""
        try:
            # Extract portfolio metrics
            total_value = portfolio_data.get('total_portfolio_value', 0)
            available_capital = portfolio_data.get('available_capital', 0)
            invested_amount = portfolio_data.get('total_invested', 0)
            unrealized_pnl = portfolio_data.get('unrealized_pnl', 0)
            realized_pnl = portfolio_data.get('realized_pnl', 0)
            active_positions = len(portfolio_data.get('positions', []))
            
            # Extract percentage metrics
            available_capital_percent = portfolio_data.get('available_capital_percent', 0)
            invested_percent = portfolio_data.get('invested_percent', 0)
            unrealized_pnl_percent = portfolio_data.get('unrealized_pnl_percent', 0)
            realized_pnl_percent = portfolio_data.get('realized_pnl_percent', 0)
            total_pnl_percent = portfolio_data.get('total_pnl_percent', 0)
            portfolio_value_percent = portfolio_data.get('portfolio_value_percent', 0)
            
            total_pnl = realized_pnl + unrealized_pnl
            
            logger.info("="*80)
            logger.info(f"📊 DAILY PORTFOLIO SUMMARY - {date}")
            logger.info("="*80)
            logger.info(f"💰 FINANCIAL OVERVIEW:")
            logger.info(f"   • Total Portfolio Value: ₹{total_value:,.2f} ({portfolio_value_percent:+.2f}% vs Seed)")
            logger.info(f"   • Available Capital: ₹{available_capital:,.2f} ({available_capital_percent:.2f}% of Seed)")
            logger.info(f"   • Invested Amount: ₹{invested_amount:,.2f} ({invested_percent:.2f}% of Seed)")
            logger.info(f"   • Seed Capital: ₹{self.config.SEED_AMOUNT:,.2f}")
            
            logger.info(f"📈 P&L BREAKDOWN (vs Seed Capital):")
            logger.info(f"   • Realized P&L: ₹{realized_pnl:+,.2f} ({realized_pnl_percent:+.2f}%)")
            logger.info(f"   • Unrealized P&L: ₹{unrealized_pnl:+,.2f} ({unrealized_pnl_percent:+.2f}%)")
            logger.info(f"   • Total P&L: ₹{total_pnl:+,.2f} ({total_pnl_percent:+.2f}%)")
            
            logger.info(f"📊 POSITION DETAILS:")
            logger.info(f"   • Active Positions: {active_positions}")
            logger.info(f"   • Capital Allocation: {invested_percent:.1f}% invested, {available_capital_percent:.1f}% available")
            
            # Log individual positions if available
            positions = portfolio_data.get('positions', [])
            if positions:
                logger.info(f"🎯 TOP POSITIONS:")
                for i, pos in enumerate(positions[:5]):  # Top 5 positions
                    symbol = pos.get('symbol', 'N/A')
                    qty = pos.get('quantity', 0)
                    avg_price = pos.get('avg_price', 0)
                    current_price = pos.get('current_price', avg_price)
                    position_pnl = pos.get('pnl', 0)
                    position_value = pos.get('position_value', qty * current_price)
                    position_pnl_percent = (position_pnl / (qty * avg_price) * 100) if (qty * avg_price) > 0 else 0
                    logger.info(f"   {i+1}. {symbol}: {qty:,} shares @ ₹{current_price:.2f} | Value: ₹{position_value:,.2f} | P&L: ₹{position_pnl:+,.2f} ({position_pnl_percent:+.2f}%)")
            
            logger.info("="*80)
            
        except Exception as e:
            logger.error(f"Error logging daily portfolio summary: {e}")

    def log_transaction_activity(self, transaction: Dict) -> None:
        """Log individual transaction details with comprehensive information"""
        try:
            action = transaction.get('action', 'UNKNOWN')
            symbol = transaction.get('symbol', 'N/A')
            quantity = transaction.get('quantity', 0)
            price = transaction.get('price', 0)
            amount = transaction.get('amount', 0)
            timestamp = transaction.get('timestamp', 'N/A')
            
            # Transaction-specific details
            if action == 'BUY':
                logger.info(f"🟢 BUY ORDER EXECUTED:")
                logger.info(f"   • Symbol: {symbol}")
                logger.info(f"   • Quantity: {quantity:,} shares")
                logger.info(f"   • Price: ₹{price:.2f} per share")
                logger.info(f"   • Total Amount: ₹{amount:,.2f}")
                logger.info(f"   • Timestamp: {timestamp}")
                logger.info(f"   • Signal: {transaction.get('signal_reason', 'N/A')}")
                
            elif action == 'SELL':
                pnl = transaction.get('pnl', 0)
                buy_price = transaction.get('buy_price', 0)
                holding_period = transaction.get('holding_period_days', 0)
                pnl_percent = ((price - buy_price) / buy_price * 100) if buy_price > 0 else 0
                
                logger.info(f"🔴 SELL ORDER EXECUTED:")
                logger.info(f"   • Symbol: {symbol}")
                logger.info(f"   • Quantity: {quantity:,} shares")
                logger.info(f"   • Sell Price: ₹{price:.2f} per share")
                logger.info(f"   • Buy Price: ₹{buy_price:.2f} per share")
                logger.info(f"   • Total Amount: ₹{amount:,.2f}")
                logger.info(f"   • P&L: ₹{pnl:+,.2f} ({pnl_percent:+.2f}%)")
                logger.info(f"   • Holding Period: {holding_period} days")
                logger.info(f"   • Exit Reason: {transaction.get('sell_reason', 'N/A')}")
                logger.info(f"   • Timestamp: {timestamp}")
            
        except Exception as e:
            logger.error(f"Error logging transaction activity: {e}")

    def log_end_of_day_summary(self, date: str, daily_stats: Dict) -> None:
        """Log comprehensive end-of-day trading summary"""
        try:
            logger.info("="*80)
            logger.info(f"🌅 END OF DAY SUMMARY - {date}")
            logger.info("="*80)
            
            # Trading activity
            total_transactions = daily_stats.get('total_transactions', 0)
            buy_orders = daily_stats.get('buy_orders', 0)
            sell_orders = daily_stats.get('sell_orders', 0)
            
            logger.info(f"📊 TRADING ACTIVITY:")
            logger.info(f"   • Total Transactions: {total_transactions}")
            logger.info(f"   • Buy Orders: {buy_orders}")
            logger.info(f"   • Sell Orders: {sell_orders}")
            
            # Financial performance
            daily_invested = daily_stats.get('daily_invested', 0)
            daily_sold = daily_stats.get('daily_sold', 0)
            daily_pnl = daily_stats.get('daily_pnl', 0)
            
            # Calculate percentages vs seed capital
            daily_invested_percent = (daily_invested / self.config.SEED_AMOUNT * 100) if self.config.SEED_AMOUNT > 0 else 0
            daily_sold_percent = (daily_sold / self.config.SEED_AMOUNT * 100) if self.config.SEED_AMOUNT > 0 else 0
            daily_pnl_percent = (daily_pnl / self.config.SEED_AMOUNT * 100) if self.config.SEED_AMOUNT > 0 else 0
            
            logger.info(f"💰 DAILY FINANCIAL PERFORMANCE (vs Seed Capital ₹{self.config.SEED_AMOUNT:,.0f}):")
            logger.info(f"   • Amount Invested: ₹{daily_invested:,.2f} ({daily_invested_percent:.2f}%)")
            logger.info(f"   • Amount Sold: ₹{daily_sold:,.2f} ({daily_sold_percent:.2f}%)")
            logger.info(f"   • Daily P&L: ₹{daily_pnl:+,.2f} ({daily_pnl_percent:+.2f}%)")
            
            # Portfolio status
            active_positions = daily_stats.get('active_positions', 0)
            portfolio_value = daily_stats.get('portfolio_value', 0)
            available_capital = daily_stats.get('available_capital', 0)
            
            # Calculate percentages vs seed capital
            portfolio_value_percent = (portfolio_value / self.config.SEED_AMOUNT * 100) if self.config.SEED_AMOUNT > 0 else 0
            available_capital_percent = (available_capital / self.config.SEED_AMOUNT * 100) if self.config.SEED_AMOUNT > 0 else 0
            capital_utilization = ((portfolio_value - available_capital) / portfolio_value * 100) if portfolio_value > 0 else 0
            
            logger.info(f"📈 PORTFOLIO STATUS (vs Seed Capital ₹{self.config.SEED_AMOUNT:,.0f}):")
            logger.info(f"   • Active Positions: {active_positions}")
            logger.info(f"   • Portfolio Value: ₹{portfolio_value:,.2f} ({portfolio_value_percent:.2f}%)")
            logger.info(f"   • Available Capital: ₹{available_capital:,.2f} ({available_capital_percent:.2f}%)")
            logger.info(f"   • Capital Utilization: {capital_utilization:.1f}% invested")
            
            # Opportunities
            signals_generated = daily_stats.get('signals_generated', 0)
            missed_opportunities = daily_stats.get('missed_opportunities', 0)
            execution_rate = ((signals_generated - missed_opportunities) / signals_generated * 100) if signals_generated > 0 else 0
            
            logger.info(f"🎯 OPPORTUNITIES:")
            logger.info(f"   • Signals Generated: {signals_generated}")
            logger.info(f"   • Missed Opportunities: {missed_opportunities}")
            logger.info(f"   • Execution Rate: {execution_rate:.1f}%" if signals_generated > 0 else "   • Execution Rate: N/A")
            
            logger.info("="*80)
            
        except Exception as e:
            logger.error(f"Error logging end of day summary: {e}")
    
    def _send_results_to_telegram(self):
        """Send results to Telegram using existing integration"""
        try:
            if is_telegram_configured():
                from send_results_to_telegram import main as send_telegram_main
                logger.info("Sending vectorized results to Telegram...")
                send_telegram_main()
                logger.info("Results sent to Telegram successfully")
            else:
                logger.info("Telegram not configured, skipping notification")
        except Exception as e:
            logger.warning(f"Failed to send Telegram notification: {e}")

# ==============================================================================
# MAIN EXECUTION
# ==============================================================================

def main():
    """Main execution function"""
    try:
        print("🚀 NIFTY 100 Vectorized Trading Simulation")
        print("=" * 50)
        
        # Initialize and run vectorized simulator
        simulator = VectorizedTradingSimulator()
        
        # Run simulation
        results = simulator.run_vectorized_simulation()
        
        if results:
            print("\n✅ Vectorized simulation completed successfully!")
            print("="*60)
            
            metrics = getattr(simulator, '_performance_metrics', {})
            summary = getattr(simulator, '_simulation_summary', {})
            
            print(f"📊 TRADING PERFORMANCE:")
            print(f"  • Total Transactions: {metrics.get('total_transactions', 0):,}")
            print(f"  • Buy Orders: {metrics.get('buy_orders', 0):,}")
            print(f"  • Sell Orders: {metrics.get('sell_orders', 0):,}")
            print(f"  • Completed Trades: {metrics.get('total_trades', 0):,}")
            print(f"  • Winning Trades: {metrics.get('winning_trades', 0):,} | Losing Trades: {metrics.get('losing_trades', 0):,}")
            print(f"  • Win Rate: {metrics.get('win_percentage', 0):.1f}% ({metrics.get('winning_trades', 0)}/{metrics.get('sell_orders', 0)} trades)")
            print(f"  • Avg Profit/Loss: +₹{metrics.get('avg_profit_per_win', 0):.2f} / -₹{abs(metrics.get('avg_loss_per_loss', 0)):.2f}")
            
            print(f"\n💰 FINANCIAL RESULTS:")
            print(f"  • Total Invested: ₹{metrics.get('total_invested', 0):,.2f}")
            print(f"  • Total Sold: ₹{metrics.get('total_sold', 0):,.2f}")
            print(f"  • Realized P&L: ₹{metrics.get('total_pnl', 0):,.2f}")
            print(f"  • P&L vs Seed: {(metrics.get('total_pnl', 0) / 100000 * 100):+.2f}%")
            
            print(f"\n📈 PORTFOLIO STATUS:")
            print(f"  • Open Positions: {metrics.get('open_positions', 0):,}")
            print(f"  • Closed Positions: {metrics.get('closed_positions', 0):,}")
            print(f"  • Symbols Traded: {metrics.get('total_symbols', 0)}")
            print(f"  • Winning Symbols: {metrics.get('winning_symbols', 0)} ({metrics.get('symbol_win_rate', 0):.1f}%)")
            
            print(f"\n📅 SIMULATION SCOPE:")
            print(f"  • Date Range: {summary.get('date_range', 'N/A')}")
            print(f"  • Trading Days: {summary.get('total_trading_days', 0):,}")
            print(f"  • Signals Generated: {summary.get('total_signals_generated', 0):,}")
            
            times = getattr(simulator, 'processing_times', {})
            print(f"\n⚡ PERFORMANCE:")
            print(f"  • Execution Time: {times.get('total', 0):.2f} seconds ({times.get('total', 0)/60:.1f} minutes)")
            # print(f"  • Speed vs Original: ~{420*60/times.get('total', 1):.0f}x faster")
            
            print(f"\n📁 OUTPUT FILES:")
            print(f"  • transactions.csv - {len(results.get('transactions', [])):,} transaction records")
            print(f"  • daily_summaries.csv - {len(results.get('daily_summaries', [])):,} daily reports")
            print(f"  • active_portfolio.csv - {len(results.get('active_portfolio', [])):,} open positions")
            print(f"  • missed_opportunities.csv - Empty placeholder file")
            
            print("="*60)
            print("📱 Check Telegram for detailed analysis (if configured)")
            
        else:
            print("❌ Simulation failed - check logs for details")
            
    except KeyboardInterrupt:
        print("\n⚠️ Simulation interrupted by user")
    except Exception as e:
        import traceback
        logger.error(f"Simulation failed: {e}")
        logger.error(f"Traceback:\n{traceback.format_exc()}")
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    main()
