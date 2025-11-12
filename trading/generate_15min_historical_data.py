#!/usr/bin/env python3
"""
NIFTY 100 15-Minute Historical Data Generator

This script generates comprehensive 15-minute interval historical data for NIFTY 100 stocks
from inception (earliest available data from ~2009) to current date using Zerodha Kite API.

Note: Zerodha typically provides intraday data from around 2009-2010 onwards for most stocks.
The script will fetch all available historical data within Zerodha's data availability limits.

Output: Saves data in Parquet format for optimal performance with the trading simulator.
"""

import pandas as pd
import numpy as np
from datetime import datetime, date, time, timedelta
from typing import Dict, List, Optional
import logging
import os
import sys
from pathlib import Path
import time as time_module
import ta

# Import existing utilities
try:
    from trading_utils import NIFTY100_SYMBOLS
    from kite_config import get_kite_credentials, load_access_token
    from instruments_utils import InstrumentsManager
    from kiteconnect import KiteConnect
except ImportError as e:
    print(f"Error importing required modules: {e}")
    print("Please ensure kiteconnect, trading_utils, and instruments_utils are available")
    sys.exit(1)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('15min_data_generation.log', mode='w'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class IntraDayDataGenerator:
    """Generate comprehensive 15-minute historical data for NIFTY 100 stocks"""
    
    def __init__(self):
        self.kite = None
        self.instruments_manager = InstrumentsManager()
        self.nifty100_tokens = {}
        # Start from as early as possible - try from 2000 to get maximum historical data
        # Zerodha API will return whatever data is available from the earliest date
        self.start_date = date(2000, 1, 1)  # Request from 2000, API will return from earliest available
        self.end_date = date.today()  # Use today's date instead of hardcoded
        
        # Market hours for filtering
        self.market_open = time(9, 15)  # 9:15 AM
        self.market_close = time(15, 30)  # 3:30 PM
        
        logger.info("15-Minute Data Generator initialized for NIFTY 100 symbols")
        logger.info(f"📅 Requesting data from: {self.start_date} to {self.end_date}")
        logger.info(f"ℹ️  Note: API will return data from earliest available date for each symbol")
    
    def initialize_kite_connection(self) -> bool:
        """Initialize Kite connection using saved access token"""
        try:
            # Load access token
            access_token = load_access_token()
            if not access_token:
                logger.error("No access token found. Please run generate_access_token.py first")
                return False
            
            # Initialize Kite Connect
            api_key, _ = get_kite_credentials()
            logger.info(f"🔑 Using API Key: {api_key[:10]}... (from kite_config.py)")
            self.kite = KiteConnect(api_key=api_key)
            self.kite.set_access_token(access_token)
            
            # Test connection
            profile = self.kite.profile()
            logger.info(f"Connected to Kite - User: {profile.get('user_name', 'Unknown')}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to initialize Kite connection: {e}")
            return False
    
    def load_instruments(self) -> bool:
        """Load and filter instruments for NIFTY 100 stocks using InstrumentsManager"""
        try:
            # First, ensure we have fresh instruments.csv if it doesn't exist
            if not os.path.exists('instruments.csv'):
                logger.info("Downloading fresh instruments list from Kite API...")
                instruments = self.kite.instruments("NSE")
                instruments_df = pd.DataFrame(instruments)
                instruments_df.to_csv('instruments.csv', index=False)
                logger.info("Instruments list saved to instruments.csv")
            
            # Use InstrumentsManager to load NIFTY 100 symbols
            logger.info("Loading NIFTY 100 instruments using InstrumentsManager...")
            self.nifty100_tokens = self.instruments_manager.load_instruments_from_csv(NIFTY100_SYMBOLS)
            
            if self.nifty100_tokens:
                logger.info(f"Successfully loaded {len(self.nifty100_tokens)} NIFTY 100 instruments:")
                for symbol, token in sorted(self.nifty100_tokens.items()):
                    logger.debug(f"  {symbol} -> {token}")
                
                # Show summary of loaded symbols
                loaded_symbols = sorted(self.nifty100_tokens.keys())
                missing_symbols = [s for s in NIFTY100_SYMBOLS if s not in loaded_symbols]
                
                logger.info(f"✅ Loaded symbols: {len(loaded_symbols)}/{len(NIFTY100_SYMBOLS)}")
                if missing_symbols:
                    logger.warning(f"⚠️ Missing symbols: {missing_symbols}")
                
                return True
            else:
                logger.error("No NIFTY 100 instruments found")
                return False
            
        except Exception as e:
            logger.error(f"Error loading instruments: {e}")
            return False
    
    def fetch_15min_data_for_symbol(self, symbol: str, instrument_token: int, 
                                   start_date: date, end_date: date) -> pd.DataFrame:
        """Fetch 15-minute historical data for a specific symbol from inception
        
        Note: Zerodha API limits:
        - 15-minute interval: Max 60 days per request
        - Data availability varies by symbol (typically from 2015 for intraday)
        """
        try:
            logger.info(f"Fetching 15-minute data for {symbol} from {start_date} to {end_date}")
            
            # Zerodha API limit for 15-minute interval is 60 days per request
            max_chunk_days = 60
            
            # Try both continuous modes to get maximum historical data
            # continuous=True: Includes data adjusted for splits/bonuses, may have more historical data
            # continuous=False: Raw data without adjustments
            all_data = []
            
            for continuous_mode in [False]:  # Start with False as it typically has more data
                logger.info(f"  Trying continuous={continuous_mode} for {symbol}")
                temp_data = []
                current_start = start_date
                
                while current_start <= end_date:
                    current_end = min(current_start + timedelta(days=max_chunk_days - 1), end_date)
                    
                    try:
                        # Fetch 15-minute historical data
                        historical_data = self.kite.historical_data(
                            instrument_token=instrument_token,
                            from_date=current_start,
                            to_date=current_end,
                            interval="15minute",
                            continuous=continuous_mode
                        )
                        
                        if historical_data:
                            chunk_df = pd.DataFrame(historical_data)
                            chunk_df['symbol'] = symbol
                            temp_data.append(chunk_df)
                            logger.debug(f"    → Fetched {len(chunk_df)} records for {current_start} to {current_end}")
                        else:
                            logger.debug(f"    → No data available for {current_start} to {current_end}")
                        
                        # Rate limiting - avoid hitting API limits
                        time_module.sleep(0.33)  # 330ms delay between API calls (safer)
                        
                    except Exception as e:
                        error_msg = str(e).lower()
                        if "interval exceeds max limit" in error_msg:
                            logger.warning(f"    Chunk size too large, reducing from {max_chunk_days} days")
                            max_chunk_days = 30  # Reduce chunk size and retry
                            continue
                        elif "too many requests" in error_msg or "rate limit" in error_msg:
                            logger.warning(f"    Rate limit hit, waiting 60 seconds...")
                            time_module.sleep(60)
                            continue
                        else:
                            logger.debug(f"    Error fetching chunk {current_start} to {current_end}: {e}")
                    
                    current_start = current_end + timedelta(days=1)
                
                # Check if this mode got data
                if temp_data:
                    combined_temp = pd.concat(temp_data, ignore_index=True)
                    logger.info(f"    continuous={continuous_mode}: {len(combined_temp)} records")
                    all_data = temp_data
                    # For 15-minute data, continuous=False typically has more, so we're done
                    break
            
            if not all_data:
                logger.warning(f"No data fetched for {symbol} - API may not have 15-min data for this period")
                logger.info(f"  Note: Zerodha typically provides 15-min intraday data from 2015 onwards for most stocks")
                return pd.DataFrame()
            
            # Combine all chunks
            symbol_df = pd.concat(all_data, ignore_index=True)
            
            # Process timestamps
            symbol_df['datetime'] = pd.to_datetime(symbol_df['date'])
            symbol_df['date'] = symbol_df['datetime'].dt.date
            symbol_df['time'] = symbol_df['datetime'].dt.time
            
            # Remove duplicates (in case of overlapping data)
            initial_count = len(symbol_df)
            symbol_df = symbol_df.drop_duplicates(subset=['datetime'], keep='first')
            if len(symbol_df) < initial_count:
                logger.debug(f"    Removed {initial_count - len(symbol_df)} duplicate records")
            
            # Filter for market hours only (9:15 AM to 3:30 PM)
            symbol_df = symbol_df[
                (symbol_df['time'] >= self.market_open) & 
                (symbol_df['time'] <= self.market_close)
            ].copy()
            
            # Sort by datetime
            symbol_df = symbol_df.sort_values('datetime').reset_index(drop=True)
            
            # Log actual date range fetched
            if len(symbol_df) > 0:
                actual_start = symbol_df['date'].min()
                actual_end = symbol_df['date'].max()
                years = (actual_end - actual_start).days / 365.25
                logger.info(f"✓ {symbol}: {len(symbol_df):,} intervals from {actual_start} to {actual_end} ({years:.1f} years)")
            else:
                logger.warning(f"✗ {symbol}: No records after filtering for market hours")
            
            return symbol_df
            
        except Exception as e:
            logger.error(f"Error fetching 15-minute data for {symbol}: {e}")
            return pd.DataFrame()
    
    def calculate_intraday_technical_indicators(self, df: pd.DataFrame) -> pd.DataFrame:
        """Calculate technical indicators optimized for 15-minute intervals"""
        logger.info("Calculating intraday technical indicators...")
        
        result_dfs = []
        
        for symbol, group in df.groupby('symbol'):
            group = group.copy().sort_values('datetime')
            
            # Calculate technical indicators with shorter periods for intraday
            group['avg_10_period'] = ta.trend.sma_indicator(group['close'], window=10)  # ~2.5 hours
            group['avg_20_period'] = ta.trend.sma_indicator(group['close'], window=20)  # ~5 hours
            group['avg_50_period'] = ta.trend.sma_indicator(group['close'], window=50)  # ~12.5 hours
            group['avg_200_period'] = ta.trend.sma_indicator(group['close'], window=200)  # ~50 hours (~2 days)
            
            # RSI with shorter period
            group['RSI'] = ta.momentum.rsi(group['close'], window=14)  # ~3.5 hours
            
            # VWAP (Volume Weighted Average Price) - important for intraday
            group['VWAP'] = ta.volume.volume_weighted_average_price(
                group['high'], group['low'], group['close'], group['volume']
            )
            
            # Bollinger Bands for volatility
            bollinger = ta.volatility.BollingerBands(group['close'], window=20)
            group['bb_upper'] = bollinger.bollinger_hband()
            group['bb_lower'] = bollinger.bollinger_lband()
            group['bb_middle'] = bollinger.bollinger_mavg()
            
            # Period-based lags (instead of day-based)
            group['close_3_periods_ago'] = group['close'].shift(3)  # 45 minutes ago
            group['close_4_periods_ago'] = group['close'].shift(4)  # 1 hour ago
            
            # Rolling highs and lows for the day
            group['day_high'] = group.groupby('date')['high'].transform('max')
            group['day_low'] = group.groupby('date')['low'].transform('min')
            
            # 52-week highs and lows (but calculated on available data)
            periods_in_year = 252 * 26  # Approximate periods in a year (252 days * 26 periods/day)
            group['52_week_high'] = group['high'].rolling(window=min(len(group), periods_in_year), min_periods=1).max()
            group['52_week_low'] = group['low'].rolling(window=min(len(group), periods_in_year), min_periods=1).min()
            
            result_dfs.append(group)
        
        result = pd.concat(result_dfs, ignore_index=True)
        logger.info("Intraday technical indicators calculated successfully")
        
        return result
    
    def generate_comprehensive_15min_dataset(self) -> pd.DataFrame:
        """Generate complete 15-minute dataset for all NIFTY 100 symbols"""
        logger.info("="*80)
        logger.info("GENERATING COMPREHENSIVE 15-MINUTE HISTORICAL DATASET")
        logger.info("="*80)
        logger.info(f"Date Range: {self.start_date} to {self.end_date}")
        logger.info(f"Interval: 15 minutes")
        logger.info(f"Market Hours: {self.market_open} to {self.market_close}")
        
        # Initialize connection
        if not self.initialize_kite_connection():
            logger.error("Failed to initialize Kite connection")
            return pd.DataFrame()
        
        # Load instruments
        if not self.load_instruments():
            logger.error("Failed to load instruments")
            return pd.DataFrame()
        
        all_data = []
        total_symbols = len(self.nifty100_tokens)
        
        for idx, (symbol, token) in enumerate(sorted(self.nifty100_tokens.items()), 1):
            logger.info(f"Processing {symbol} ({idx}/{total_symbols})")
            
            # Fetch 15-minute data
            symbol_data = self.fetch_15min_data_for_symbol(
                symbol, token, self.start_date, self.end_date
            )
            
            if not symbol_data.empty:
                all_data.append(symbol_data)
                logger.info(f"  ✓ Added {len(symbol_data)} records for {symbol}")
            else:
                logger.warning(f"  ✗ No data obtained for {symbol}")
            
            # Progress update
            if idx % 10 == 0:
                logger.info(f"Progress: {idx}/{total_symbols} symbols processed")
        
        if not all_data:
            logger.error("No data was collected for any symbols")
            return pd.DataFrame()
        
        # Combine all symbol data
        logger.info("Combining data from all symbols...")
        combined_df = pd.concat(all_data, ignore_index=True)
        
        # Calculate technical indicators
        final_df = self.calculate_intraday_technical_indicators(combined_df)
        
        # Final sorting and cleanup
        final_df = final_df.sort_values(['symbol', 'datetime']).reset_index(drop=True)
        
        logger.info("="*80)
        logger.info("DATASET GENERATION COMPLETED")
        logger.info("="*80)
        logger.info(f"Total Records: {len(final_df):,}")
        logger.info(f"Symbols: {final_df['symbol'].nunique()}")
        logger.info(f"Overall Date Range: {final_df['date'].min()} to {final_df['date'].max()}")
        logger.info(f"Time Range: {final_df['time'].min()} to {final_df['time'].max()}")
        
        # Log per-symbol date ranges
        logger.info("\nPer-Symbol Data Availability:")
        logger.info("-" * 80)
        for symbol in sorted(final_df['symbol'].unique()):
            symbol_data = final_df[final_df['symbol'] == symbol]
            min_date = symbol_data['date'].min()
            max_date = symbol_data['date'].max()
            num_records = len(symbol_data)
            years = (max_date - min_date).days / 365.25
            logger.info(f"{symbol:15s}: {min_date} to {max_date} ({num_records:,} records, {years:.1f} years)")
        logger.info("-" * 80)
        
        return final_df
    
    def save_to_parquet(self, df: pd.DataFrame, filename: str = "nifty100_15min_historical_data.parquet"):
        """Save dataset to Parquet format for optimal performance"""
        if df.empty:
            logger.error("Cannot save empty dataset")
            return False
        
        try:
            # Ensure output directory exists
            os.makedirs('output', exist_ok=True)
            filepath = os.path.join('output', filename)
            
            logger.info(f"Saving dataset to {filepath}...")
            
            # Optimize data types before saving
            df = df.copy()
            
            # Convert object columns to appropriate types
            for col in df.columns:
                if df[col].dtype == 'object' and col not in ['symbol', 'date', 'time']:
                    try:
                        df[col] = pd.to_numeric(df[col], errors='ignore')
                    except:
                        pass
            
            # Save with compression
            df.to_parquet(
                filepath,
                compression='snappy',  # Good balance of speed and compression
                index=False,
                engine='pyarrow'
            )
            
            # Get file size
            file_size = os.path.getsize(filepath) / (1024 * 1024)  # MB
            
            logger.info(f"✓ Dataset saved successfully!")
            logger.info(f"  File: {filepath}")
            logger.info(f"  Size: {file_size:.1f} MB")
            logger.info(f"  Records: {len(df):,}")
            logger.info(f"  Compression: Snappy")
            
            return True
            
        except Exception as e:
            logger.error(f"Error saving to Parquet: {e}")
            return False

def main():
    """Main execution function"""
    try:
        print("🚀 NIFTY 100 15-Minute Historical Data Generator")
        print("=" * 60)
        
        # Initialize generator
        generator = IntraDayDataGenerator()
        
        # Generate dataset
        start_time = time_module.time()
        dataset = generator.generate_comprehensive_15min_dataset()
        generation_time = time_module.time() - start_time
        
        if not dataset.empty:
            # Save to Parquet
            save_success = generator.save_to_parquet(dataset)
            
            if save_success:
                print("\n✅ 15-Minute Data Generation Completed Successfully!")
                print("=" * 60)
                print(f"📊 Dataset Statistics:")
                print(f"  • Total Records: {len(dataset):,}")
                print(f"  • Symbols: {dataset['symbol'].nunique()}")
                print(f"  • Date Range: {dataset['date'].min()} to {dataset['date'].max()}")
                print(f"  • Time Intervals: {dataset['time'].nunique()} unique times per day")
                print(f"  • Generation Time: {generation_time/60:.1f} minutes")
                print(f"  • Average Records/Symbol: {len(dataset)/dataset['symbol'].nunique():.0f}")
                
                print(f"\n📁 Output File:")
                print(f"  • Location: output/nifty100_15min_historical_data.parquet")
                print(f"  • Format: Parquet (optimized)")
                print(f"  • Compression: Snappy")
                
                print("\n🎯 Ready for 15-Minute Trading Simulation!")
                print("   Run the updated vectorized simulator to use this data.")
            else:
                print("❌ Failed to save dataset")
        else:
            print("❌ Dataset generation failed - check logs for details")
            
    except KeyboardInterrupt:
        print("\n⚠️ Data generation interrupted by user")
    except Exception as e:
        logger.error(f"Data generation failed: {e}")
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    main()
