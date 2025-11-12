#!/usr/bin/env python3.12
"""
NIFTY 100 Historical Data Fetcher and Analyzer

This script:
1. Fetches historical data for NIFTY 100 stocks from 1st Jan 2020 to current date
2. Calculates multiple technical indicators:
   - 10-day, 20-day, 50-day, 200-day simple moving averages (SMA)
   - 50-day exponential moving average (EMA)
   - 3-day ago closing price
   - 52-week high and low prices
   - RSI (Relative Strength Index) with 14-day period using pandas-ta
   - Supertrend (10, 3) indicator using pandas-ta
3. Stores data in CSV format

REQUIREMENTS:
- Python 3.12+ (required for pandas-ta library)
- pandas-ta library for efficient technical indicator calculations

PERFORMANCE OPTIMIZATIONS:
- Uses CSV-based instrument token lookup instead of API calls for better performance
- Shared InstrumentsManager utility class for consistent token lookup across modules
- Uses pandas-ta for vectorized, optimized technical indicator calculations (no Python loops)
- RSI and Supertrend calculations use numba JIT compilation for speed
"""

import pandas as pd
import numpy as np
import pandas_ta as ta
from datetime import datetime, timedelta
import time
import os
from kiteconnect import KiteConnect
import logging
from instruments_utils import InstrumentsManager
from trading_utils import NIFTY100_SYMBOLS
from kite_config import get_kite_credentials, load_access_token

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def compute_rsi(data, period=14):
    """
    Calculate RSI (Relative Strength Index) using pandas-ta library
    
    Args:
        data: DataFrame with 'close' column
        period: RSI calculation period (default 14 days)
    
    Returns:
        DataFrame with added 'RSI' column
    
    Note: Uses pandas-ta library for optimized calculation
    """
    # Make a copy to avoid modifying original data
    df = data.copy()
    
    # Calculate RSI using pandas-ta
    df['RSI'] = ta.rsi(close=df['close'], length=period)
    
    return df

def compute_supertrend(data, period=10, multiplier=3):
    """
    Calculate Supertrend indicator using pandas-ta library
    
    Args:
        data: DataFrame with 'high', 'low', 'close' columns
        period: ATR calculation period (default 10)
        multiplier: ATR multiplier (default 3)
    
    Returns:
        DataFrame with added 'supertrend', 'supertrend_direction' columns
    
    Note: Uses pandas-ta library for optimized calculation
    """
    # Make a copy to avoid modifying original data
    df = data.copy()
    
    # Calculate Supertrend using pandas-ta
    # pandas-ta supertrend returns: SUPERT_<period>_<multiplier>, SUPERTd_<period>_<multiplier>, etc.
    supertrend_df = ta.supertrend(high=df['high'], low=df['low'], close=df['close'], 
                                   length=period, multiplier=multiplier)
    
    # Extract the Supertrend value and direction
    # SUPERTd = direction (1 for up, -1 for down)
    # SUPERT = the actual supertrend line
    supert_col = f'SUPERT_{period}_{multiplier}'
    supertd_col = f'SUPERTd_{period}_{multiplier}'
    
    df['supertrend'] = supertrend_df[supert_col]
    df['supertrend_direction'] = supertrend_df[supertd_col]
    
    return df

class NIFTY50DataFetcher:
    def __init__(self, api_key, access_token):
        """Initialize the KiteConnect client"""
        self.kite = KiteConnect(api_key=api_key)
        self.kite.set_access_token(access_token)
        
        # Initialize instruments manager and load NIFTY 100 tokens
        # Get the directory of the current script to find instruments.csv
        script_dir = os.path.dirname(os.path.abspath(__file__))
        instruments_csv_path = os.path.join(script_dir, "instruments.csv")
        self.instruments_manager = InstrumentsManager(instruments_csv_path)
        self.instruments_tokens = self.instruments_manager.load_instruments_from_csv(NIFTY100_SYMBOLS)
        logger.info(f"Loaded {len(self.instruments_tokens)} NIFTY 100 instrument tokens from CSV")
        
        # Technical indicator lookback periods (in trading days)
        self.LOOKBACK_PERIODS = {
            'avg_10_day_close': 10,
            'avg_20_day_close': 20, 
            'avg_50_day_close': 50,
            'ema_50_day_close': 50,  # 50-day EMA
            'avg_200_day_close': 200,
            'close_3_days_ago': 3,
            'RSI': 14,
            'supertrend': 10,  # Supertrend period
            '52_week_high': 252,  # Approximate trading days in a year
            '52_week_low': 252
        }
        
        # Maximum lookback period for any indicator
        self.MAX_LOOKBACK_DAYS = max(self.LOOKBACK_PERIODS.values()) + 10  # Add buffer for weekends/holidays
    
    def determine_fetch_start_date(self, target_from_date, target_to_date):
        """
        Determine the optimal start date for fetching data to ensure all indicators 
        can be calculated properly from the target_from_date onwards.
        
        Args:
            target_from_date: The date from which we want complete indicator data
            target_to_date: The end date for data fetching
            
        Returns:
            tuple: (actual_from_date, needs_extended_fetch)
        """
        # Calculate how many additional days we need for indicators
        # Add extra days to account for weekends and holidays (approximately 30% more)
        additional_calendar_days = int(self.MAX_LOOKBACK_DAYS * 1.4)
        
        # Calculate the extended start date
        extended_from_date = target_from_date - timedelta(days=additional_calendar_days)
        
        # Check if we need extended fetch
        needs_extended_fetch = extended_from_date < target_from_date
        
        if needs_extended_fetch:
            logger.info(f"📊 Extended data fetch needed:")
            logger.info(f"   Target range: {target_from_date} to {target_to_date}")
            logger.info(f"   Extended from: {extended_from_date} (additional {additional_calendar_days} days)")
            logger.info(f"   Reason: Need {self.MAX_LOOKBACK_DAYS} trading days for technical indicators")
            
        return extended_from_date, needs_extended_fetch
    
    def get_instrument_token(self, symbol):
        """Get instrument token for a given symbol using CSV lookup"""
        try:
            token = self.instruments_manager.get_instrument_token(symbol)
            if token:
                logger.info(f"Found instrument token {token} for {symbol}")
                return token
            else:
                logger.warning(f"No instrument found for symbol: {symbol}")
                return None
            
        except Exception as e:
            logger.error(f"Error getting instrument token for {symbol}: {e}")
            return None
    
    def fetch_historical_data(self, instrument_token, symbol, from_date, to_date):
        """Fetch historical data for a given instrument in chunks if needed"""
        try:
            # Calculate the number of days
            total_days = (to_date - from_date).days
            max_days = 1900  # Stay well below 2000 day limit with buffer for weekends/holidays
            
            logger.info(f"Total days requested for {symbol}: {total_days}")
            
            all_data = []
            current_from = from_date
            chunk_number = 1
            
            while current_from < to_date:
                # Calculate chunk end date (don't exceed max_days or to_date)
                days_remaining = (to_date - current_from).days
                chunk_days = min(max_days, days_remaining)
                current_to = current_from + timedelta(days=chunk_days)
                
                # Ensure we don't go beyond to_date
                if current_to > to_date:
                    current_to = to_date
                
                logger.info(f"Chunk {chunk_number}: Fetching {symbol} data from {current_from} to {current_to} ({chunk_days} days)")
                
                try:
                    # Fetch historical data with daily interval
                    historical_data = self.kite.historical_data(
                        instrument_token=instrument_token,
                        from_date=current_from,
                        to_date=current_to,
                        interval="day"
                    )
                    
                    if historical_data:
                        all_data.extend(historical_data)
                        logger.info(f"Chunk {chunk_number}: Fetched {len(historical_data)} records for {symbol}")
                    else:
                        logger.warning(f"Chunk {chunk_number}: No data found for {symbol} from {current_from} to {current_to}")
                
                except Exception as chunk_error:
                    logger.error(f"Chunk {chunk_number}: Error fetching data for {symbol}: {chunk_error}")
                    # Continue with next chunk instead of failing completely
                
                # Move to next chunk (start from day after current_to)
                current_from = current_to + timedelta(days=1)
                chunk_number += 1
                
                # Add delay between chunks to avoid rate limiting
                if current_from <= to_date:
                    logger.info(f"Waiting 0.3 seconds before next chunk...")
                    time.sleep(0.3)
            
            if not all_data:
                logger.warning(f"No historical data found for {symbol} across all chunks")
                return None
            
            # Convert to DataFrame and remove duplicates
            df = pd.DataFrame(all_data)
            df['symbol'] = symbol
            df['date'] = pd.to_datetime(df['date']).dt.date
            
            # Remove any duplicate dates (can happen at chunk boundaries)
            initial_count = len(df)
            df = df.drop_duplicates(subset=['date', 'symbol']).sort_values('date').reset_index(drop=True)
            final_count = len(df)
            
            if initial_count != final_count:
                logger.info(f"Removed {initial_count - final_count} duplicate records for {symbol}")
            
            logger.info(f"✅ Successfully fetched {final_count} records for {symbol} from {from_date} to {to_date}")
            return df
            
        except Exception as e:
            logger.error(f"❌ Error fetching historical data for {symbol}: {e}")
            return None
    
    def calculate_metrics(self, df, target_from_date=None):
        """
        Calculate technical indicators including moving averages, 3-day lag, 52-week high/low, RSI, and Supertrend
        
        Args:
            df: DataFrame with OHLCV data
            target_from_date: If provided, will trim results to this date and onwards after calculating indicators
        """
        if df is None or df.empty:
            return df
        
        # Sort by date to ensure proper calculation
        df = df.sort_values('date').reset_index(drop=True)
        
        logger.info(f"📊 Calculating technical indicators for {len(df)} records...")
        
        # Calculate simple moving averages (SMA) - excluding current day for forward-looking bias prevention
        df['avg_10_day_close'] = df['close'].shift(1).rolling(window=10, min_periods=1).mean()
        df['avg_20_day_close'] = df['close'].shift(1).rolling(window=20, min_periods=1).mean()
        df['avg_50_day_close'] = df['close'].shift(1).rolling(window=50, min_periods=1).mean()
        df['avg_200_day_close'] = df['close'].shift(1).rolling(window=200, min_periods=1).mean()
        
        # Calculate exponential moving average (EMA) - 50-day
        df['ema_50_day_close'] = ta.ema(close=df['close'].shift(1), length=50)
        
        # Calculate 3-day ago closing price
        df['close_3_days_ago'] = df['close'].shift(3)
        
        # Calculate 52-week (252 trading days) high and low
        # Using rolling window of 252 days (approximately 1 year of trading days)
        df['52_week_high'] = df['high'].rolling(window=252, min_periods=1).max()
        df['52_week_low'] = df['low'].rolling(window=252, min_periods=1).min()
        
        # Calculate RSI (14-day period) using pandas-ta
        df = compute_rsi(df, period=14)
        
        # Calculate Supertrend (10, 3) indicator using pandas-ta
        df = compute_supertrend(df, period=10, multiplier=3)
        
        # If target_from_date is specified, trim the data to that date onwards
        # This removes the "warm-up" data that was only needed for indicator calculation
        if target_from_date is not None:
            df['date'] = pd.to_datetime(df['date'])
            target_from_datetime = pd.to_datetime(target_from_date)
            
            original_count = len(df)
            df = df[df['date'] >= target_from_datetime].reset_index(drop=True)
            df['date'] = df['date'].dt.date  # Convert back to date objects
            
            trimmed_count = original_count - len(df)
            if trimmed_count > 0:
                logger.info(f"📅 Trimmed {trimmed_count} warm-up records, keeping {len(df)} records from {target_from_date} onwards")
        
        return df
    
    def fetch_all_nifty50_data(self, from_date, to_date):
        """Fetch historical data for all NIFTY 100 stocks"""
        all_data = []
        failed_symbols = []
        
        # Calculate total days to show chunking info
        total_days = (to_date - from_date).days
        max_days_per_chunk = 1900
        estimated_chunks_per_symbol = max(1, (total_days + max_days_per_chunk - 1) // max_days_per_chunk)
        
        # Check if extended fetch is needed for any symbol
        _, needs_extended_fetch = self.determine_fetch_start_date(from_date, to_date)
        
        logger.info(f"📊 Starting to fetch data for {len(NIFTY100_SYMBOLS)} NIFTY 100 stocks")
        logger.info(f"📅 Target date range: {from_date} to {to_date} ({total_days} days)")
        
        if needs_extended_fetch:
            extended_from_date, _ = self.determine_fetch_start_date(from_date, to_date)
            extended_days = (to_date - extended_from_date).days
            logger.info(f"📈 Extended fetch range: {extended_from_date} to {to_date} ({extended_days} days)")
            logger.info(f"🎯 Reason: Ensuring complete technical indicators from {from_date}")
        
        logger.info(f"🔄 Estimated {estimated_chunks_per_symbol} chunks per symbol (max {max_days_per_chunk} days per chunk)")
        logger.info("="*70)
        
        for i, symbol in enumerate(NIFTY100_SYMBOLS, 1):
            logger.info(f"🔄 Processing {i}/{len(NIFTY100_SYMBOLS)}: {symbol}")
            
            try:
                # Get instrument token
                instrument_token = self.get_instrument_token(symbol)
                if instrument_token is None:
                    failed_symbols.append(symbol)
                    logger.error(f"❌ Failed to get instrument token for {symbol}")
                    continue
                
                # Determine optimal fetch dates for this symbol
                actual_from_date, needs_extended_fetch = self.determine_fetch_start_date(from_date, to_date)
                
                # Fetch historical data (potentially with extended date range)
                df = self.fetch_historical_data(instrument_token, symbol, actual_from_date, to_date)
                if df is not None and not df.empty:
                    # Calculate metrics with target date trimming if we fetched extended data
                    target_from_date = from_date if needs_extended_fetch else None
                    df = self.calculate_metrics(df, target_from_date)
                    all_data.append(df)
                    logger.info(f"✅ {symbol}: {len(df)} records processed successfully")
                else:
                    failed_symbols.append(symbol)
                    logger.error(f"❌ {symbol}: No data retrieved")
                
                # Add delay to avoid rate limiting
                time.sleep(0.1)  # 100ms delay between symbols
                
            except Exception as e:
                logger.error(f"❌ Failed to process {symbol}: {e}")
                failed_symbols.append(symbol)
                continue
        
        logger.info("="*70)
        
        if failed_symbols:
            logger.warning(f"⚠️  Failed to fetch data for {len(failed_symbols)} symbols: {failed_symbols}")
        
        if all_data:
            # Combine all data
            combined_df = pd.concat(all_data, ignore_index=True)
            successful_symbols = len(all_data)
            logger.info(f"✅ Successfully fetched data for {successful_symbols}/{len(NIFTY100_SYMBOLS)} stocks")
            logger.info(f"📈 Total records: {len(combined_df)}")
            return combined_df
        else:
            logger.error("❌ No data was fetched for any symbol")
            return None
    
    def save_data(self, df, filename):
        """Save data to CSV file"""
        try:
            # Get the directory of the current script
            script_dir = os.path.dirname(os.path.abspath(__file__))
            output_dir = os.path.join(script_dir, 'output')
            
            # Ensure the output directory exists
            os.makedirs(output_dir, exist_ok=True)
            
            filepath = os.path.join(output_dir, filename)
            df.to_csv(filepath, index=False)
            logger.info(f"Data saved to {filepath}")
            
        except Exception as e:
            logger.error(f"Error saving data: {e}")
            raise

def main():
    """Main function"""
    try:
        # Configuration - loaded from centralized config
        API_KEY, _ = get_kite_credentials()
        logger.info(f"🔑 Using API Key: {API_KEY[:10]}... (from kite_config.py)")
        
        # Load access token
        access_token = load_access_token()
        logger.info("Access token loaded successfully")
        
        # Date range: From 1st Jan 2018 to current date (will require chunking for most symbols)
        from_date = datetime(2015, 1, 1).date()
        to_date = datetime.now().date()
        
        # Calculate total days to show if chunking will be needed
        total_days = (to_date - from_date).days
        logger.info(f"📅 Fetching data from {from_date} to {to_date}")
        logger.info(f"📊 Total days: {total_days} (chunking {'required' if total_days > 1900 else 'not required'})")
        
        # Initialize data fetcher
        fetcher = NIFTY50DataFetcher(API_KEY, access_token)
        
        # Fetch all data
        all_data = fetcher.fetch_all_nifty50_data(from_date, to_date)
        
        if all_data is not None and not all_data.empty:
            # Save data
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            # filename = f"nifty50_historical_data_{timestamp}.csv"
            filename = f"nifty50_historical_data.csv"
            fetcher.save_data(all_data, filename)
            
            # Display some statistics
            logger.info("\n" + "="*50)
            logger.info("📈 DATA SUMMARY")
            logger.info("="*50)
            logger.info(f"Total records: {len(all_data):,}")
            logger.info(f"Unique symbols: {all_data['symbol'].nunique()}")
            logger.info(f"Date range: {all_data['date'].min()} to {all_data['date'].max()}")
            logger.info(f"Average records per symbol: {len(all_data) // all_data['symbol'].nunique():,}")
            
            # Show sample of calculated metrics
            sample_data = all_data[all_data['symbol'] == 'RELIANCE'].tail(5)
            if not sample_data.empty:
                logger.info(f"\n📊 Sample data for RELIANCE (last 5 days):")
                for _, row in sample_data.iterrows():
                    rsi_str = f"RSI {row['RSI']:.1f}" if pd.notna(row['RSI']) else "RSI N/A"
                    supertrend_str = f"ST ₹{row['supertrend']:.2f}" if pd.notna(row['supertrend']) else "ST N/A"
                    st_dir = "↑" if pd.notna(row['supertrend_direction']) and row['supertrend_direction'] == 1 else "↓" if pd.notna(row['supertrend_direction']) else "?"
                    logger.info(f"📅 {row['date']}: Close ₹{row['close']:.2f} | "
                              f"10D avg ₹{row['avg_10_day_close']:.2f} | "
                              f"20D avg ₹{row['avg_20_day_close']:.2f} | "
                              f"50D avg ₹{row['avg_50_day_close']:.2f} | "
                              f"200D avg ₹{row['avg_200_day_close']:.2f} | "
                              f"52W H/L ₹{row['52_week_high']:.2f}/₹{row['52_week_low']:.2f} | "
                              f"{rsi_str} | {supertrend_str} {st_dir}")
            
            logger.info(f"\n✅ Data processing completed successfully!")
            logger.info(f"💾 Data saved to trading/output/{filename}")
            
        else:
            logger.error("❌ Failed to fetch any data")
            
    except Exception as e:
        logger.error(f"❌ Error in main execution: {e}")
        raise

if __name__ == "__main__":
    main()
