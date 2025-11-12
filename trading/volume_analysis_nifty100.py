#!/usr/bin/env python3
"""
NIFTY 100 Volume Analysis Script

This script performs comprehensive volume analysis for NIFTY 100 stocks using 15-minute
historical data. It analyzes volume distribution across price levels with dynamic price
windows based on the stock's price range.

Price Window Logic:
- Fixed 5 rupee window for all price levels
- All prices are bucketed into 5 rupee intervals

Features:
1. Volume aggregation at each price level
2. Dynamic price windows based on stock price
3. Volume-weighted average price (VWAP) analysis
4. Support/resistance level identification based on volume
5. Price distribution analysis
6. Export to parquet format for efficient storage and fast loading

Output Files:
- volume_analysis_complete.parquet: All volume distributions for all symbols
- volume_analysis_summary.parquet: Summary statistics per symbol
- analysis_metadata.json: Analysis configuration and metadata

Usage:
    python3 volume_analysis_nifty100.py
    
Note: This script reads from output/nifty100_15min_historical_data.parquet
      Run generate_15min_historical_data.py first to generate this file.
"""

import pandas as pd
import numpy as np
import logging
from pathlib import Path
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Optional
import sys
import warnings
from collections import defaultdict

# Suppress warnings
warnings.filterwarnings('ignore')

# Import existing utilities
try:
    # Try importing from trading_utils, but allow fallback
    try:
        from trading_utils import NIFTY100_SYMBOLS as IMPORTED_SYMBOLS
        # If the list seems incomplete (< 50 symbols), use our full list
        if len(IMPORTED_SYMBOLS) < 50:
            logger = logging.getLogger(__name__)
            logger.warning(f"trading_utils.NIFTY100_SYMBOLS has only {len(IMPORTED_SYMBOLS)} symbols. Using built-in list.")
            raise ImportError("Symbol list too small")
        NIFTY100_SYMBOLS = IMPORTED_SYMBOLS
    except (ImportError, Exception):
        # Use built-in list as fallback
        NIFTY100_SYMBOLS = [
            "ABB", "ADANIENT", "ADANIPORTS", "APOLLOHOSP", "ASIANPAINT",
            "AXISBANK", "BAJAJ-AUTO", "BAJFINANCE", "BAJAJFINSV", "BPCL",
            # Add more as needed - this is just for demonstration
        ]
    from instruments_utils import InstrumentsManager
except ImportError as e:
    print(f"Error importing utilities: {e}")
    print("Make sure instruments_utils.py is in the same directory")
    # Define minimal symbol list for standalone operation
    NIFTY100_SYMBOLS = [
        "ABB", "RELIANCE", "TCS", "INFY", "HDFC",  # Common symbols for testing
    ]

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('volume_analysis.log', mode='w'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ==============================================================================
# CONFIGURATION
# ==============================================================================

class VolumeAnalysisConfig:
    """Configuration for volume analysis"""
    
    # Data file path - combined parquet file for all symbols
    INTRADAY_DATA_FILE = "output/nifty100_15min_historical_data.parquet"
    
    # Analysis parameters
    START_DATE = datetime(2016, 1, 1).date()
    END_DATE = datetime(2025, 10, 17).date()
    
    # Output directory
    OUTPUT_DIR = "volume_analysis_results"
    
    # Volume analysis thresholds
    HIGH_VOLUME_PERCENTILE = 80  # Top 20% volume levels considered "high volume"
    SUPPORT_RESISTANCE_MIN_VOLUME_RATIO = 1.5  # Min ratio to avg volume for S/R levels

# ==============================================================================
# PRICE WINDOW CALCULATOR
# ==============================================================================

def calculate_price_window(price: float) -> float:
    """
    Calculate fixed price window for all stock prices.
    
    Returns a fixed 5 rupee window for all price levels.
    
    Args:
        price: Stock price in rupees (not used, kept for compatibility)
    
    Returns:
        Fixed price window size of 5 rupees
    """
    return 5.0

def round_price_to_window(price: float) -> float:
    """
    Round price to its appropriate window bucket.
    
    Args:
        price: Stock price in rupees
    
    Returns:
        Rounded price (lower bound of the window)
    """
    window_size = calculate_price_window(price)
    return (price // window_size) * window_size

# ==============================================================================
# VOLUME ANALYZER
# ==============================================================================

class VolumeAnalyzer:
    """
    Comprehensive volume analysis for NIFTY 100 stocks
    """
    
    def __init__(self, config: VolumeAnalysisConfig = None):
        self.config = config or VolumeAnalysisConfig()
        self.data = None
        self.results = {}
        
        # Create output directory
        Path(self.config.OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
        
        logger.info("Volume Analyzer initialized")
    
    def load_data(self) -> pd.DataFrame:
        """Load 15-minute historical data from combined parquet file"""
        logger.info("Loading 15-minute historical data from parquet file...")
        
        try:
            data_file = Path(self.config.INTRADAY_DATA_FILE)
            if not data_file.exists():
                logger.error(f"Data file not found: {data_file}")
                logger.info(f"Please run generate_15min_historical_data.py first to generate the data file")
                return pd.DataFrame()
            
            # Load data
            logger.info(f"Reading from: {data_file}")
            df = pd.read_parquet(data_file)
            logger.info(f"Loaded {len(df):,} total records")
            
            # Ensure symbol column exists
            if 'symbol' not in df.columns:
                logger.error("Symbol column not found in data file")
                return pd.DataFrame()
            
            # Convert date column if needed
            if 'date' in df.columns:
                if df['date'].dtype == 'object' or str(df['date'].dtype).startswith('datetime'):
                    df['date'] = pd.to_datetime(df['date']).dt.date
            
            # Filter by date range
            if 'date' in df.columns:
                date_filter = (
                    (df['date'] >= self.config.START_DATE) &
                    (df['date'] <= self.config.END_DATE)
                )
                df = df[date_filter].copy()
                logger.info(f"Filtered to {len(df):,} records within date range ({self.config.START_DATE} to {self.config.END_DATE})")
            
            # Filter for NIFTY100 symbols if the list is available
            if NIFTY100_SYMBOLS:
                available_symbols = df['symbol'].unique()
                nifty100_in_data = [s for s in NIFTY100_SYMBOLS if s in available_symbols]
                
                if nifty100_in_data:
                    df = df[df['symbol'].isin(nifty100_in_data)].copy()
                    logger.info(f"Filtered to NIFTY100 symbols: {len(nifty100_in_data)} symbols found")
                    
                    missing_symbols = [s for s in NIFTY100_SYMBOLS if s not in available_symbols]
                    if missing_symbols and len(missing_symbols) < 20:  # Only show if not too many
                        logger.warning(f"Missing symbols: {', '.join(missing_symbols)}")
                else:
                    logger.warning("No NIFTY100 symbols found in data, using all symbols")
            
            # Ensure required columns exist
            required_columns = ['symbol', 'close', 'volume']
            missing_columns = [col for col in required_columns if col not in df.columns]
            if missing_columns:
                logger.error(f"Missing required columns: {missing_columns}")
                logger.info(f"Available columns: {list(df.columns)}")
                return pd.DataFrame()
            
            logger.info(f"Date range: {df['date'].min() if 'date' in df.columns else 'N/A'} to {df['date'].max() if 'date' in df.columns else 'N/A'}")
            logger.info(f"Symbols: {df['symbol'].nunique()} stocks")
            logger.info(f"Total data points: {len(df):,}")
            
            self.data = df
            return df
            
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return pd.DataFrame()
    
    def analyze_symbol_volume(self, symbol: str) -> Dict:
        """
        Perform comprehensive volume analysis for a single symbol.
        
        Args:
            symbol: Stock symbol to analyze
        
        Returns:
            Dictionary containing volume analysis results
        """
        try:
            # Get symbol data
            symbol_data = self.data[self.data['symbol'] == symbol].copy()
            
            if symbol_data.empty:
                logger.warning(f"No data found for {symbol}")
                return {}
            
            # Calculate price windows and round prices
            symbol_data['price_window_size'] = symbol_data['close'].apply(calculate_price_window)
            symbol_data['price_bucket'] = symbol_data['close'].apply(round_price_to_window)
            
            # Aggregate volume by price bucket
            volume_by_price = symbol_data.groupby('price_bucket').agg({
                'volume': 'sum',
                'close': ['count', 'mean', 'min', 'max']
            }).reset_index()
            
            # Flatten column names
            volume_by_price.columns = ['price_bucket', 'total_volume', 'num_occurrences', 
                                       'avg_price', 'min_price', 'max_price']
            
            # Sort by price
            volume_by_price = volume_by_price.sort_values('price_bucket').reset_index(drop=True)
            
            # Calculate statistics
            total_volume = symbol_data['volume'].sum()
            avg_volume_per_bucket = volume_by_price['total_volume'].mean()
            
            # Calculate volume percentage for each price bucket
            volume_by_price['volume_percent'] = (
                volume_by_price['total_volume'] / total_volume * 100
            )
            
            # Calculate cumulative volume percentage
            volume_by_price['cumulative_volume_percent'] = (
                volume_by_price['volume_percent'].cumsum()
            )
            
            # Identify high volume price levels (potential support/resistance)
            high_volume_threshold = volume_by_price['total_volume'].quantile(
                self.config.HIGH_VOLUME_PERCENTILE / 100
            )
            volume_by_price['is_high_volume'] = (
                volume_by_price['total_volume'] >= high_volume_threshold
            )
            
            # Identify potential support/resistance levels
            sr_threshold = avg_volume_per_bucket * self.config.SUPPORT_RESISTANCE_MIN_VOLUME_RATIO
            volume_by_price['is_support_resistance'] = (
                volume_by_price['total_volume'] >= sr_threshold
            )
            
            # Calculate additional metrics
            price_range = symbol_data['close'].max() - symbol_data['close'].min()
            current_price = symbol_data['close'].iloc[-1]
            avg_price = symbol_data['close'].mean()
            
            # Calculate VWAP (Volume Weighted Average Price)
            vwap = (symbol_data['close'] * symbol_data['volume']).sum() / total_volume
            
            # Identify price levels with highest volume
            top_volume_levels = volume_by_price.nlargest(10, 'total_volume')[
                ['price_bucket', 'total_volume', 'volume_percent', 'num_occurrences']
            ].to_dict('records')
            
            # Calculate price distribution
            price_quantiles = symbol_data['close'].quantile([0.25, 0.5, 0.75]).to_dict()
            
            # Create results dictionary
            results = {
                'symbol': symbol,
                'total_volume': int(total_volume),
                'total_data_points': len(symbol_data),
                'unique_price_buckets': len(volume_by_price),
                'price_range': round(price_range, 2),
                'min_price': round(symbol_data['close'].min(), 2),
                'max_price': round(symbol_data['close'].max(), 2),
                'current_price': round(current_price, 2),
                'avg_price': round(avg_price, 2),
                'vwap': round(vwap, 2),
                'price_quantiles': {k: round(v, 2) for k, v in price_quantiles.items()},
                'top_volume_levels': top_volume_levels,
                'volume_distribution': volume_by_price.to_dict('records'),
                'high_volume_levels': volume_by_price[
                    volume_by_price['is_high_volume']
                ]['price_bucket'].tolist(),
                'support_resistance_levels': volume_by_price[
                    volume_by_price['is_support_resistance']
                ]['price_bucket'].tolist()
            }
            
            logger.info(f"✅ {symbol}: Analyzed {len(symbol_data):,} data points across "
                       f"{len(volume_by_price)} price buckets")
            
            return results
            
        except Exception as e:
            logger.error(f"Error analyzing {symbol}: {e}")
            return {}
    
    def analyze_all_symbols(self) -> Dict[str, Dict]:
        """
        Analyze volume distribution for all NIFTY 100 symbols.
        
        Returns:
            Dictionary mapping symbol to analysis results
        """
        logger.info(f"Starting volume analysis for {len(NIFTY100_SYMBOLS)} symbols...")
        
        results = {}
        successful = 0
        failed = 0
        
        for idx, symbol in enumerate(NIFTY100_SYMBOLS, 1):
            logger.info(f"[{idx}/{len(NIFTY100_SYMBOLS)}] Analyzing {symbol}...")
            
            try:
                symbol_results = self.analyze_symbol_volume(symbol)
                
                if symbol_results:
                    results[symbol] = symbol_results
                    successful += 1
                else:
                    failed += 1
                    logger.warning(f"No results for {symbol}")
                    
            except Exception as e:
                logger.error(f"Failed to analyze {symbol}: {e}")
                failed += 1
        
        logger.info(f"\n{'='*70}")
        logger.info(f"Volume Analysis Complete!")
        logger.info(f"Successfully analyzed: {successful} symbols")
        logger.info(f"Failed: {failed} symbols")
        logger.info(f"{'='*70}\n")
        
        self.results = results
        return results
    
    def generate_summary_report(self) -> pd.DataFrame:
        """
        Generate summary report across all symbols.
        
        Returns:
            DataFrame with summary statistics for each symbol
        """
        logger.info("Generating summary report...")
        
        if not self.results:
            logger.warning("No results available for summary report")
            return pd.DataFrame()
        
        summary_data = []
        
        for symbol, data in self.results.items():
            summary_data.append({
                'symbol': symbol,
                'total_volume': data.get('total_volume', 0),
                'total_data_points': data.get('total_data_points', 0),
                'unique_price_buckets': data.get('unique_price_buckets', 0),
                'price_range': data.get('price_range', 0),
                'min_price': data.get('min_price', 0),
                'max_price': data.get('max_price', 0),
                'current_price': data.get('current_price', 0),
                'avg_price': data.get('avg_price', 0),
                'vwap': data.get('vwap', 0),
                'price_q25': data.get('price_quantiles', {}).get(0.25, 0),
                'price_median': data.get('price_quantiles', {}).get(0.5, 0),
                'price_q75': data.get('price_quantiles', {}).get(0.75, 0),
                'num_high_volume_levels': len(data.get('high_volume_levels', [])),
                'num_support_resistance_levels': len(data.get('support_resistance_levels', []))
            })
        
        summary_df = pd.DataFrame(summary_data)
        summary_df = summary_df.sort_values('total_volume', ascending=False).reset_index(drop=True)
        
        logger.info(f"Generated summary report for {len(summary_df)} symbols")
        
        return summary_df
    
    def save_results(self):
        """Save all analysis results to a single parquet file"""
        logger.info("Saving results to parquet file...")
        
        try:
            # Prepare all data in a single structure
            all_distributions = []
            
            # Collect volume distributions for all symbols
            for symbol, data in self.results.items():
                if 'volume_distribution' in data:
                    for record in data['volume_distribution']:
                        # Add symbol to each record
                        record_with_symbol = {'symbol': symbol}
                        record_with_symbol.update(record)
                        all_distributions.append(record_with_symbol)
            
            # Create main DataFrame with all volume distributions
            if all_distributions:
                main_df = pd.DataFrame(all_distributions)
                
                # Optimize data types for smaller file size
                main_df['symbol'] = main_df['symbol'].astype('category')
                main_df['price_bucket'] = main_df['price_bucket'].astype('float32')
                main_df['total_volume'] = main_df['total_volume'].astype('int64')
                main_df['num_occurrences'] = main_df['num_occurrences'].astype('int32')
                main_df['avg_price'] = main_df['avg_price'].astype('float32')
                main_df['min_price'] = main_df['min_price'].astype('float32')
                main_df['max_price'] = main_df['max_price'].astype('float32')
                main_df['volume_percent'] = main_df['volume_percent'].astype('float32')
                main_df['cumulative_volume_percent'] = main_df['cumulative_volume_percent'].astype('float32')
                main_df['is_high_volume'] = main_df['is_high_volume'].astype('bool')
                main_df['is_support_resistance'] = main_df['is_support_resistance'].astype('bool')
                
                # Save to parquet with compression
                parquet_file = Path(self.config.OUTPUT_DIR) / "volume_analysis_complete.parquet"
                main_df.to_parquet(
                    parquet_file, 
                    engine='pyarrow',
                    compression='snappy',
                    index=False
                )
                logger.info(f"✅ Saved complete volume analysis: {parquet_file}")
                logger.info(f"   Total records: {len(main_df):,}")
                logger.info(f"   File size: {parquet_file.stat().st_size / (1024*1024):.2f} MB")
            
            # Also save summary as parquet for quick reference
            summary_df = self.generate_summary_report()
            if not summary_df.empty:
                # Optimize summary data types
                summary_df['symbol'] = summary_df['symbol'].astype('category')
                summary_df['total_volume'] = summary_df['total_volume'].astype('int64')
                summary_df['total_data_points'] = summary_df['total_data_points'].astype('int32')
                summary_df['unique_price_buckets'] = summary_df['unique_price_buckets'].astype('int16')
                
                # Float columns
                float_cols = ['price_range', 'min_price', 'max_price', 'current_price', 
                             'avg_price', 'vwap', 'price_q25', 'price_median', 'price_q75']
                for col in float_cols:
                    summary_df[col] = summary_df[col].astype('float32')
                
                summary_df['num_high_volume_levels'] = summary_df['num_high_volume_levels'].astype('int16')
                summary_df['num_support_resistance_levels'] = summary_df['num_support_resistance_levels'].astype('int16')
                
                summary_file = Path(self.config.OUTPUT_DIR) / "volume_analysis_summary.parquet"
                summary_df.to_parquet(
                    summary_file,
                    engine='pyarrow',
                    compression='snappy',
                    index=False
                )
                logger.info(f"✅ Saved summary report: {summary_file}")
                logger.info(f"   File size: {summary_file.stat().st_size / 1024:.2f} KB")
            
            # Save metadata as JSON for quick reference
            import json
            metadata = {
                'analysis_date': datetime.now().isoformat(),
                'start_date': str(self.config.START_DATE),
                'end_date': str(self.config.END_DATE),
                'total_symbols': len(self.results),
                'total_records': len(all_distributions) if all_distributions else 0,
                'symbols_analyzed': list(self.results.keys()),
                'high_volume_percentile': self.config.HIGH_VOLUME_PERCENTILE,
                'support_resistance_ratio': self.config.SUPPORT_RESISTANCE_MIN_VOLUME_RATIO
            }
            
            metadata_file = Path(self.config.OUTPUT_DIR) / "analysis_metadata.json"
            with open(metadata_file, 'w') as f:
                json.dump(metadata, f, indent=2)
            logger.info(f"✅ Saved metadata: {metadata_file}")
            
            logger.info(f"\n{'='*70}")
            logger.info(f"All results saved to: {self.config.OUTPUT_DIR}/")
            logger.info(f"Files: volume_analysis_complete.parquet, volume_analysis_summary.parquet, analysis_metadata.json")
            logger.info(f"{'='*70}\n")
            
        except Exception as e:
            logger.error(f"Error saving results: {e}")
    
    def print_symbol_report(self, symbol: str):
        """
        Print detailed report for a specific symbol.
        
        Args:
            symbol: Stock symbol to report on
        """
        if symbol not in self.results:
            logger.warning(f"No results available for {symbol}")
            return
        
        data = self.results[symbol]
        
        print(f"\n{'='*70}")
        print(f"VOLUME ANALYSIS REPORT: {symbol}")
        print(f"{'='*70}")
        print(f"\n📊 Overall Statistics:")
        print(f"  Total Volume: {data['total_volume']:,}")
        print(f"  Total Data Points: {data['total_data_points']:,}")
        print(f"  Unique Price Buckets: {data['unique_price_buckets']}")
        print(f"\n💰 Price Information:")
        print(f"  Current Price: ₹{data['current_price']:.2f}")
        print(f"  Price Range: ₹{data['min_price']:.2f} - ₹{data['max_price']:.2f} (Range: ₹{data['price_range']:.2f})")
        print(f"  Average Price: ₹{data['avg_price']:.2f}")
        print(f"  VWAP: ₹{data['vwap']:.2f}")
        print(f"  Quartiles: Q1=₹{data['price_quantiles'][0.25]:.2f}, Median=₹{data['price_quantiles'][0.5]:.2f}, Q3=₹{data['price_quantiles'][0.75]:.2f}")
        print(f"\n🔥 Top 10 Volume Price Levels:")
        for idx, level in enumerate(data['top_volume_levels'], 1):
            print(f"  {idx:2d}. ₹{level['price_bucket']:.2f}: {level['total_volume']:,} volume "
                  f"({level['volume_percent']:.2f}%) - {level['num_occurrences']} occurrences")
        
        print(f"\n📈 Support/Resistance Levels ({len(data['support_resistance_levels'])} identified):")
        if data['support_resistance_levels']:
            sr_prices = sorted(data['support_resistance_levels'])
            print(f"  {', '.join([f'₹{p:.2f}' for p in sr_prices[:10]])}")
            if len(sr_prices) > 10:
                print(f"  ... and {len(sr_prices) - 10} more levels")
        else:
            print("  No significant levels identified")
        
        print(f"\n{'='*70}\n")
    
    def run_complete_analysis(self):
        """Run complete volume analysis workflow"""
        start_time = datetime.now()
        logger.info("Starting complete volume analysis workflow...")
        
        # Load data
        self.load_data()
        if self.data is None or self.data.empty:
            logger.error("Failed to load data. Exiting.")
            return
        
        # Analyze all symbols
        self.analyze_all_symbols()
        
        # Save results
        self.save_results()
        
        # Print summary statistics
        summary_df = self.generate_summary_report()
        if not summary_df.empty:
            print(f"\n{'='*70}")
            print("TOP 10 STOCKS BY VOLUME")
            print(f"{'='*70}")
            print(summary_df.head(10).to_string(index=False))
            print(f"{'='*70}\n")
        
        # Print sample detailed report for top volume stock
        if self.results:
            top_symbol = summary_df.iloc[0]['symbol']
            self.print_symbol_report(top_symbol)
        
        # Calculate execution time
        end_time = datetime.now()
        execution_time = (end_time - start_time).total_seconds()
        
        logger.info(f"\n{'='*70}")
        logger.info(f"Volume Analysis Complete!")
        logger.info(f"Total execution time: {execution_time:.2f} seconds ({execution_time/60:.2f} minutes)")
        logger.info(f"Results saved to: {self.config.OUTPUT_DIR}/")
        logger.info(f"{'='*70}\n")

# ==============================================================================
# MAIN EXECUTION
# ==============================================================================

def main():
    """Main execution function"""
    print(f"\n{'='*70}")
    print("NIFTY 100 VOLUME ANALYSIS")
    print(f"{'='*70}\n")
    
    # Create analyzer
    analyzer = VolumeAnalyzer()
    
    # Run complete analysis
    analyzer.run_complete_analysis()
    
    print("\n✅ Analysis complete! Check the volume_analysis_results/ directory for output files.")
    print("   📦 volume_analysis_complete.parquet - All volume distributions")
    print("   📊 volume_analysis_summary.parquet - Summary statistics")
    print("   📝 analysis_metadata.json - Analysis metadata")

if __name__ == "__main__":
    main()
