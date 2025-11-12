#!/usr/bin/env python3
"""
Quick Volume Analysis Report Generator

Generates a quick text-based report for any stock symbol.
Useful for command-line analysis and integration with trading scripts.

Note: Uses the parquet output from volume_analysis_nifty100.py
"""

import pandas as pd
from pathlib import Path
import sys

RESULTS_DIR = "volume_analysis_results"

def generate_quick_report(symbol: str):
    """Generate a quick volume analysis report for a symbol"""
    
    # Load data from parquet files
    summary_file = Path(RESULTS_DIR) / "volume_analysis_summary.parquet"
    complete_file = Path(RESULTS_DIR) / "volume_analysis_complete.parquet"
    
    if not summary_file.exists():
        print(f"❌ Error: Summary file not found: {summary_file}")
        print(f"   Run volume_analysis_nifty100.py first.")
        return
    
    if not complete_file.exists():
        print(f"❌ Error: Complete data file not found: {complete_file}")
        print(f"   Run volume_analysis_nifty100.py first.")
        return
    
    try:
        # Load summary
        summary_df = pd.read_parquet(summary_file)
        stock_summary = summary_df[summary_df['symbol'] == symbol]
        
        if stock_summary.empty:
            print(f"❌ Error: {symbol} not found in summary")
            print(f"   Available symbols: {', '.join(sorted(summary_df['symbol'].unique()))}")
            return
        
        stock_data = stock_summary.iloc[0]
        
        # Load detailed distribution for this symbol
        dist_df = pd.read_parquet(complete_file)
        dist_df = dist_df[dist_df['symbol'] == symbol]
        
        if dist_df.empty:
            print(f"❌ Error: No detailed data found for {symbol}")
            return
        
    except Exception as e:
        print(f"❌ Error loading data: {e}")
        return
    
    # Generate report
    print(f"\n{'='*70}")
    print(f"QUICK VOLUME REPORT: {symbol}")
    print(f"{'='*70}")
    
    # Price info
    print(f"\n💰 Price Information:")
    print(f"  Current: ₹{stock_data['current_price']:.2f}")
    print(f"  Range: ₹{stock_data['min_price']:.2f} - ₹{stock_data['max_price']:.2f}")
    print(f"  VWAP: ₹{stock_data['vwap']:.2f}")
    
    # VWAP analysis
    vwap_diff_pct = ((stock_data['current_price'] - stock_data['vwap']) / stock_data['vwap']) * 100
    if vwap_diff_pct > 0:
        print(f"  Status: {vwap_diff_pct:.1f}% ABOVE VWAP ⬆️")
    else:
        print(f"  Status: {abs(vwap_diff_pct):.1f}% BELOW VWAP ⬇️")
    
    # Volume info
    print(f"\n📊 Volume Statistics:")
    print(f"  Total Volume: {stock_data['total_volume']:,.0f}")
    print(f"  Data Points: {stock_data['total_data_points']:,.0f}")
    print(f"  Price Buckets: {stock_data['unique_price_buckets']}")
    
    # Support levels (top 3 below current price)
    support = dist_df[
        (dist_df['is_support_resistance'] == True) & 
        (dist_df['price_bucket'] < stock_data['current_price'])
    ].nlargest(3, 'total_volume')
    
    print(f"\n📉 Key Support Levels:")
    if not support.empty:
        for idx, row in support.iterrows():
            distance = stock_data['current_price'] - row['price_bucket']
            distance_pct = (distance / stock_data['current_price']) * 100
            print(f"  ₹{row['price_bucket']:.2f} (−₹{distance:.2f}, {distance_pct:.1f}% down)")
    else:
        print("  No support levels identified")
    
    # Resistance levels (top 3 above current price)
    resistance = dist_df[
        (dist_df['is_support_resistance'] == True) & 
        (dist_df['price_bucket'] > stock_data['current_price'])
    ].nsmallest(3, 'price_bucket')
    
    print(f"\n📈 Key Resistance Levels:")
    if not resistance.empty:
        for idx, row in resistance.iterrows():
            distance = row['price_bucket'] - stock_data['current_price']
            distance_pct = (distance / stock_data['current_price']) * 100
            print(f"  ₹{row['price_bucket']:.2f} (+₹{distance:.2f}, {distance_pct:.1f}% up)")
    else:
        print("  No resistance levels identified")
    
    # Top 3 volume levels
    top_volume = dist_df.nlargest(3, 'total_volume')
    print(f"\n🔥 Highest Volume Price Levels:")
    for idx, row in top_volume.iterrows():
        print(f"  ₹{row['price_bucket']:.2f}: {row['total_volume']:,.0f} "
              f"({row['volume_percent']:.2f}%)")
    
    print(f"\n{'='*70}\n")

def main():
    """Main function"""
    if len(sys.argv) != 2:
        print("\nUsage: python3 quick_volume_report.py <SYMBOL>")
        print("\nExample:")
        print("  python3 quick_volume_report.py RELIANCE")
        print("  python3 quick_volume_report.py TCS")
        print("\nAvailable symbols: All NIFTY 100 stocks")
        sys.exit(1)
    
    symbol = sys.argv[1].upper()
    generate_quick_report(symbol)

if __name__ == "__main__":
    main()
