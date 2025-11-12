#!/usr/bin/env python3
"""
Trading Utils - Common utility functions and constants for trading scripts

This module contains shared utility functions and constants used across multiple trading scripts.

Note: API credentials are now managed by kite_config.py for centralized configuration.
"""

import os
import logging

logger = logging.getLogger(__name__)

# NIFTY 100 Stock Symbols - Centralized list used across all trading scripts
NIFTY100_SYMBOLS = [
    "ABB", "ADANIENSOL", "ADANIENT", "ADANIGREEN", "ADANIPORTS", "ADANIPOWER", "AMBUJACEM", 
    "APOLLOHOSP", "ASIANPAINT", "DMART", "AXISBANK", "BAJAJ-AUTO", "BAJFINANCE", "BAJAJFINSV", 
    "BAJAJHLDNG", "BAJAJHFL", "BANKBARODA", "BEL", "BPCL", "BHARTIARTL", "BOSCHLTD", "BRITANNIA", 
    "CGPOWER", "CANBK", "CHOLAFIN", "CIPLA", "COALINDIA", "DLF", "DIVISLAB", "DRREDDY", 
    "EICHERMOT", "ETERNAL", "GAIL", "GODREJCP", "GRASIM", "HCLTECH", "HDFCBANK", 
    "HDFCLIFE", "HAVELLS", "HINDALCO", "HAL", "HINDUNILVR", "HINDZINC", "HYUNDAI", "ICICIBANK", 
    "ICICIGI", "ITC", "INDHOTEL", "IOC", "IRFC", "NAUKRI", "INFY", "INDIGO", "JSWENERGY", 
    "JSWSTEEL", "JINDALSTEL", "JIOFIN", "KOTAKBANK", "LTIM", "LT", "LICI", "LODHA", "M&M", 
    "MARUTI", "MAXHEALTH", "MAZDOCK", "NTPC", "NESTLEIND", "ONGC", "PIDILITIND", "PFC", 
    "POWERGRID", "PNB", "RECLTD", "RELIANCE", "SBILIFE", "MOTHERSON", "SHREECEM", "SHRIRAMFIN", 
    "ENRIN", "SIEMENS", "SOLARINDS", "SBIN", "SUNPHARMA", "TVSMOTOR", "TCS", "TATACONSUM", 
    "TATAMOTORS", "TATAPOWER", "TATASTEEL", "TECHM", "TITAN", "TORNTPHARM", "TRENT", 
    "ULTRACEMCO", "UNITDSPR", "VBL", "VEDL", "WIPRO", "ZYDUSLIFE"
]

# Note: load_access_token and save_access_token functions have been moved to kite_config.py
# Import from there: from kite_config import load_access_token, save_access_token

def setup_daily_transaction_logger():
    """
    Setup dedicated logger for daily transaction logging
    
    Returns:
        logging.Logger: Configured daily transaction logger
    """
    daily_tx_logger = logging.getLogger('daily_transactions')
    daily_tx_logger.setLevel(logging.INFO)
    
    # Remove existing handlers to avoid duplicates
    daily_tx_logger.handlers.clear()
    
    # Create file handler for daily transactions
    daily_tx_handler = logging.FileHandler('daily_transactions.log')
    daily_tx_handler.setLevel(logging.INFO)
    
    # Create formatter
    daily_tx_formatter = logging.Formatter('%(asctime)s - %(message)s')
    daily_tx_handler.setFormatter(daily_tx_formatter)
    
    # Add handler to logger
    daily_tx_logger.addHandler(daily_tx_handler)
    
    # Prevent propagation to root logger
    daily_tx_logger.propagate = False
    
    return daily_tx_logger

def setup_daily_summary_logger():
    """
    Setup dedicated logger for daily summary logging
    
    Returns:
        logging.Logger: Configured daily summary logger
    """
    daily_summary_logger = logging.getLogger('daily_summaries')
    daily_summary_logger.setLevel(logging.INFO)
    
    # Remove existing handlers to avoid duplicates
    daily_summary_logger.handlers.clear()
    
    # Create file handler for daily summaries
    daily_summary_handler = logging.FileHandler('daily_summaries.log')
    daily_summary_handler.setLevel(logging.INFO)
    
    # Create formatter
    daily_summary_formatter = logging.Formatter('%(asctime)s - %(message)s')
    daily_summary_handler.setFormatter(daily_summary_formatter)
    
    # Add handler to logger
    daily_summary_logger.addHandler(daily_summary_handler)
    
    # Prevent propagation to root logger
    daily_summary_logger.propagate = False
    
    return daily_summary_logger
