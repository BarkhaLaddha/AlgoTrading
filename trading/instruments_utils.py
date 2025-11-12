#!/usr/bin/env python3
"""
Common Instruments Utility Class

This module provides a shared utility class for loading and retrieving instrument tokens
from the instruments.csv file. This class can be used by both the trading simulator
and historical data fetcher to avoid API calls for instrument token lookup.
"""

import pandas as pd
import logging
from typing import Optional, Dict
import os

logger = logging.getLogger(__name__)

class InstrumentsManager:
    """
    A utility class to manage instruments data loaded from CSV file.
    Provides fast lookup of instrument tokens for trading symbols.
    """
    
    def __init__(self, csv_file_path: str = "instruments.csv"):
        """
        Initialize the InstrumentsManager with a CSV file path.
        
        Args:
            csv_file_path: Path to the instruments.csv file
        """
        self.csv_file_path = csv_file_path
        self._instruments_df = None
        self._token_cache = {}  # Cache for fast lookups
        
    def load_instruments_from_csv(self, symbols: Optional[list] = None) -> Dict[str, int]:
        """
        Load instruments from CSV file and create a token lookup dictionary.
        
        Args:
            symbols: Optional list of symbols to filter for (e.g., NIFTY 50 symbols)
                    If None, loads all instruments
        
        Returns:
            Dictionary mapping symbol -> instrument_token for filtered symbols
        """
        try:
            if not os.path.exists(self.csv_file_path):
                logger.error(f"Instruments CSV file not found: {self.csv_file_path}")
                return {}
            
            logger.info(f"Loading instruments from {self.csv_file_path}")
            
            # Load CSV file
            self._instruments_df = pd.read_csv(self.csv_file_path)
            logger.info(f"Loaded {len(self._instruments_df)} total instruments from CSV")
            
            # Filter for NSE EQ instruments only
            nse_eq_instruments = self._instruments_df[
                (self._instruments_df['exchange'] == 'NSE') & 
                (self._instruments_df['instrument_type'] == 'EQ')
            ].copy()
            
            logger.info(f"Found {len(nse_eq_instruments)} NSE EQ instruments")
            
            # Create token lookup dictionary
            token_dict = {}
            missing_symbols = []
            
            if symbols:
                # Filter for specific symbols only
                for symbol in symbols:
                    matching = nse_eq_instruments[
                        nse_eq_instruments['tradingsymbol'] == symbol
                    ]
                    
                    if not matching.empty:
                        token_dict[symbol] = int(matching.iloc[0]['instrument_token'])
                        logger.debug(f"Mapped {symbol} -> {token_dict[symbol]}")
                    else:
                        missing_symbols.append(symbol)
                        logger.warning(f"Symbol {symbol} not found in instruments CSV")
                
                if missing_symbols:
                    logger.warning(f"Missing symbols: {missing_symbols}")
                
                logger.info(f"Successfully mapped {len(token_dict)} out of {len(symbols)} requested symbols")
            else:
                # Load all NSE EQ instruments
                for _, row in nse_eq_instruments.iterrows():
                    symbol = row['tradingsymbol']
                    token = int(row['instrument_token'])
                    token_dict[symbol] = token
                
                logger.info(f"Loaded {len(token_dict)} NSE EQ instrument tokens")
            
            # Cache the results
            self._token_cache = token_dict
            
            return token_dict
            
        except Exception as e:
            logger.error(f"Error loading instruments from CSV: {e}")
            return {}
    
    def get_instrument_token(self, symbol: str) -> Optional[int]:
        """
        Get instrument token for a given symbol.
        
        Args:
            symbol: Trading symbol (e.g., 'RELIANCE', 'TCS')
        
        Returns:
            Instrument token as integer, or None if not found
        """
        if symbol in self._token_cache:
            return self._token_cache[symbol]
        
        # If not in cache and we have the DataFrame, try to find it
        if self._instruments_df is not None:
            matching = self._instruments_df[
                (self._instruments_df['tradingsymbol'] == symbol) & 
                (self._instruments_df['exchange'] == 'NSE') & 
                (self._instruments_df['instrument_type'] == 'EQ')
            ]
            
            if not matching.empty:
                token = int(matching.iloc[0]['instrument_token'])
                self._token_cache[symbol] = token  # Cache it for next time
                return token
        
        logger.warning(f"Instrument token not found for symbol: {symbol}")
        return None
    
    def get_symbols_with_tokens(self) -> Dict[str, int]:
        """
        Get all cached symbol -> token mappings.
        
        Returns:
            Dictionary of symbol -> instrument_token mappings
        """
        return self._token_cache.copy()
    
    def has_symbol(self, symbol: str) -> bool:
        """
        Check if a symbol exists in the loaded instruments.
        
        Args:
            symbol: Trading symbol to check
        
        Returns:
            True if symbol exists, False otherwise
        """
        return symbol in self._token_cache or (
            self._instruments_df is not None and 
            not self._instruments_df[
                (self._instruments_df['tradingsymbol'] == symbol) & 
                (self._instruments_df['exchange'] == 'NSE') & 
                (self._instruments_df['instrument_type'] == 'EQ')
            ].empty
        )
    
    def reload_instruments(self, symbols: Optional[list] = None) -> Dict[str, int]:
        """
        Reload instruments from CSV file.
        
        Args:
            symbols: Optional list of symbols to filter for
        
        Returns:
            Updated dictionary mapping symbol -> instrument_token
        """
        self._token_cache.clear()
        self._instruments_df = None
        return self.load_instruments_from_csv(symbols)
