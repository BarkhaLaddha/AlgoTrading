#!/usr/bin/env python3
"""
NIFTY 100 Stocks Trading Simulation Script

This script:
1. Uses comprehensive NIFTY 100 historical data (2020-2025) with multiple technical indicators:
   - 10-day, 20-day, 50-day, 200-day moving averages
   - 3-day lag prices for trend analysis
   - 52-week high and low values
2. Simulates buy/sell transactions for all NIFTY 100 stocks based on specified rules
3. Logs all transactions with detailed metadata
4. Tracks portfolio performance and daily summaries for each stock

PERFORMANCE OPTIMIZATIONS:
- Uses CSV-based instrument token lookup instead of API calls for better performance
- Loads only NIFTY 100 instrument tokens from instruments.csv file
- Shared InstrumentsManager utility class for consistent token lookup across modules

TECHNICAL INDICATORS AVAILABLE:
- avg_10_day_close: 10-day moving average
- avg_20_day_close: 20-day moving average  
- avg_50_day_close: 50-day moving average
- avg_200_day_close: 200-day moving average
- close_3_days_ago: Price from 3 days ago
- 52_week_high: Highest price in last 252 trading days
- 52_week_low: Lowest price in last 252 trading days
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import os
import logging
import csv
import time
import requests
import json
from typing import Dict, List, Tuple, Optional
from collections import defaultdict, deque
from kiteconnect import KiteConnect
from instruments_utils import InstrumentsManager
from trading_utils import NIFTY100_SYMBOLS, setup_daily_transaction_logger, setup_daily_summary_logger
from kite_config import get_kite_credentials, load_access_token

# Configure logging - Main log file (overwrite mode)
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('trade_simulation_logs.log', mode='w'),  # 'w' mode to overwrite
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Try to import telegram config, fall back to defaults if not available
try:
    from telegram_config import get_telegram_config, is_telegram_configured
    telegram_config = get_telegram_config()
    TELEGRAM_BOT_TOKEN = telegram_config['bot_token']
    TELEGRAM_CHAT_ID = telegram_config['chat_id']
except ImportError:
    logger.warning("telegram_config.py not found. Using default placeholder values.")
    TELEGRAM_BOT_TOKEN = "YOUR_BOT_TOKEN_HERE"
    TELEGRAM_CHAT_ID = "YOUR_CHAT_ID_HERE"

# ==============================================================================
# CONFIGURATION CONSTANTS
# ==============================================================================
class TradingConfig:
    # Data file path
    DATA_FILE = "output/nifty50_historical_data.csv"

    # Date range - Use data from January 2016 to October 2025 (now with extended historical data)
    START_DATE = datetime(2016, 1, 1).date()
    END_DATE = datetime(2025, 10, 17).date()
    
    # Trading capital
    SEED_AMOUNT = 100000           # Fixed seed capital
    
    # Trading rules
    MAX_SINGLE_TRANSACTION = 20000  # Max amount per buy transaction
    MAX_DAILY_INVESTMENT = 60000    # Max total investment per day (3 transactions max)
    MAX_LOTS_PER_STOCK = 5           # Maximum lots allowed per stock
    PORTFOLIO_THRESHOLD_FOR_MAX_LOTS = 500000  # Portfolio value threshold to increase max lots from 5 to 10

    # Buy triggers
    PRICE_TOLERANCE_PERCENT = 3.0  # Within 3% of 50-day average
    RSI_THRESHOLD = 50.0          # RSI must cross above this value
    
    # Sell triggers
    STOP_LOSS_PERCENT = 5.0       # Trailing stop loss: Sell when price drops 5% from highest achieved price
    TAKE_PROFIT_PERCENT = 12.5    # Sell at 12.5% profit

    # 5-minute interval trading
    INTERVAL_MINUTES = 60           # Check for trades every 60 minutes
    MARKET_START_HOUR = 9          # Market starts at 9:15 AM
    MARKET_START_MINUTE = 15
    MARKET_END_HOUR = 15           # Market ends at 3:30 PM
    MARKET_END_MINUTE = 30
    
    # Kite API Configuration - loaded from centralized config
    API_KEY, API_SECRET = get_kite_credentials()
    ACCESS_TOKEN = load_access_token()  # Load from access_token.txt
    
    # Telegram Bot Configuration
    TELEGRAM_BOT_TOKEN = TELEGRAM_BOT_TOKEN  # From telegram_config.py
    TELEGRAM_CHAT_ID = TELEGRAM_CHAT_ID      # From telegram_config.py
    



class TradingSimulator:
    def __init__(self):
        """Initialize the trading simulator"""
        # Enhanced Portfolio Management - Consolidated positions with FIFO tracking
        self.consolidated_portfolio: Dict[str, Dict] = {}  # symbol -> consolidated position data
        self.position_lots: Dict[str, deque] = defaultdict(deque)  # symbol -> FIFO queue of lots
        
        # Legacy portfolio for backward compatibility (will be deprecated)
        self.portfolio: List[Dict] = []  # Active positions
        
        self.transaction_log: List[Dict] = []  # All transactions
        self.daily_summaries: List[Dict] = []  # Daily performance
        self.missed_opportunities: List[Dict] = []  # Trades missed due to daily limit
        
        # Enhanced reporting fields
        self.yearly_reports: Dict[int, Dict] = {}  # year -> annual performance data
        self.monthly_reports: Dict[str, Dict] = {}  # 'YYYY-MM' -> monthly performance data
        
        # Daily tracking - total daily investment across all stocks
        self.daily_total_investment: float = 0.0
        self.current_date = None
        
        # Cumulative P&L tracking
        self.cumulative_realized_pnl: float = 0.0
        self.cumulative_unrealized_pnl: float = 0.0
        
        # Cumulative investment tracking
        self.cumulative_invested_amount: float = 0.0
        
        # Capital management - Fixed seed amount + reinvestment capability
        self.available_capital: float = TradingConfig.SEED_AMOUNT
        self.total_capital_deployed: float = 0.0
        
        # Transaction analytics
        self.profit_transactions: List[Dict] = []
        self.loss_transactions: List[Dict] = []
        
        # Latest prices for unrealized P&L calculation
        self.latest_prices: Dict[str, float] = {}
        
        # Initialize instruments manager
        self.instruments_manager = InstrumentsManager()
        
        # Initialize Kite API
        self.kite = None
        self._initialize_kite_api()
        
        # Setup CSV logging
        self._setup_csv_logging()
        
        # Setup daily loggers
        self.daily_tx_logger = setup_daily_transaction_logger()
        self.daily_summary_logger = setup_daily_summary_logger()
        
        # Load historical data (daily indicators)
        self.daily_data = self.load_historical_data()
        
        # NIFTY 50 symbol mappings for Kite API
        self.symbol_mappings = self._load_symbol_mappings()
        
        logger.info("Trading simulator initialized")
    
    def add_position_lot(self, symbol: str, quantity: int, buy_price: float, buy_date, buy_timestamp: datetime, daily_indicators: pd.Series) -> None:
        """Add a new position lot using FIFO structure with trailing stop loss tracking"""
        lot = {
            'quantity': quantity,
            'buy_price': buy_price,
            'buy_date': buy_date,
            'buy_timestamp': buy_timestamp,
            'amount': quantity * buy_price,
            'avg_50_day_at_buy': daily_indicators['avg_50_day_close'],
            'close_3_days_ago_at_buy': daily_indicators['close_3_days_ago'],
            'rsi_at_buy': daily_indicators['RSI'],
            # Trailing stop loss tracking
            'highest_price': buy_price,  # Track the highest price achieved since purchase
            'trailing_stop_price': buy_price * (1 - TradingConfig.STOP_LOSS_PERCENT / 100),  # Initial trailing stop price
            'last_price_update': buy_timestamp  # Track when the price was last updated
        }
        
        # Add to FIFO queue
        self.position_lots[symbol].append(lot)
        
        # Update consolidated position
        if symbol in self.consolidated_portfolio:
            # Update existing consolidated position
            current_pos = self.consolidated_portfolio[symbol]
            total_quantity = current_pos['total_quantity'] + quantity
            total_amount = current_pos['total_amount'] + (quantity * buy_price)
            avg_cost = total_amount / total_quantity
            
            self.consolidated_portfolio[symbol].update({
                'total_quantity': total_quantity,
                'total_amount': total_amount,
                'avg_cost': avg_cost,
                'last_buy_date': buy_date,
                'last_buy_timestamp': buy_timestamp,
                'total_lots': len(self.position_lots[symbol])
            })
        else:
            # Create new consolidated position
            self.consolidated_portfolio[symbol] = {
                'symbol': symbol,
                'total_quantity': quantity,
                'total_amount': quantity * buy_price,
                'avg_cost': buy_price,
                'first_buy_date': buy_date,
                'first_buy_timestamp': buy_timestamp,
                'last_buy_date': buy_date,
                'last_buy_timestamp': buy_timestamp,
                'total_lots': 1
            }
    
    def sell_positions_fifo(self, symbol: str, quantity_to_sell: int, current_price: float, timestamp: datetime, reason: str, daily_indicators: pd.Series) -> List[Dict]:
        """Sell positions using FIFO (First In, First Out) methodology"""
        if symbol not in self.position_lots or not self.position_lots[symbol]:
            return []
        
        remaining_to_sell = quantity_to_sell
        sell_transactions = []
        
        while remaining_to_sell > 0 and self.position_lots[symbol]:
            # Get oldest lot (FIFO)
            oldest_lot = self.position_lots[symbol][0]
            
            if oldest_lot['quantity'] <= remaining_to_sell:
                # Sell entire lot
                sell_qty = oldest_lot['quantity']
                remaining_to_sell -= sell_qty
                
                # Remove lot from queue
                sold_lot = self.position_lots[symbol].popleft()
                
                # Execute sell transaction
                transaction = self._execute_fifo_sell_transaction(
                    symbol, sold_lot, sell_qty, current_price, timestamp, reason, daily_indicators
                )
                sell_transactions.append(transaction)
                
            else:
                # Partial lot sale
                sell_qty = remaining_to_sell
                oldest_lot['quantity'] -= sell_qty
                oldest_lot['amount'] = oldest_lot['quantity'] * oldest_lot['buy_price']
                remaining_to_sell = 0
                
                # Create partial lot for transaction
                partial_lot = {
                    'quantity': sell_qty,
                    'buy_price': oldest_lot['buy_price'],
                    'buy_date': oldest_lot['buy_date'],
                    'buy_timestamp': oldest_lot['buy_timestamp'],
                    'amount': sell_qty * oldest_lot['buy_price'],
                    'avg_50_day_at_buy': oldest_lot['avg_50_day_at_buy'],
                    'close_3_days_ago_at_buy': oldest_lot['close_3_days_ago_at_buy']
                }
                
                # Execute sell transaction
                transaction = self._execute_fifo_sell_transaction(
                    symbol, partial_lot, sell_qty, current_price, timestamp, reason, daily_indicators
                )
                sell_transactions.append(transaction)
        
        # Update consolidated position
        if symbol in self.consolidated_portfolio:
            total_sold_amount = sum(t['buy_amount'] for t in sell_transactions)
            total_sold_qty = sum(t['quantity'] for t in sell_transactions)
            
            self.consolidated_portfolio[symbol]['total_quantity'] -= total_sold_qty
            self.consolidated_portfolio[symbol]['total_amount'] -= total_sold_amount
            self.consolidated_portfolio[symbol]['total_lots'] = len(self.position_lots[symbol])
            
            # Remove consolidated position if no lots remain
            if self.consolidated_portfolio[symbol]['total_quantity'] <= 0:
                del self.consolidated_portfolio[symbol]
                if symbol in self.position_lots:
                    del self.position_lots[symbol]
        
        return sell_transactions
    
    def _execute_fifo_sell_transaction(self, symbol: str, lot: Dict, quantity: int, current_price: float, 
                                     timestamp: datetime, reason: str, daily_indicators: pd.Series) -> Dict:
        """Execute a single FIFO sell transaction"""
        buy_price = lot['buy_price']
        buy_amount = lot['amount']
        sell_amount = quantity * current_price
        
        pnl = sell_amount - buy_amount
        pnl_percent = (pnl / buy_amount) * 100
        
        # Update available capital
        self.available_capital += sell_amount
        
        # Calculate holding period
        holding_days = (timestamp.date() - lot['buy_date']).days
        
        # Create transaction record
        transaction = {
            'date': timestamp.date(),
            'timestamp': timestamp,
            'symbol': symbol,
            'action': 'SELL',
            'price': current_price,
            'quantity': quantity,
            'amount': sell_amount,
            'reason': reason,
            'buy_price': buy_price,
            'buy_date': lot['buy_date'],
            'buy_timestamp': lot.get('buy_timestamp'),
            'buy_amount': buy_amount,
            'pnl': pnl,
            'pnl_percent': pnl_percent,
            'holding_days': holding_days,
            'avg_50_day_at_buy': lot['avg_50_day_at_buy'],
            'close_3_days_ago_at_buy': lot['close_3_days_ago_at_buy'],
            'rsi_at_buy': lot.get('rsi_at_buy'),  # Use .get() for backward compatibility
            'avg_50_day_at_sell': daily_indicators['avg_50_day_close'],
            'close_3_days_ago_at_sell': daily_indicators['close_3_days_ago'],
            'rsi_at_sell': daily_indicators['RSI'],
            # Trailing stop loss tracking
            'highest_price': lot.get('highest_price', buy_price),
            'trailing_stop_price': lot.get('trailing_stop_price', buy_price * (1 - TradingConfig.STOP_LOSS_PERCENT / 100))
        }
        
        # Track profit/loss
        if pnl > 0:
            self.profit_transactions.append(transaction)
        else:
            self.loss_transactions.append(transaction)
        
        # Add to transaction log
        self.transaction_log.append(transaction)
        
        # Log to daily transaction logger
        self.daily_tx_logger.info(f"SELL: {symbol} | Qty: {quantity} | Price: ₹{current_price:.2f} | Amount: ₹{sell_amount:.2f} | PnL: ₹{pnl:.2f} ({pnl_percent:.2f}%) | Reason: {reason}")
        
        # Update cumulative realized P&L immediately
        self.cumulative_realized_pnl += pnl
        
        # Log transaction
        timestamp_str = timestamp.strftime('%H:%M:%S')
        pnl_vs_seed_percent = (pnl / TradingConfig.SEED_AMOUNT) * 100
        rsi_str = f"{daily_indicators['RSI']:.1f}" if pd.notna(daily_indicators['RSI']) else "N/A"
        
        # Add trailing stop loss info to log if available
        highest_price = lot.get('highest_price', buy_price)
        trailing_stop_price = lot.get('trailing_stop_price', buy_price * (1 - TradingConfig.STOP_LOSS_PERCENT / 100))
        trail_info = f"High: ₹{highest_price:.2f}, Trail: ₹{trailing_stop_price:.2f}"
        
        logger.info(f"SELL executed [{timestamp_str}]: {symbol} - {quantity} shares at ₹{current_price:.2f} = ₹{sell_amount:.2f} | PnL: ₹{pnl:.2f} ({pnl_percent:.2f}% vs trade, {pnl_vs_seed_percent:.2f}% vs seed) | Available Capital: ₹{self.available_capital:.2f} | Held: {holding_days} days | RSI: {rsi_str} | {trail_info} | FIFO")
        
        # Get average buying price for logging
        avg_buying_price = self.consolidated_portfolio[symbol]['avg_cost'] if symbol in self.consolidated_portfolio else buy_price
        
        # Daily transaction log - REMOVED
        
        # CSV logging
        total_held_qty = self.get_consolidated_position_quantity(symbol)
        self._log_transaction_csv(
            date=timestamp.date(),
            stock_name=symbol,
            action='SELL',
            price=current_price,
            quantity=quantity,
            currently_held_qty=total_held_qty,
            avg_buying_price=avg_buying_price,
            reason=f"{reason} | FIFO",
            timestamp=timestamp,
            rsi=daily_indicators['RSI'],
            pnl=pnl,
            pnl_percent=pnl_percent,
            days_held=holding_days
        )
        
        return transaction
    
    def get_consolidated_position_quantity(self, symbol: str) -> int:
        """Get total quantity for a symbol from consolidated position"""
        if symbol in self.consolidated_portfolio:
            return self.consolidated_portfolio[symbol]['total_quantity']
        return 0
    
    def get_all_positions_for_symbol(self, symbol: str) -> List[Dict]:
        """Get all position lots for a symbol (for sell signal checking)"""
        if symbol in self.position_lots:
            return list(self.position_lots[symbol])
        return []
    
    def update_trailing_stop_loss(self, symbol: str, current_price: float, timestamp: datetime) -> None:
        """
        Update trailing stop loss for all lots of a symbol based on current price
        Trailing stop loss moves up with the price but never moves down
        """
        if symbol not in self.position_lots or not self.position_lots[symbol]:
            return
        
        for lot in self.position_lots[symbol]:
            # Update highest price if current price is higher
            if current_price > lot['highest_price']:
                lot['highest_price'] = current_price
                # Calculate new trailing stop price (5% below the new highest price)
                new_trailing_stop = current_price * (1 - TradingConfig.STOP_LOSS_PERCENT / 100)
                # Only update if the new trailing stop is higher (never lower the stop loss)
                if new_trailing_stop > lot['trailing_stop_price']:
                    lot['trailing_stop_price'] = new_trailing_stop
                    lot['last_price_update'] = timestamp
    
    def check_individual_lot_sell_signals(self, symbol: str, current_price: float) -> List[Tuple[Dict, str]]:
        """
        Check sell signals for individual lots and return list of (lot, reason) to sell
        Implements FIFO constraint: newer lots can be sold only if all older lots are already sold
        Modified logic: Older lots can sell independently, newer lots can only sell if all previous lots are gone
        """
        if symbol not in self.position_lots or not self.position_lots[symbol]:
            return []
        
        lots_to_sell = []
        lots = list(self.position_lots[symbol])  # Convert deque to list for easier access
        
        # Check each lot individually for sell signals
        for i, lot in enumerate(lots):
            lot_buy_price = lot['buy_price']
            lot_pl_percent = (current_price - lot_buy_price) / lot_buy_price * 100
            lot_highest_price = lot.get('highest_price', lot_buy_price)
            lot_trailing_stop_price = lot.get('trailing_stop_price', lot_buy_price * (1 - TradingConfig.STOP_LOSS_PERCENT / 100))
            
            # Check trailing stop loss: sell if current price drops below trailing stop price
            if current_price <= lot_trailing_stop_price:
                trailing_loss_from_high = ((lot_highest_price - current_price) / lot_highest_price) * 100
                trailing_loss_from_buy = ((lot_buy_price - current_price) / lot_buy_price) * 100
                
                if i == 0:  # This is the oldest lot, can always sell
                    lots_to_sell.append((lot, f"Trailing Stop Loss: {trailing_loss_from_high:.2f}% drop from high ₹{lot_highest_price:.2f} (Trail: ₹{lot_trailing_stop_price:.2f})"))
                else:
                    # For newer lots, only allow selling if this is a sequential FIFO sale
                    # This means all previous lots should also be selling in this same evaluation
                    all_previous_selling = all(any(prev_lot == sell_lot[0] for sell_lot in lots_to_sell) 
                                             for prev_lot in lots[:i])
                    if all_previous_selling and len(lots_to_sell) == i:
                        # Only sell if we're selling in strict FIFO order (all previous lots selling)
                        lots_to_sell.append((lot, f"Trailing Stop Loss: {trailing_loss_from_high:.2f}% drop from high ₹{lot_highest_price:.2f} (Trail: ₹{lot_trailing_stop_price:.2f})"))
                    else:
                        logger.info(f"FIFO constraint: Cannot sell lot {i+1} for {symbol} (trailing stop loss) - must sell older lots first")
            
            # Check individual lot take profit
            elif lot_pl_percent >= TradingConfig.TAKE_PROFIT_PERCENT:
                if i == 0:  # This is the oldest lot, can always sell
                    lots_to_sell.append((lot, f"Take Profit: {lot_pl_percent:.2f}% profit vs buy price ₹{lot_buy_price:.2f}"))
                else:
                    # For newer lots, only allow selling if this is a sequential FIFO sale
                    all_previous_selling = all(any(prev_lot == sell_lot[0] for sell_lot in lots_to_sell) 
                                             for prev_lot in lots[:i])
                    if all_previous_selling and len(lots_to_sell) == i:
                        # Only sell if we're selling in strict FIFO order (all previous lots selling)
                        lots_to_sell.append((lot, f"Take Profit: {lot_pl_percent:.2f}% profit vs buy price ₹{lot_buy_price:.2f}"))
                    else:
                        logger.info(f"FIFO constraint: Cannot sell lot {i+1} for {symbol} (take profit) - must sell older lots first")
        
        return lots_to_sell
    
    def sell_individual_lots(self, symbol: str, lots_to_sell: List[Tuple[Dict, str]], current_price: float, 
                           timestamp: datetime, daily_indicators: pd.Series) -> List[Dict]:
        """
        Sell individual lots in FIFO order
        Args:
            symbol: Stock symbol
            lots_to_sell: List of (lot, reason) tuples to sell
            current_price: Current stock price
            timestamp: Transaction timestamp
            daily_indicators: Daily indicator data
        Returns:
            List of sell transaction records
        """
        if symbol not in self.position_lots or not self.position_lots[symbol]:
            return []
        
        sell_transactions = []
        
        # Process each lot to sell
        for lot, reason in lots_to_sell:
            # Find and remove the lot from position_lots (FIFO queue)
            if lot in self.position_lots[symbol]:
                # Remove the specific lot from the deque
                temp_queue = deque()
                lot_found = False
                
                while self.position_lots[symbol] and not lot_found:
                    current_lot = self.position_lots[symbol].popleft()
                    if current_lot == lot:
                        # This is the lot to sell
                        lot_found = True
                        transaction = self._execute_fifo_sell_transaction(
                            symbol, current_lot, current_lot['quantity'], current_price, 
                            timestamp, reason, daily_indicators
                        )
                        sell_transactions.append(transaction)
                    else:
                        # Keep this lot for later
                        temp_queue.append(current_lot)
                
                # Restore remaining lots to the front of the queue
                while temp_queue:
                    self.position_lots[symbol].appendleft(temp_queue.pop())
                
                if not lot_found:
                    logger.warning(f"Could not find lot to sell for {symbol}")
        
        # Update consolidated position after all sales
        if symbol in self.consolidated_portfolio and sell_transactions:
            total_sold_qty = sum(t['quantity'] for t in sell_transactions)
            total_sold_amount = sum(t['buy_amount'] for t in sell_transactions)
            
            self.consolidated_portfolio[symbol]['total_quantity'] -= total_sold_qty
            self.consolidated_portfolio[symbol]['total_amount'] -= total_sold_amount
            self.consolidated_portfolio[symbol]['total_lots'] = len(self.position_lots[symbol])
            
            # Recalculate average cost for remaining positions
            if self.consolidated_portfolio[symbol]['total_quantity'] > 0:
                self.consolidated_portfolio[symbol]['avg_cost'] = (
                    self.consolidated_portfolio[symbol]['total_amount'] / 
                    self.consolidated_portfolio[symbol]['total_quantity']
                )
            else:
                # Remove consolidated position if no lots remain
                del self.consolidated_portfolio[symbol]
                # Also remove from position_lots if empty
                if symbol in self.position_lots and not self.position_lots[symbol]:
                    del self.position_lots[symbol]
        
        return sell_transactions
    
    def calculate_portfolio_value(self, current_prices: Dict[str, float]) -> Tuple[float, float]:
        """Calculate current portfolio value and unrealized P&L using consolidated positions"""
        total_portfolio_value = 0.0
        total_unrealized_pnl = 0.0
        
        for symbol, position in self.consolidated_portfolio.items():
            if symbol in current_prices:
                current_price = current_prices[symbol]
                current_value = position['total_quantity'] * current_price
                total_portfolio_value += current_value
                
                # Calculate unrealized P&L vs average cost
                unrealized_pnl = current_value - position['total_amount']
                total_unrealized_pnl += unrealized_pnl
        
        return total_portfolio_value, total_unrealized_pnl
    
    def get_portfolio_summary(self) -> Dict:
        """Get comprehensive portfolio summary with enhanced metrics"""
        total_invested = 0.0
        
        for symbol, position in self.consolidated_portfolio.items():
            total_invested += position['total_amount']
        
        # For standalone summary, calculate portfolio value at cost (no unrealized P&L)
        # Portfolio value = sum of (quantity * average_cost) for all positions
        total_portfolio_value_at_cost = 0.0
        for symbol, position in self.consolidated_portfolio.items():
            total_portfolio_value_at_cost += position['total_quantity'] * position['avg_cost']
        
        # For unrealized P&L calculation, we need current market prices
        # In standalone mode, unrealized P&L = 0 since we use cost prices
        total_unrealized_pnl = 0.0
        
        # Calculate various percentage metrics
        available_capital_percent = (self.available_capital / TradingConfig.SEED_AMOUNT) * 100
        portfolio_value_percent = (total_portfolio_value_at_cost / TradingConfig.SEED_AMOUNT) * 100
        
        # Corrected Total Value Formula: Portfolio Value (at cost) + Available Capital + Realized P&L
        # This avoids double-counting unrealized P&L
        total_value = total_portfolio_value_at_cost + self.available_capital + self.cumulative_realized_pnl
        total_value_percent = (total_value / TradingConfig.SEED_AMOUNT) * 100
        
        # Total P&L = realized + unrealized (unrealized is 0 in standalone mode)
        total_pnl = self.cumulative_realized_pnl + total_unrealized_pnl
        total_pnl_percent = (total_pnl / TradingConfig.SEED_AMOUNT) * 100
        
        return {
            'total_positions': len(self.consolidated_portfolio),
            'total_lots': sum(len(lots) for lots in self.position_lots.values()),
            'available_capital': self.available_capital,
            'available_capital_percent': available_capital_percent,
            'portfolio_value': total_portfolio_value_at_cost,
            'portfolio_value_percent': portfolio_value_percent,
            'total_value': total_value,
            'total_value_percent': total_value_percent,
            'realized_pnl': self.cumulative_realized_pnl,
            'unrealized_pnl': total_unrealized_pnl,
            'total_pnl': total_pnl,
            'total_pnl_percent': total_pnl_percent,
            'total_invested': total_invested
        }
    
    def log_detailed_portfolio_summary(self, date, daily_summary: Dict):
        """Log comprehensive portfolio summary with open positions details"""
        portfolio_summary = self.get_portfolio_summary()
        
        # Log main summary line
        logger.info("="*80)
        logger.info(f"📊 DAILY PORTFOLIO SUMMARY - {date}")
        logger.info("="*80)
        
        # Financial Summary
        total_value = self.available_capital + daily_summary['portfolio_value']
        total_pnl = self.cumulative_realized_pnl + self.cumulative_unrealized_pnl
        total_pnl_percent = (total_pnl / TradingConfig.SEED_AMOUNT) * 100
        
        logger.info(f"💰 FINANCIAL OVERVIEW:")
        logger.info(f"   • Seed Capital: ₹{TradingConfig.SEED_AMOUNT:,.2f}")
        logger.info(f"   • Available Capital: ₹{self.available_capital:,.2f} ({(self.available_capital/TradingConfig.SEED_AMOUNT)*100:.1f}%)")
        logger.info(f"   • Portfolio Value: ₹{daily_summary['portfolio_value']:,.2f} ({(daily_summary['portfolio_value']/TradingConfig.SEED_AMOUNT)*100:.1f}%)")
        logger.info(f"   • Total Value: ₹{total_value:,.2f} ({(total_value/TradingConfig.SEED_AMOUNT)*100:.1f}%)")
        
        logger.info(f"📈 P&L BREAKDOWN:")
        logger.info(f"   • Realized P&L: ₹{self.cumulative_realized_pnl:,.2f} ({(self.cumulative_realized_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
        logger.info(f"   • Unrealized P&L: ₹{self.cumulative_unrealized_pnl:,.2f} ({(self.cumulative_unrealized_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
        logger.info(f"   • Total P&L: ₹{total_pnl:,.2f} ({total_pnl_percent:.2f}%)")
        
        # Position Summary
        logger.info(f"📋 POSITION SUMMARY:")
        logger.info(f"   • Active Positions: {len(self.consolidated_portfolio)} stocks")
        logger.info(f"   • Total Lots: {sum(len(lots) for lots in self.position_lots.values())}")
        logger.info(f"   • Total Invested: ₹{portfolio_summary['total_invested']:,.2f}")
        
        # Daily Activity
        logger.info(f"📊 TODAY'S ACTIVITY:")
        logger.info(f"   • Buy Transactions: {daily_summary['total_buys']}")
        logger.info(f"   • Sell Transactions: {daily_summary['total_sells']}")
        logger.info(f"   • Amount Invested: ₹{daily_summary['total_invested']:,.2f}")
        logger.info(f"   • Amount Sold: ₹{daily_summary['total_sold']:,.2f}")
        logger.info(f"   • Daily Realized P&L: ₹{daily_summary['realized_pnl']:,.2f}")
        logger.info(f"   • Missed Opportunities: {daily_summary['missed_opportunities']}")
        
        # Open Positions Detail
        if self.consolidated_portfolio:
            logger.info(f"🔍 OPEN POSITIONS DETAIL:")
            position_count = 0
            
            # Get current prices for unrealized P&L calculation
            current_prices = {}
            if hasattr(self, 'latest_prices'):
                current_prices = self.latest_prices
            
            for symbol, position in sorted(self.consolidated_portfolio.items()):
                position_count += 1
                total_lots = len(self.position_lots.get(symbol, []))
                
                # Get current price (fallback to avg_cost if not available)
                current_price = current_prices.get(symbol, position['avg_cost'])
                current_value = position['total_quantity'] * current_price
                cost_value = position['total_quantity'] * position['avg_cost']
                unrealized_pnl = current_value - cost_value
                unrealized_pnl_percent = (unrealized_pnl / cost_value) * 100 if cost_value > 0 else 0
                
                logger.info(f"   {position_count:2d}. {symbol:<12} | Qty: {position['total_quantity']:>4} | Avg: ₹{position['avg_cost']:>7.2f} | Current: ₹{current_price:>7.2f}")
                logger.info(f"       Cost Value: ₹{cost_value:>8,.0f} | Market Value: ₹{current_value:>8,.0f} | Unrealized P&L: ₹{unrealized_pnl:>6,.0f} ({unrealized_pnl_percent:>+5.1f}%) | Lots: {total_lots}")
                
                # Show individual lots for detailed tracking with their unrealized P&L
                if symbol in self.position_lots:
                    for i, lot in enumerate(self.position_lots[symbol], 1):
                        days_held = (date - lot['buy_date']).days if hasattr(date, 'day') else 0
                        lot_current_value = lot['quantity'] * current_price
                        lot_cost_value = lot['quantity'] * lot['buy_price']
                        lot_unrealized_pnl = lot_current_value - lot_cost_value
                        lot_unrealized_percent = (lot_unrealized_pnl / lot_cost_value) * 100 if lot_cost_value > 0 else 0
                        
                        logger.info(f"       Lot {i}: {lot['quantity']} @ ₹{lot['buy_price']:.2f} | Days: {days_held:>3} | P&L: ₹{lot_unrealized_pnl:>6,.0f} ({lot_unrealized_percent:>+5.1f}%)")
        
        logger.info("="*80)
        
        # Also log to daily summary logger
        self.daily_summary_logger.info("="*80)
        self.daily_summary_logger.info(f"DAILY PORTFOLIO SUMMARY - {date}")
        self.daily_summary_logger.info(f"Available Capital: ₹{self.available_capital:,.2f} | Portfolio Value: ₹{daily_summary['portfolio_value']:,.2f} | Total Value: ₹{total_value:,.2f}")
        self.daily_summary_logger.info(f"Realized P&L: ₹{self.cumulative_realized_pnl:,.2f} | Unrealized P&L: ₹{self.cumulative_unrealized_pnl:,.2f} | Total P&L: ₹{total_pnl:,.2f} ({total_pnl_percent:.2f}%)")
        self.daily_summary_logger.info(f"Active Positions: {len(self.consolidated_portfolio)} | Total Lots: {sum(len(lots) for lots in self.position_lots.values())} | Today: {daily_summary['total_buys']} buys, {daily_summary['total_sells']} sells")
        
        if self.consolidated_portfolio:
            self.daily_summary_logger.info("OPEN POSITIONS:")
            
            # Get current prices for unrealized P&L calculation
            current_prices = {}
            if hasattr(self, 'latest_prices'):
                current_prices = self.latest_prices
                
            for symbol, position in sorted(self.consolidated_portfolio.items()):
                total_lots = len(self.position_lots.get(symbol, []))
                
                # Calculate unrealized P&L
                current_price = current_prices.get(symbol, position['avg_cost'])
                current_value = position['total_quantity'] * current_price
                cost_value = position['total_quantity'] * position['avg_cost']
                unrealized_pnl = current_value - cost_value
                unrealized_pnl_percent = (unrealized_pnl / cost_value) * 100 if cost_value > 0 else 0
                
                self.daily_summary_logger.info(f"  {symbol}: {position['total_quantity']} qty @ ₹{position['avg_cost']:.2f} | Market: ₹{current_price:.2f} | P&L: ₹{unrealized_pnl:,.0f} ({unrealized_pnl_percent:+.1f}%) | {total_lots} lots")
        
        self.daily_summary_logger.info("="*80)

    def calculate_xirr(self, transactions: List[Dict], final_value: float, final_date: datetime) -> float:
        """Calculate XIRR (Extended Internal Rate of Return) using improved algorithm"""
        try:
            if not transactions or len(transactions) < 2:
                return 0.0
                
            cash_flows = []
            dates = []
            
            # Add investment cash flows (negative for buys, positive for sells)
            for transaction in transactions:
                if transaction['action'] == 'BUY':
                    cash_flows.append(-transaction['amount'])
                    dates.append(transaction['timestamp'])
                elif transaction['action'] == 'SELL':
                    cash_flows.append(transaction['amount'])
                    dates.append(transaction['timestamp'])
            
            # Add final portfolio value (positive) only if there are open positions
            if final_value > 0:
                cash_flows.append(final_value)
                dates.append(final_date)
            
            if len(cash_flows) < 2:
                return 0.0
            
            # Sort by dates to ensure chronological order
            sorted_data = sorted(zip(dates, cash_flows))
            dates = [d[0] for d in sorted_data]
            cash_flows = [d[1] for d in sorted_data]
            
            # Check if all cash flows are negative or positive (invalid for XIRR)
            if all(cf >= 0 for cf in cash_flows) or all(cf <= 0 for cf in cash_flows):
                return 0.0
            
            # Convert dates to years from start date for calculation
            start_date = dates[0]
            years = []
            for date in dates:
                if isinstance(date, datetime):
                    days_diff = (date - start_date).days
                else:
                    days_diff = 0
                years.append(days_diff / 365.25)  # Use 365.25 for leap year adjustment
            
            # Newton-Raphson method for XIRR calculation
            rate = 0.1  # Initial guess (10%)
            
            for iteration in range(100):  # Max 100 iterations
                npv = 0.0
                npv_derivative = 0.0
                
                for i, (cf, year) in enumerate(zip(cash_flows, years)):
                    if year == 0:
                        npv += cf
                    else:
                        factor = (1 + rate) ** year
                        npv += cf / factor
                        npv_derivative -= cf * year / (factor * (1 + rate))
                
                # Check for convergence
                if abs(npv) < 1e-6:
                    return rate * 100  # Convert to percentage
                
                # Check for zero derivative (avoid division by zero)
                if abs(npv_derivative) < 1e-10:
                    break
                
                # Newton-Raphson update
                new_rate = rate - npv / npv_derivative
                
                # Constrain rate to reasonable bounds (-99% to 1000%)
                new_rate = max(-0.99, min(10.0, new_rate))
                
                # Check for convergence in rate
                if abs(new_rate - rate) < 1e-8:
                    return new_rate * 100
                
                rate = new_rate
            
            return rate * 100  # Convert to percentage
            
        except Exception as e:
            logger.warning(f"Error calculating XIRR: {e}")
            return 0.0
    
    def generate_yearly_report(self, year: int) -> Dict:
        """Generate comprehensive yearly report"""
        year_transactions = [t for t in self.transaction_log if t['timestamp'].year == year]
        year_buys = [t for t in year_transactions if t['action'] == 'BUY']
        year_sells = [t for t in year_transactions if t['action'] == 'SELL']
        
        total_invested = sum(t['amount'] for t in year_buys)
        total_sold = sum(t['amount'] for t in year_sells)
        realized_pnl = sum(t.get('pnl', 0) for t in year_sells)
        
        # Calculate XIRR for the year
        year_end = datetime(year, 12, 31)
        current_portfolio_value, _ = self.calculate_portfolio_value({})  # Would need current prices
        xirr = self.calculate_xirr(year_transactions, current_portfolio_value, year_end)
        
        return {
            'year': year,
            'transactions': len(year_transactions),
            'buys': len(year_buys),
            'sells': len(year_sells),
            'invested': total_invested,
            'sold': total_sold,
            'realized_pnl': realized_pnl,
            'xirr': xirr,
            'unique_stocks': len(set(t['symbol'] for t in year_buys))
        }
    

    
    def _setup_csv_logging(self):
        """Setup CSV logging for transactions and daily portfolio data"""
        # Ensure CSV directory exists
        os.makedirs('trading_results', exist_ok=True)
        
        # Transaction CSV setup - use existing trading_results folder
        self.transaction_csv_path = 'trading_results/transactions.csv'
        self.transaction_csv_headers = [
            'date', 'timestamp', 'stock_name', 'action', 'price', 'quantity', 
            'total_amount', 'currently_held_qty', 'avg_buying_price', 'reason', 'rsi_at_transaction', 'pnl', 'pnl_percent', 'days_held'
        ]
        
        # Daily summaries CSV setup - use existing trading_results folder
        self.portfolio_csv_path = 'trading_results/daily_summaries.csv'
        self.portfolio_csv_headers = [
            'date', 'start_portfolio_value', 'end_portfolio_value', 
            'daily_realized_pnl', 'daily_realized_pnl_percent', 'cumulative_realized_pnl', 'cumulative_realized_pnl_percent',
            'daily_unrealized_pnl', 'daily_unrealized_pnl_percent', 'cumulative_unrealized_pnl', 'cumulative_unrealized_pnl_percent',
            'daily_invested', 'cumulative_invested', 'available_capital',
            'total_positions', 'unique_stocks', 'daily_sold'
        ]
        
        # Initialize CSV files with headers (overwrite mode)
        self._initialize_csv_files()
        
        # Track cumulative values for CSV logging
        self.csv_cumulative_realized_pnl = 0.0
        self.csv_cumulative_invested = 0.0
        self.previous_portfolio_value = 0.0
    
    def _initialize_csv_files(self):
        """Initialize CSV files with headers (overwrite existing files)"""
        # Initialize transaction CSV - always overwrite
        with open(self.transaction_csv_path, 'w', newline='') as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow(self.transaction_csv_headers)
        
        # Initialize portfolio CSV - always overwrite
        with open(self.portfolio_csv_path, 'w', newline='') as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow(self.portfolio_csv_headers)
    
    def _log_transaction_csv(self, date, stock_name, action, price, quantity, 
                           currently_held_qty, avg_buying_price, reason, timestamp=None, rsi=None, pnl=None, pnl_percent=None, days_held=None):
        """Log transaction to CSV file"""
        total_amount = price * quantity
        # Use actual timestamp if provided, otherwise use market close time
        if timestamp:
            market_timestamp = timestamp.strftime('%Y-%m-%d %H:%M:%S')
        else:
            market_timestamp = f"{date} 15:30:00"
        
        # Format RSI value
        rsi_str = f'{rsi:.1f}' if rsi is not None and pd.notna(rsi) else 'N/A'
        
        with open(self.transaction_csv_path, 'a', newline='') as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow([
                date, market_timestamp, stock_name, action, price, quantity, total_amount,
                currently_held_qty, avg_buying_price, reason, rsi_str, pnl or '', pnl_percent or '', days_held or ''
            ])
    
    def _log_daily_portfolio_csv(self, date, start_value, end_value, daily_realized_pnl,
                               daily_unrealized_pnl, total_positions, unique_stocks,
                               daily_invested, daily_sold):
        """Log daily portfolio data to CSV file"""
        self.csv_cumulative_realized_pnl += daily_realized_pnl
        self.csv_cumulative_invested += daily_invested
        
        # Calculate P&L percentages
        daily_realized_pnl_percent = (daily_realized_pnl / TradingConfig.SEED_AMOUNT) * 100 if daily_realized_pnl != 0 else 0
        cumulative_realized_pnl_percent = (self.csv_cumulative_realized_pnl / TradingConfig.SEED_AMOUNT) * 100
        daily_unrealized_pnl_percent = (daily_unrealized_pnl / TradingConfig.SEED_AMOUNT) * 100 if daily_unrealized_pnl != 0 else 0
        cumulative_unrealized_pnl_percent = (daily_unrealized_pnl / TradingConfig.SEED_AMOUNT) * 100
        
        # Calculate cumulative unrealized P&L (current unrealized P&L)
        cumulative_unrealized_pnl = daily_unrealized_pnl
        
        with open(self.portfolio_csv_path, 'a', newline='') as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow([
                date, start_value, end_value, 
                daily_realized_pnl, daily_realized_pnl_percent, self.csv_cumulative_realized_pnl, cumulative_realized_pnl_percent,
                daily_unrealized_pnl, daily_unrealized_pnl_percent, cumulative_unrealized_pnl, cumulative_unrealized_pnl_percent,
                daily_invested, self.csv_cumulative_invested, self.available_capital,
                total_positions, unique_stocks, daily_sold
            ])
    
    def _load_symbol_mappings(self) -> Dict[str, str]:
        """Load NIFTY 50 symbol mappings for Kite API"""
        # This mapping converts CSV symbols to Kite API symbol format
        symbol_mappings = {
            'RELIANCE': 'RELIANCE',
            'TCS': 'TCS',
            'HDFCBANK': 'HDFCBANK',
            'BHARTIARTL': 'BHARTIARTL',
            'ICICIBANK': 'ICICIBANK',
            'INFY': 'INFY',
            'HINDUNILVR': 'HINDUNILVR',
            'ITC': 'ITC',
            'SBIN': 'SBIN',
            'LT': 'LT',
            'KOTAKBANK': 'KOTAKBANK',
            'BAJFINANCE': 'BAJFINANCE',
            'ASIANPAINT': 'ASIANPAINT',
            'HCLTECH': 'HCLTECH',
            'MARUTI': 'MARUTI',
            'AXISBANK': 'AXISBANK',
            'M&M': 'M&M',
            'SUNPHARMA': 'SUNPHARMA',
            'TITAN': 'TITAN',
            'NESTLEIND': 'NESTLEIND',
            'ULTRACEMCO': 'ULTRACEMCO',
            'WIPRO': 'WIPRO',
            'NTPC': 'NTPC',
            'BAJAJFINSV': 'BAJAJFINSV',
            'ONGC': 'ONGC',
            'TATASTEEL': 'TATASTEEL',
            'JSWSTEEL': 'JSWSTEEL',
            'POWERGRID': 'POWERGRID',
            'TECHM': 'TECHM',
            'COALINDIA': 'COALINDIA',
            'ADANIPORTS': 'ADANIPORTS',
            'GRASIM': 'GRASIM',
            'BRITANNIA': 'BRITANNIA',
            'TATAMOTORS': 'TATAMOTORS',
            'CIPLA': 'CIPLA',
            'DRREDDY': 'DRREDDY',
            'INDUSINDBK': 'INDUSINDBK',
            'BAJAJ-AUTO': 'BAJAJ-AUTO',
            'EICHERMOT': 'EICHERMOT',
            'BPCL': 'BPCL',
            'DIVISLAB': 'DIVISLAB',
            'HEROMOTOCO': 'HEROMOTOCO',
            'HINDALCO': 'HINDALCO',
            'APOLLOHOSP': 'APOLLOHOSP',
            'SBILIFE': 'SBILIFE',
            'HDFCLIFE': 'HDFCLIFE',
            'UPL': 'UPL',
            'SHREECEM': 'SHREECEM'
        }
        return symbol_mappings

    def load_historical_data(self) -> pd.DataFrame:
        """Load pre-calculated NIFTY 50 daily indicators from CSV"""
        try:
            start_time = time.time()
            logger.info(f"Loading daily indicators from {TradingConfig.DATA_FILE}")
            
            df = pd.read_csv(TradingConfig.DATA_FILE)
            
            # Convert date column to datetime
            df['date'] = pd.to_datetime(df['date']).dt.date
            
            # Filter data by date range
            df = df[
                (df['date'] >= TradingConfig.START_DATE) & 
                (df['date'] <= TradingConfig.END_DATE)
            ].copy()
            
            # Filter only NIFTY 100 symbols
            df = df[df['symbol'].isin(NIFTY100_SYMBOLS)].copy()
            
            # Sort by symbol and date
            df = df.sort_values(['symbol', 'date']).reset_index(drop=True)
            
            load_time = time.time() - start_time
            logger.info(f"Loaded {len(df)} daily indicator records for {df['symbol'].nunique()} NIFTY 100 stocks")
            logger.info(f"Date range: {df['date'].min()} to {df['date'].max()}")
            logger.info(f"NIFTY 100 symbols: {sorted(df['symbol'].unique())}")
            logger.info(f"Daily indicators loading completed in {load_time:.2f} seconds")
            
            return df
            
        except Exception as e:
            logger.error(f"Error loading daily indicators: {e}")
            return pd.DataFrame()
    
    def _initialize_kite_api(self):
        """Initialize Kite API connection"""
        try:
            self.kite = KiteConnect(api_key=TradingConfig.API_KEY)
            
            # Set access token directly
            self.kite.set_access_token(TradingConfig.ACCESS_TOKEN)
            
            # Test the connection
            profile = self.kite.profile()
            logger.info(f"✅ Kite API connected successfully for user: {profile.get('user_name', 'Unknown')}")
            logger.info(f"   User ID: {profile.get('user_id', 'N/A')}")
            logger.info(f"   Email: {profile.get('email', 'N/A')}")
            
            # Load instrument tokens from CSV for NIFTY 100 symbols
            logger.info("📦 Loading instrument tokens from CSV for NIFTY 100 symbols...")
            self._instruments = self.instruments_manager.load_instruments_from_csv(NIFTY100_SYMBOLS)
            logger.info(f"✅ Loaded {len(self._instruments)} NIFTY 100 instrument tokens from CSV")
            
        except Exception as e:
            logger.error(f"❌ Error initializing Kite API: {e}")
            logger.warning("⚠️ Falling back to simulation mode")
            self.kite = None
            self._instruments = {}
    
    def _load_access_token(self) -> Optional[str]:
        """Load access token from file"""
        try:
            token_file = "kite_access_token.txt"
            if os.path.exists(token_file):
                with open(token_file, 'r') as f:
                    return f.read().strip()
        except Exception as e:
            logger.error(f"Error loading access token: {e}")
        return None
    
    def _save_access_token(self, access_token: str):
        """Save access token to file"""
        try:
            with open("kite_access_token.txt", 'w') as f:
                f.write(access_token)
            logger.info("Access token saved successfully")
        except Exception as e:
            logger.error(f"Error saving access token: {e}")
    
    def _get_instrument_token(self, symbol: str) -> Optional[int]:
        """Get instrument token for a symbol using CSV lookup"""
        try:
            if not self.kite:
                return None
            
            # Use CSV-based instrument lookup
            token = self.instruments_manager.get_instrument_token(symbol)
            if token:
                logger.debug(f"Found instrument token for {symbol}: {token}")
                return token
            
            logger.warning(f"❌ Instrument token not found for symbol: {symbol}")
            return None
            
        except Exception as e:
            logger.error(f"Error getting instrument token for {symbol}: {e}")
            return None
    
    def get_x_min_historical_data(self, symbol: str, from_date: datetime, to_date: datetime) -> pd.DataFrame:
        """Fetch x-minute historical data from Kite API"""
        try:
            if not self.kite:
                logger.warning(f"❌ Kite API not available for {symbol} on {from_date.date()}")
                return pd.DataFrame()
            
            # Get instrument token
            instrument_token = self._get_instrument_token(symbol)
            if not instrument_token:
                logger.warning(f"❌ Instrument token not found for {symbol} on {from_date.date()}")
                return pd.DataFrame()
            
            # Fetch historical data from Kite API
            # logger.info(f"📊 Fetching 5-minute data for {symbol} from {from_date.date()} to {to_date.date()}")
            
            historical_data = self.kite.historical_data(
                instrument_token=instrument_token,
                from_date=from_date.date(),
                to_date=to_date.date(),
                interval=f"{TradingConfig.INTERVAL_MINUTES}minute"
            )
            
            if not historical_data:
                logger.warning(f"❌ No historical data received for {symbol} on {from_date.date()}")
                return pd.DataFrame()
            
            # Convert to DataFrame
            df = pd.DataFrame(historical_data)
            
            # Rename columns to match our format
            df = df.rename(columns={
                'date': 'timestamp',
                'close': 'price'
            })
            
            # Add symbol column
            df['symbol'] = symbol
            
            # Filter for market hours only (9:15 AM to 3:30 PM)
            df['timestamp'] = pd.to_datetime(df['timestamp'])
            df = df[
                (df['timestamp'].dt.hour >= TradingConfig.MARKET_START_HOUR) &
                (df['timestamp'].dt.hour < TradingConfig.MARKET_END_HOUR) |
                ((df['timestamp'].dt.hour == TradingConfig.MARKET_END_HOUR) & 
                 (df['timestamp'].dt.minute <= TradingConfig.MARKET_END_MINUTE))
            ]
            
            # Select only required columns
            df = df[['timestamp', 'symbol', 'price']].copy()
            
            # logger.info(f"✅ Retrieved {len(df)} 5-minute data points for {symbol}")
            return df
            
        except Exception as e:
            logger.error(f"❌ Error fetching 5-minute data for {symbol}: {e}")
            return pd.DataFrame()
    
    def check_buy_signal(self, current_price: float, daily_indicators: pd.Series, symbol: str, current_date) -> Tuple[bool, str]:
        """Check if current price meets enhanced buy criteria"""
        if pd.isna(daily_indicators['avg_50_day_close']) or pd.isna(daily_indicators['close_3_days_ago']) or pd.isna(daily_indicators['RSI']):
            return False, "Missing technical indicators"
        
        avg_50_day = daily_indicators['avg_50_day_close']
        close_3_days_ago = daily_indicators['close_3_days_ago']
        current_rsi = daily_indicators['RSI']
        
        # Original criteria
        price_diff_percent = abs(current_price - avg_50_day) / avg_50_day * 100
        within_tolerance = price_diff_percent <= TradingConfig.PRICE_TOLERANCE_PERCENT
        price_above_3day = current_price > close_3_days_ago
        
        # New criteria 1: 50-Day MA slope positive (today's MA50 > yesterday's MA50)
        ma50_slope_positive = self._check_ma50_slope_positive(symbol, current_date)
        
        # New criteria 2: RSI crosses above 50
        rsi_above_threshold = current_rsi > TradingConfig.RSI_THRESHOLD
        
        # All conditions must be met
        if within_tolerance and price_above_3day and ma50_slope_positive and rsi_above_threshold:
            reason = f"Price ₹{current_price:.2f} within {TradingConfig.PRICE_TOLERANCE_PERCENT}% of 50-day avg ₹{avg_50_day:.2f}, > 3-day ago ₹{close_3_days_ago:.2f}, MA50 slope positive, RSI {current_rsi:.1f} > {TradingConfig.RSI_THRESHOLD}"
            return True, reason
        
        # Provide specific failure reasons
        missing_conditions = []
        if not within_tolerance:
            missing_conditions.append(f"Price not within {TradingConfig.PRICE_TOLERANCE_PERCENT}% of MA50")
        if not price_above_3day:
            missing_conditions.append("Price not > 3-day ago")
        if not ma50_slope_positive:
            missing_conditions.append("MA50 slope not positive")
        if not rsi_above_threshold:
            missing_conditions.append(f"RSI {current_rsi:.1f} not > {TradingConfig.RSI_THRESHOLD}")
        
        return False, f"Missing: {', '.join(missing_conditions)}"
    
    def _check_ma50_slope_positive(self, symbol: str, current_date) -> bool:
        """Check if 50-day MA slope is positive (today's MA50 > yesterday's MA50)"""
        try:
            # Get current and previous day data for this symbol
            symbol_data = self.daily_data[self.daily_data['symbol'] == symbol].copy()
            symbol_data = symbol_data.sort_values('date')
            
            # Find current date index
            current_row = symbol_data[symbol_data['date'] == current_date]
            if current_row.empty:
                return False
                
            current_index = current_row.index[0]
            current_ma50 = current_row['avg_50_day_close'].iloc[0]
            
            # Get previous day data
            previous_data = symbol_data[symbol_data.index < current_index]
            if previous_data.empty:
                return False
                
            previous_ma50 = previous_data['avg_50_day_close'].iloc[-1]
            
            # Check if current MA50 > previous MA50 (positive slope)
            if pd.isna(current_ma50) or pd.isna(previous_ma50):
                return False
                
            return current_ma50 > previous_ma50
            
        except Exception as e:
            logger.warning(f"Error checking MA50 slope for {symbol} on {current_date}: {e}")
            return False
    
    def calculate_buy_score(self, current_price: float, daily_indicators: pd.Series) -> float:
        """
        Calculate a score for buy priority based on technical indicators
        
        Score components (100% total):
        - 50% weightage: % difference between current price and 50-day average (higher difference = higher score)
        - 50% weightage: % difference between current price and 3-day ago price (higher difference = higher score)
        
        Returns:
            float: Combined score for buy prioritization
        """
        if pd.isna(daily_indicators['avg_50_day_close']) or pd.isna(daily_indicators['close_3_days_ago']):
            return 0.0
        
        avg_50_day = daily_indicators['avg_50_day_close']
        close_3_days_ago = daily_indicators['close_3_days_ago']
        
        # Calculate % difference from 50-day average (50% weightage)
        # Higher price vs 50-day average = higher score
        if avg_50_day > 0:
            price_vs_50day_percent = ((current_price - avg_50_day) / avg_50_day) * 100
        else:
            price_vs_50day_percent = 0.0
        
        # Calculate % difference from 3-day ago price (50% weightage)  
        # Higher price vs 3-day ago = higher score
        if close_3_days_ago > 0:
            price_vs_3day_percent = ((current_price - close_3_days_ago) / close_3_days_ago) * 100
        else:
            price_vs_3day_percent = 0.0
        
        # Combined score with 50% weightage each
        # Only positive differences contribute to score (we want upward momentum)
        score_50day = max(0, price_vs_50day_percent) * 0.5
        score_3day = max(0, price_vs_3day_percent) * 0.5
        
        total_score = score_50day + score_3day
        
        return total_score
    
    def check_sell_signals(self, position: Dict, current_price: float) -> Tuple[bool, str]:
        """Check if position should be sold"""
        buy_price = position['buy_price']
        
        # Calculate profit/loss percentage
        pl_percent = (current_price - buy_price) / buy_price * 100
        
        # Stop loss trigger
        if pl_percent <= -TradingConfig.STOP_LOSS_PERCENT:
            return True, f"Stop Loss: {pl_percent:.2f}% loss"
        
        # Take profit trigger
        if pl_percent >= TradingConfig.TAKE_PROFIT_PERCENT:
            return True, f"Take Profit: {pl_percent:.2f}% gain"
        
        return False, ""
    
    def calculate_quantity(self, price: float) -> int:
        """Calculate integer quantity ensuring total cost < MAX_SINGLE_TRANSACTION"""
        max_quantity = int(TradingConfig.MAX_SINGLE_TRANSACTION / price)
        return max(1, max_quantity)  # Ensure at least 1 share
    
    def get_dynamic_max_lots_per_stock(self) -> int:
        """
        Calculate dynamic maximum lots per stock based on total portfolio value.
        Returns 10 if total value >= 500,000, otherwise returns 5.
        """
        # Calculate total portfolio value (available capital + invested amount + realized P&L)
        total_value_with_pnl = self.available_capital + self.cumulative_realized_pnl
        
        # Add value of all open positions at current cost
        for symbol, position in self.consolidated_portfolio.items():
            total_value_with_pnl += position['total_amount']
        
        if total_value_with_pnl >= TradingConfig.PORTFOLIO_THRESHOLD_FOR_MAX_LOTS:
            return 10
        else:
            return TradingConfig.MAX_LOTS_PER_STOCK
    
    def execute_buy(self, symbol: str, current_price: float, timestamp: datetime, reason: str, daily_indicators: pd.Series) -> Optional[Dict]:
        """Execute a buy transaction"""
        quantity = self.calculate_quantity(current_price)
        transaction_amount = quantity * current_price
        trade_date = timestamp.date()
        
        # Check if transaction amount exceeds single transaction limit
        if transaction_amount > TradingConfig.MAX_SINGLE_TRANSACTION:
            # Log missed opportunity
            missed_trade = {
                'date': trade_date,
                'timestamp': timestamp,
                'symbol': symbol,
                'action': 'BUY_MISSED',
                'price': current_price,
                'quantity': quantity,
                'amount': transaction_amount,
                'reason': f"Transaction amount ₹{transaction_amount:.2f} exceeds single transaction limit ₹{TradingConfig.MAX_SINGLE_TRANSACTION}",
                'avg_50_day_close': daily_indicators['avg_50_day_close'],
                'close_3_days_ago': daily_indicators['close_3_days_ago'],
                'daily_total_investment_so_far': self.daily_total_investment
            }
            self.missed_opportunities.append(missed_trade)
            # logger.info(f"Missed buy opportunity for {symbol}: Transaction limit exceeded")
            
            # Log to daily transaction file
            # self.daily_logger.info(f"MISSED | {timestamp.strftime('%Y-%m-%d %H:%M:%S')} | {symbol} | Qty: {quantity} | Price: ₹{current_price:.2f} | Amount: ₹{transaction_amount:.2f} | Reason: Transaction limit exceeded")
            
            return None
        
        # Check total daily investment limit across all stocks
        if self.daily_total_investment + transaction_amount > TradingConfig.MAX_DAILY_INVESTMENT:
            # Log missed opportunity
            missed_trade = {
                'date': trade_date,
                'timestamp': timestamp,
                'symbol': symbol,
                'action': 'BUY_MISSED',
                'price': current_price,
                'quantity': quantity,
                'amount': transaction_amount,
                'reason': f"Daily total investment limit would be exceeded. Current total: ₹{self.daily_total_investment:.2f}",
                'avg_50_day_close': daily_indicators['avg_50_day_close'],
                'close_3_days_ago': daily_indicators['close_3_days_ago'],
                'daily_total_investment_so_far': self.daily_total_investment
            }
            self.missed_opportunities.append(missed_trade)
            # logger.info(f"Missed buy opportunity for {symbol}: Daily total investment limit would be exceeded")
            
            # Log to daily transaction file
            # self.daily_logger.info(f"MISSED | {timestamp.strftime('%Y-%m-%d %H:%M:%S')} | {symbol} | Qty: {quantity} | Price: ₹{current_price:.2f} | Amount: ₹{transaction_amount:.2f} | Reason: Daily total limit exceeded (Current total: ₹{self.daily_total_investment:.2f})")
            
            return None
        
        # Check maximum lots per stock limit (dynamic based on portfolio value)
        current_lots = len(self.position_lots[symbol]) if symbol in self.position_lots else 0
        max_lots_allowed = self.get_dynamic_max_lots_per_stock()
        
        if current_lots >= max_lots_allowed:
            # Log missed opportunity
            missed_trade = {
                'date': trade_date,
                'timestamp': timestamp,
                'symbol': symbol,
                'action': 'BUY_MISSED',
                'price': current_price,
                'quantity': quantity,
                'amount': transaction_amount,
                'reason': f"Maximum lots per stock limit reached. Current lots: {current_lots}/{max_lots_allowed}",
                'avg_50_day_close': daily_indicators['avg_50_day_close'],
                'close_3_days_ago': daily_indicators['close_3_days_ago'],
                'daily_total_investment_so_far': self.daily_total_investment
            }
            self.missed_opportunities.append(missed_trade)
            logger.info(f"Missed buy opportunity for {symbol}: Maximum {max_lots_allowed} lots already held ({current_lots} lots)")
            
            # Log to daily transaction file - REMOVED
            
            return None
        
        # Check available capital
        if transaction_amount > self.available_capital:
            # Log missed opportunity
            missed_trade = {
                'date': trade_date,
                'timestamp': timestamp,
                'symbol': symbol,
                'action': 'BUY_MISSED',
                'price': current_price,
                'quantity': quantity,
                'amount': transaction_amount,
                'reason': f"Insufficient capital. Available: ₹{self.available_capital:.2f}, Required: ₹{transaction_amount:.2f}",
                'avg_50_day_close': daily_indicators['avg_50_day_close'],
                'close_3_days_ago': daily_indicators['close_3_days_ago'],
                'daily_total_investment_so_far': self.daily_total_investment
            }
            self.missed_opportunities.append(missed_trade)
            # logger.info(f"Missed buy opportunity for {symbol}: Insufficient capital")
            
            # Log to daily transaction file
            # self.daily_logger.info(f"MISSED | {timestamp.strftime('%Y-%m-%d %H:%M:%S')} | {symbol} | Qty: {quantity} | Price: ₹{current_price:.2f} | Amount: ₹{transaction_amount:.2f} | Reason: Insufficient capital (Available: ₹{self.available_capital:.2f})")
            
            return None
        
        # Execute buy using consolidated position management
        # Add to consolidated portfolio with FIFO lot tracking
        self.add_position_lot(symbol, quantity, current_price, trade_date, timestamp, daily_indicators)
        
        # Keep legacy portfolio for backward compatibility (will be deprecated)
        position = {
            'symbol': symbol,
            'buy_date': trade_date,
            'buy_timestamp': timestamp,
            'buy_price': current_price,
            'quantity': quantity,
            'amount': transaction_amount,
            'max_price': current_price,
            'max_price_timestamp': timestamp,
            'buy_reason': reason,
            'avg_50_day_at_buy': daily_indicators['avg_50_day_close'],
            'close_3_days_ago_at_buy': daily_indicators['close_3_days_ago'],
            'rsi_at_buy': daily_indicators['RSI']
        }
        
        self.portfolio.append(position)
        self.daily_total_investment += transaction_amount
        
        # Update capital and investment tracking
        self.available_capital -= transaction_amount
        self.total_capital_deployed += transaction_amount
        self.cumulative_invested_amount += transaction_amount
        
        # Log transaction with detailed metadata
        transaction = {
            'date': trade_date,
            'timestamp': timestamp,
            'symbol': symbol,
            'action': 'BUY',
            'price': current_price,
            'quantity': quantity,
            'amount': transaction_amount,
            'reason': reason,
            'avg_50_day_close': daily_indicators['avg_50_day_close'],
            'close_3_days_ago': daily_indicators['close_3_days_ago'],
            'rsi_at_buy': daily_indicators['RSI'],
            'daily_total_investment_so_far': self.daily_total_investment
        }
        self.transaction_log.append(transaction)
        
        # Log to daily transaction logger
        self.daily_tx_logger.info(f"BUY: {symbol} | Qty: {quantity} | Price: ₹{current_price:.2f} | Amount: ₹{transaction_amount:.2f} | Reason: {reason}")
        
        # Use actual timestamp
        timestamp_str = timestamp.strftime('%H:%M:%S')
        
        # Get consolidated position info for logging
        consolidated_info = ""
        if symbol in self.consolidated_portfolio:
            cp = self.consolidated_portfolio[symbol]
            consolidated_info = f" | Consolidated: {cp['total_quantity']} qty @ avg ₹{cp['avg_cost']:.2f} ({cp['total_lots']} lots)"
        
        # Calculate average buying price for logging
        avg_buying_price = self.consolidated_portfolio[symbol]['avg_cost'] if symbol in self.consolidated_portfolio else current_price
        
        # Format RSI for logging
        rsi_str = f"{daily_indicators['RSI']:.1f}" if pd.notna(daily_indicators['RSI']) else "N/A"
        
        logger.info(f"BUY executed [{timestamp_str}]: {symbol} - {quantity} shares at ₹{current_price:.2f} = ₹{transaction_amount:.2f} | Available Capital: ₹{self.available_capital:.2f} | 50-day avg: ₹{daily_indicators['avg_50_day_close']:.2f} | 3-day ago: ₹{daily_indicators['close_3_days_ago']:.2f} | RSI: {rsi_str}{consolidated_info}")
        
        # Log to daily transaction file - REMOVED
        
        # Log to CSV with consolidated quantity and average buying price
        currently_held_qty = self.get_consolidated_position_quantity(symbol)
        self._log_transaction_csv(
            date=trade_date,
            stock_name=symbol,
            action='BUY',
            price=current_price,
            quantity=quantity,
            currently_held_qty=currently_held_qty,
            avg_buying_price=avg_buying_price,
            reason=reason,
            timestamp=timestamp,
            rsi=daily_indicators['RSI']
        )
        
        return position
    
    def execute_sell(self, position: Dict, current_price: float, timestamp: datetime, reason: str, daily_indicators: pd.Series) -> Dict:
        """Execute a sell transaction"""
        symbol = position['symbol']
        quantity = position['quantity']
        sell_amount = quantity * current_price
        buy_amount = position['amount']
        trade_date = timestamp.date()
        
        pnl = sell_amount - buy_amount
        pnl_percent = (pnl / buy_amount) * 100
        
        # Update available capital with sell proceeds (includes original capital + profit/loss)
        self.available_capital += sell_amount
        
        # Calculate holding period in days
        holding_days = (timestamp.date() - position['buy_date']).days
        
        # Track profit/loss transactions for analytics
        transaction_data = {
            'date': trade_date,
            'timestamp': timestamp,
            'symbol': symbol,
            'pnl': pnl,
            'pnl_percent': pnl_percent,
            'sell_amount': sell_amount,
            'buy_amount': buy_amount,
            'holding_days': holding_days
        }
        
        if pnl > 0:
            self.profit_transactions.append(transaction_data)
        else:
            self.loss_transactions.append(transaction_data)
        
        # Log transaction with detailed metadata
        transaction = {
            'date': trade_date,
            'timestamp': timestamp,
            'symbol': symbol,
            'action': 'SELL',
            'price': current_price,
            'quantity': quantity,
            'amount': sell_amount,
            'reason': reason,
            'buy_price': position['buy_price'],
            'buy_date': position['buy_date'],
            'buy_timestamp': position.get('buy_timestamp'),
            'pnl': pnl,
            'pnl_percent': pnl_percent,
            'max_price': position['max_price'],
            'max_price_timestamp': position.get('max_price_timestamp'),
            'holding_days': holding_days,
            'avg_50_day_at_buy': position['avg_50_day_at_buy'],
            'close_3_days_ago_at_buy': position['close_3_days_ago_at_buy'],
            'rsi_at_buy': position['rsi_at_buy'],
            'avg_50_day_at_sell': daily_indicators['avg_50_day_close'],
            'close_3_days_ago_at_sell': daily_indicators['close_3_days_ago'],
            'rsi_at_sell': daily_indicators['RSI']
        }
        self.transaction_log.append(transaction)
        
        # Log to daily transaction logger
        self.daily_tx_logger.info(f"SELL: {symbol} | Qty: {quantity} | Price: ₹{current_price:.2f} | Amount: ₹{sell_amount:.2f} | PnL: ₹{pnl:.2f} ({pnl_percent:.2f}%) | Reason: {reason}")
        
        # Update cumulative realized P&L immediately
        self.cumulative_realized_pnl += pnl
        
        # Use actual timestamp
        timestamp_str = timestamp.strftime('%H:%M:%S')
        pnl_vs_seed_percent = (pnl / TradingConfig.SEED_AMOUNT) * 100
        rsi_str = f"{daily_indicators['RSI']:.1f}" if pd.notna(daily_indicators['RSI']) else "N/A"
        
        # Get average buying price from consolidated portfolio for logging
        avg_buying_price = self.consolidated_portfolio[symbol]['avg_cost'] if symbol in self.consolidated_portfolio else position['buy_price']
        
        logger.info(f"SELL executed [{timestamp_str}]: {symbol} - {quantity} shares at ₹{current_price:.2f} = ₹{sell_amount:.2f} | PnL: ₹{pnl:.2f} ({pnl_percent:.2f}% vs trade, {pnl_vs_seed_percent:.2f}% vs seed) | Available Capital: ₹{self.available_capital:.2f} | Held: {holding_days} days | RSI: {rsi_str}")
        
        # Log to daily transaction file - REMOVED
        
        # Log to CSV
        currently_held_qty = sum(p['quantity'] for p in self.portfolio if p['symbol'] == symbol) - quantity
        self._log_transaction_csv(
            date=trade_date,
            stock_name=symbol,
            action='SELL',
            price=current_price,
            quantity=quantity,
            currently_held_qty=currently_held_qty,
            avg_buying_price=avg_buying_price,
            reason=reason,
            timestamp=timestamp,
            rsi=daily_indicators['RSI'],
            pnl=pnl,
            pnl_percent=pnl_percent,
            days_held=holding_days
        )
        
        return transaction
    
    def update_portfolio_max_prices(self, symbol: str, current_price: float, timestamp: datetime):
        """Update max prices for positions of this symbol"""
        for position in self.portfolio:
            if position['symbol'] == symbol and current_price > position['max_price']:
                position['max_price'] = current_price
                position['max_price_timestamp'] = timestamp
    
    def process_end_of_day(self, date):
        """Process end of day summary"""        
        # Get today's transactions
        today_transactions = [t for t in self.transaction_log if t['date'] == date]
        today_buys = [t for t in today_transactions if t['action'] == 'BUY']
        today_sells = [t for t in today_transactions if t['action'] == 'SELL']
        today_missed = [m for m in self.missed_opportunities if m['date'] == date]
        
        # Calculate daily summary
        total_invested = sum(t['amount'] for t in today_buys)
        total_sold = sum(t['amount'] for t in today_sells)
        total_pnl = sum(t.get('pnl', 0) for t in today_sells)
        
        # Update cumulative P&L tracking
        self.cumulative_realized_pnl += total_pnl
        
        # Get unique stocks traded today for portfolio valuation
        today_symbols = set(t['symbol'] for t in today_transactions)
        today_data = self.daily_data[self.daily_data['date'] == date]
        
        # Calculate portfolio value and unrealized PnL using consolidated positions
        portfolio_value = 0
        unrealized_pnl = 0
        current_prices = {}
        
        # Build current price dictionary from today's data and update latest prices
        for _, row in today_data.iterrows():
            current_prices[row['symbol']] = row['close']
            # Update latest prices for unrealized P&L calculation
            self.latest_prices[row['symbol']] = row['close']
        
        # Use consolidated portfolio for accurate valuation
        portfolio_value, unrealized_pnl = self.calculate_portfolio_value(current_prices)
        
        # Update cumulative unrealized P&L
        self.cumulative_unrealized_pnl = unrealized_pnl
        
        # Calculate total trading amount for the day
        total_traded_amount = total_invested + total_sold
        
        # Calculate enhanced metrics using consolidated positions
        portfolio_summary = self.get_portfolio_summary()
        
        # For daily summary with current market prices, calculate total value correctly
        # Available Capital already includes realized P&L from completed sales
        # Portfolio Value at current prices includes unrealized P&L
        # Total Value = Available Capital + Portfolio Value (both components include their respective P&L)
        daily_total_value = self.available_capital + portfolio_value
        daily_total_value_percent = (daily_total_value / TradingConfig.SEED_AMOUNT) * 100
        
        daily_summary = {
            'date': date,
            'total_buys': len(today_buys),
            'total_sells': len(today_sells),
            'total_invested': total_invested,
            'total_sold': total_sold,
            'realized_pnl': total_pnl,
            'unrealized_pnl': unrealized_pnl,
            'portfolio_value': portfolio_value,
            'active_positions': len(self.consolidated_portfolio),
            'active_lots': portfolio_summary['total_lots'],
            'unique_stocks': len(self.consolidated_portfolio),
            'missed_opportunities': len(today_missed),
            'missed_potential_investment': sum(m.get('amount', 0) for m in today_missed),
            # Enhanced metrics - use corrected daily total value for market-based calculations
            'available_capital': self.available_capital,
            'available_capital_percent': (self.available_capital / TradingConfig.SEED_AMOUNT) * 100,
            'portfolio_value_percent': (portfolio_value / TradingConfig.SEED_AMOUNT) * 100,
            'total_value': daily_total_value,  # Use market-based total value
            'total_value_percent': daily_total_value_percent,
            'total_pnl': portfolio_summary['total_pnl'],
            'total_pnl_percent': portfolio_summary['total_pnl_percent']
        }
        
        self.daily_summaries.append(daily_summary)
        
        # Calculate P&L percentages
        daily_realized_pnl_percent = (total_pnl / TradingConfig.SEED_AMOUNT) * 100 if total_pnl != 0 else 0
        daily_unrealized_pnl_percent = (unrealized_pnl / TradingConfig.SEED_AMOUNT) * 100 if unrealized_pnl != 0 else 0
        cumulative_realized_pnl_percent = (self.cumulative_realized_pnl / TradingConfig.SEED_AMOUNT) * 100
        cumulative_unrealized_pnl_percent = (self.cumulative_unrealized_pnl / TradingConfig.SEED_AMOUNT) * 100
        
        # Log detailed summary only for days with activity
        if today_buys or today_sells or len(self.consolidated_portfolio) > 0:
            logger.info(f"End of day {date}: {len(today_buys)} buys, {len(today_sells)} sells, Realized PnL: ₹{total_pnl:.2f} ({daily_realized_pnl_percent:.2f}%), Unrealized PnL: ₹{unrealized_pnl:.2f} ({daily_unrealized_pnl_percent:.2f}%)")
            logger.info(f"Cumulative Realized P&L: ₹{self.cumulative_realized_pnl:.2f} ({cumulative_realized_pnl_percent:.2f}%), Cumulative Unrealized P&L: ₹{self.cumulative_unrealized_pnl:.2f} ({cumulative_unrealized_pnl_percent:.2f}%), Available Capital: ₹{self.available_capital:.2f}")
            
            # Log to daily summary logger
            self.daily_summary_logger.info(f"Date: {date} | Buys: {len(today_buys)} | Sells: {len(today_sells)} | Invested: ₹{total_invested:.2f} | Sold: ₹{total_sold:.2f}")
            self.daily_summary_logger.info(f"Daily PnL: ₹{total_pnl:.2f} ({daily_realized_pnl_percent:.2f}%) | Unrealized: ₹{unrealized_pnl:.2f} ({daily_unrealized_pnl_percent:.2f}%) | Positions: {len(self.consolidated_portfolio)} | Available: ₹{self.available_capital:.2f}")
            self.daily_summary_logger.info(f"Portfolio Value: ₹{portfolio_value:.2f} | Total Value: ₹{daily_total_value:.2f} ({daily_total_value_percent:.2f}%) | Cum. Realized: ₹{self.cumulative_realized_pnl:.2f} | Cum. Unrealized: ₹{self.cumulative_unrealized_pnl:.2f}")
            self.daily_summary_logger.info("="*100)
            
            # Log detailed portfolio summary for days with transactions or weekly on Fridays
            date_obj = date if hasattr(date, 'weekday') else datetime.strptime(str(date), '%Y-%m-%d').date()
            is_friday = date_obj.weekday() == 4  # Friday = 4
            has_transactions = today_buys or today_sells
            has_positions = len(self.consolidated_portfolio) > 0
            
            # Show detailed summary on transaction days, Fridays, or when positions > 5
            if has_transactions or is_friday or len(self.consolidated_portfolio) >= 5:
                self.log_detailed_portfolio_summary(date, daily_summary)
        
        # Always log to CSV for all days with consolidated portfolio data
        start_portfolio_value = self.previous_portfolio_value
        self._log_daily_portfolio_csv(
            date=date,
            start_value=start_portfolio_value,
            end_value=portfolio_value,
            daily_realized_pnl=total_pnl,
            daily_unrealized_pnl=unrealized_pnl,
            total_positions=len(self.consolidated_portfolio),
            unique_stocks=len(self.consolidated_portfolio),
            daily_invested=total_invested,
            daily_sold=total_sold
        )
        
        # Update previous portfolio value for next day
        self.previous_portfolio_value = portfolio_value
        
        # Reset daily investment counter
        self.daily_total_investment = 0.0
    
    def simulate_trading(self) -> Dict:
        """Main trading simulation function with 5-minute intervals"""
        if self.daily_data.empty:
            logger.error("No daily indicator data available for simulation")
            return {}
        
        simulation_start_time = time.time()
        logger.info(f"Starting 5-minute interval trading simulation for {self.daily_data['symbol'].nunique()} stocks")
        logger.info(f"Processing daily indicators from {self.daily_data['date'].min()} to {self.daily_data['date'].max()}")
        
        current_date = None
        processed_days = 0
        
        # Group by date for efficient processing
        processing_start_time = time.time()
        for date, day_indicators in self.daily_data.groupby('date'):
            # Process end of previous day
            if current_date is not None and current_date != date:
                self.process_end_of_day(current_date)
            
            current_date = date
            processed_days += 1
            
            # Log start of new trading day - REMOVED
            
            if processed_days % 50 == 0:  # Log progress every 50 days
                elapsed_time = time.time() - processing_start_time
                avg_time_per_day = elapsed_time / processed_days if processed_days > 0 else 0
                logger.info(f"Processing date: {current_date} ({processed_days} days processed, {elapsed_time:.1f}s elapsed, {avg_time_per_day:.3f}s/day avg)")
            
            # Create date range for 5-minute data fetching
            market_start = datetime.combine(date, datetime.min.time().replace(
                hour=TradingConfig.MARKET_START_HOUR, 
                minute=TradingConfig.MARKET_START_MINUTE
            ))
            market_end = datetime.combine(date, datetime.min.time().replace(
                hour=TradingConfig.MARKET_END_HOUR, 
                minute=TradingConfig.MARKET_END_MINUTE
            ))
            
            # Step 1: Get intraday data for all symbols
            symbols_processed = 0
            symbols_skipped = 0
            symbol_data = {}  # Store intraday data for all symbols
            
            # Collect intraday data for all symbols
            for idx, indicators_row in day_indicators.iterrows():
                symbol = indicators_row['symbol']
                
                # Get x-minute data for this symbol and date
                five_min_data = self.get_x_min_historical_data(symbol, market_start, market_end)
                
                if five_min_data.empty:
                    symbols_skipped += 1
                    logger.warning(f"⚠️ Skipping {symbol} on {date} - No 5-minute data available")
                    continue
                
                symbols_processed += 1
                symbol_data[symbol] = {
                    'price_data': five_min_data,
                    'indicators': indicators_row
                }
            
            # Step 2: Process all timestamps chronologically with scoring-based buying
            if symbol_data:
                # Get all unique timestamps across all symbols
                all_timestamps = set()
                for symbol, data in symbol_data.items():
                    all_timestamps.update(data['price_data']['timestamp'].tolist())
                
                # Process each timestamp in chronological order
                for timestamp in sorted(all_timestamps):
                    # Step 2a: Process sells first (for this timestamp)
                    for symbol, data in symbol_data.items():
                        # Find price for this symbol at this timestamp
                        symbol_price_data = data['price_data'][data['price_data']['timestamp'] == timestamp]
                        if symbol_price_data.empty:
                            continue
                        
                        current_price = symbol_price_data.iloc[0]['price']
                        indicators_row = data['indicators']
                        
                        # Update trailing stop loss for existing positions of this symbol
                        self.update_trailing_stop_loss(symbol, current_price, timestamp)
                        
                        # Also update max prices for legacy portfolio (backward compatibility)
                        self.update_portfolio_max_prices(symbol, current_price, timestamp)
                        
                        # Check individual lot sell signals with FIFO constraints
                        if symbol in self.position_lots:
                            lots_to_sell = self.check_individual_lot_sell_signals(symbol, current_price)
                            if lots_to_sell:
                                # Execute individual lot sales
                                sell_transactions = self.sell_individual_lots(
                                    symbol, lots_to_sell, current_price, timestamp, indicators_row
                                )
                                
                                # Remove from legacy portfolio for backward compatibility
                                for transaction in sell_transactions:
                                    positions_to_remove = []
                                    for i, position in enumerate(self.portfolio):
                                        if (position['symbol'] == symbol and 
                                            position['buy_price'] == transaction['buy_price'] and
                                            position['buy_date'] == transaction['buy_date'] and
                                            position['quantity'] == transaction['quantity']):
                                            positions_to_remove.append(i)
                                            break
                                    
                                    # Remove positions in reverse order to maintain indices
                                    for i in reversed(positions_to_remove):
                                        self.portfolio.pop(i)
                    
                    # Step 2b: Collect and score all potential buy opportunities for this timestamp
                    buy_candidates = []
                    
                    for symbol, data in symbol_data.items():
                        # Find price for this symbol at this timestamp
                        symbol_price_data = data['price_data'][data['price_data']['timestamp'] == timestamp]
                        if symbol_price_data.empty:
                            continue
                        
                        current_price = symbol_price_data.iloc[0]['price']
                        indicators_row = data['indicators']
                        
                        # Check if this stock meets buy criteria
                        should_buy, buy_reason = self.check_buy_signal(current_price, indicators_row, symbol, date)
                        if should_buy:
                            # Calculate score for this buy opportunity
                            score = self.calculate_buy_score(current_price, indicators_row)
                            
                            buy_candidates.append({
                                'symbol': symbol,
                                'price': current_price,
                                'timestamp': timestamp,
                                'reason': buy_reason,
                                'indicators': indicators_row,
                                'score': score
                            })
                    
                    # Step 2c: Execute buys for highest-scoring candidates (within daily limits)
                    if buy_candidates:
                        # Sort by score descending (highest score first)
                        buy_candidates.sort(key=lambda x: x['score'], reverse=True)
                        
                        for candidate in buy_candidates:
                            # Check if we can still buy (within daily and capital limits)
                            quantity = self.calculate_quantity(candidate['price'])
                            transaction_amount = quantity * candidate['price']
                            
                            # Check limits
                            if (transaction_amount <= TradingConfig.MAX_SINGLE_TRANSACTION and
                                self.daily_total_investment + transaction_amount <= TradingConfig.MAX_DAILY_INVESTMENT and
                                transaction_amount <= self.available_capital):
                                
                                # Execute the buy (highest scoring candidates first)
                                position = self.execute_buy(
                                    candidate['symbol'], 
                                    candidate['price'], 
                                    candidate['timestamp'], 
                                    f"{candidate['reason']} (Score: {candidate['score']:.2f})", 
                                    candidate['indicators']
                                )
                                
                                if position:
                                    logger.debug(f"Executed buy for {candidate['symbol']} with score {candidate['score']:.2f}")
                            
                            # If we've hit daily limits, stop processing more candidates for this timestamp
                            if (self.daily_total_investment >= TradingConfig.MAX_DAILY_INVESTMENT or
                                self.available_capital < TradingConfig.MAX_SINGLE_TRANSACTION):
                                break
            
            # Log daily data summary
            if symbols_processed > 0 or symbols_skipped > 0:
                logger.info(f"📈 Day {date}: Processed {symbols_processed} symbols, Skipped {symbols_skipped} symbols (no data)")
        
        # Process final day
        if current_date:
            self.process_end_of_day(current_date)
        
        # Calculate final portfolio value
        current_portfolio_value = 0
        if self.portfolio:
            last_date_data = self.daily_data[self.daily_data['date'] == current_date]
            for position in self.portfolio:
                symbol = position['symbol']
                stock_data = last_date_data[last_date_data['symbol'] == symbol]
                if not stock_data.empty:
                    current_price = stock_data.iloc[0]['close']
                    current_portfolio_value += position['quantity'] * current_price
        
        # Print final portfolio summary with transaction analytics
        total_profit_loss = self.cumulative_realized_pnl + self.cumulative_unrealized_pnl
        
        # Calculate transaction analytics
        total_profit_transactions = len([tx for tx in self.profit_transactions])
        total_loss_transactions = len([tx for tx in self.loss_transactions])
        total_profit_amount = sum([tx['pnl'] for tx in self.profit_transactions])
        total_loss_amount = sum([tx['pnl'] for tx in self.loss_transactions])
        
        # Calculate percentages relative to seed amount
        total_profit_percent = (total_profit_amount / TradingConfig.SEED_AMOUNT) * 100 if total_profit_amount > 0 else 0
        total_loss_percent = (abs(total_loss_amount) / TradingConfig.SEED_AMOUNT) * 100 if total_loss_amount < 0 else 0
        total_pnl_percent = (total_profit_loss / TradingConfig.SEED_AMOUNT) * 100
        
        # Find max profit and loss transactions
        max_profit_trade = max(self.profit_transactions, key=lambda x: x['pnl'])['pnl'] if self.profit_transactions else 0
        max_loss_trade = min(self.loss_transactions, key=lambda x: x['pnl'])['pnl'] if self.loss_transactions else 0
        max_profit_trade_percent = (max_profit_trade / TradingConfig.SEED_AMOUNT) * 100 if max_profit_trade > 0 else 0
        max_loss_trade_percent = (abs(max_loss_trade) / TradingConfig.SEED_AMOUNT) * 100 if max_loss_trade < 0 else 0
        
        # Get final portfolio summary with enhanced metrics
        final_portfolio_summary = self.get_portfolio_summary()
        
        print(f"\n=== FINAL PORTFOLIO SUMMARY ===")
        print(f"Seed Capital: ₹{TradingConfig.SEED_AMOUNT:,.2f}")
        print(f"Available Capital: ₹{self.available_capital:,.2f} ({final_portfolio_summary['available_capital_percent']:.2f}%)")
        print(f"Total Capital Deployed: ₹{self.total_capital_deployed:,.2f}")
        print(f"Total Invested Amount: ₹{self.cumulative_invested_amount:,.2f}")
        # Calculate total sold amount from completed transactions
        total_sold_amount = sum(t['amount'] for t in self.transaction_log if t['action'] == 'SELL')
        print(f"Total Sold Amount: ₹{total_sold_amount:,.2f}")
        print(f"Total Realized P&L: ₹{self.cumulative_realized_pnl:,.2f} ({(self.cumulative_realized_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
        print(f"Total Unrealized P&L: ₹{self.cumulative_unrealized_pnl:,.2f} ({(self.cumulative_unrealized_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
        print(f"Total P&L (Realized + Unrealized): ₹{total_profit_loss:,.2f} ({total_pnl_percent:.2f}%)")
        print(f"Current Portfolio Value: ₹{current_portfolio_value:,.2f} ({final_portfolio_summary['portfolio_value_percent']:.2f}%)")
        print(f"Total Value (Capital + Portfolio + Realized P&L): ₹{final_portfolio_summary['total_value']:,.2f} ({final_portfolio_summary['total_value_percent']:.2f}%)")
        
        # Enhanced position information
        print(f"Number of Consolidated Positions: {len(self.consolidated_portfolio)}")
        print(f"Total Position Lots: {final_portfolio_summary['total_lots']}")
        
        # Calculate unique stocks and transactions from transaction log
        buy_transactions = [t for t in self.transaction_log if t['action'] == 'BUY']
        sell_transactions = [t for t in self.transaction_log if t['action'] == 'SELL']
        unique_stocks_traded = len(set(t['symbol'] for t in buy_transactions))
        
        print(f"Number of Unique Stocks Traded: {unique_stocks_traded}")
        print(f"Total Number of Transactions: {len(buy_transactions) + len(sell_transactions)}")
        
        # Calculate and display XIRR
        if len(self.transaction_log) > 1:
            final_date = datetime.now()
            xirr = self.calculate_xirr(self.transaction_log, current_portfolio_value + self.available_capital, final_date)
            print(f"XIRR (Extended Internal Rate of Return): {xirr:.2f}%")
        
        print(f"\n=== TRANSACTION ANALYTICS ===")
        print(f"Profit Transactions: {total_profit_transactions}")
        print(f"Total Profit Amount: ₹{total_profit_amount:,.2f} ({total_profit_percent:.2f}%)")
        print(f"Max Profit in a Trade: ₹{max_profit_trade:,.2f} ({max_profit_trade_percent:.2f}%)")
        print(f"Loss Transactions: {total_loss_transactions}")
        print(f"Total Loss Amount: ₹{total_loss_amount:,.2f} ({total_loss_percent:.2f}%)")
        print(f"Max Loss in a Trade: ₹{max_loss_trade:,.2f} ({max_loss_trade_percent:.2f}%)")
        print(f"Win Rate: {(total_profit_transactions/(total_profit_transactions+total_loss_transactions)*100):.1f}%" if (total_profit_transactions+total_loss_transactions) > 0 else "N/A")
        
        # Calculate additional stats from transaction data
        all_trade_pnls = [t.get('pnl', 0) for t in sell_transactions if t.get('pnl') is not None]
        max_single_profit = max(all_trade_pnls) if all_trade_pnls else 0
        min_single_loss = min(all_trade_pnls) if all_trade_pnls else 0
        
        # Calculate average hold days from sell transactions
        avg_hold_days = 0
        if sell_transactions:
            total_days = sum(t.get('days_held', 0) for t in sell_transactions if t.get('days_held'))
            avg_hold_days = total_days / len(sell_transactions) if total_days > 0 else 0
        
        print(f"Highest Single Trade Profit: ₹{max_single_profit:,.2f}")
        print(f"Highest Single Trade Loss: ₹{min_single_loss:,.2f}")
        print(f"Average Hold Days (Realized): {avg_hold_days:.1f} days")
        print(f"=== END SUMMARY ===")
        
        # Calculate and log total simulation time
        total_simulation_time = time.time() - simulation_start_time
        processing_time = time.time() - processing_start_time
        
        print(f"\n=== PERFORMANCE METRICS ===")
        print(f"Total Simulation Time: {total_simulation_time:.2f} seconds ({total_simulation_time/60:.1f} minutes)")
        print(f"Data Processing Time: {processing_time:.2f} seconds ({processing_time/60:.1f} minutes)")
        print(f"Days Processed: {processed_days}")
        print(f"Average Time per Day: {processing_time/processed_days:.3f} seconds")
        print(f"Daily Indicator Records: {len(self.daily_data):,}")
        print(f"5-minute intervals per day: {((TradingConfig.MARKET_END_HOUR * 60 + TradingConfig.MARKET_END_MINUTE) - (TradingConfig.MARKET_START_HOUR * 60 + TradingConfig.MARKET_START_MINUTE)) // TradingConfig.INTERVAL_MINUTES}")
        print(f"Processing Mode: 5-minute interval trading with real-time price execution")
        print(f"=== END PERFORMANCE ===")
        
        logger.info(f"Trading simulation completed in {total_simulation_time:.2f} seconds")
        logger.info(f"Processed {processed_days} days ({len(self.daily_data):,} daily indicator records) with 5-minute price intervals")
        
        # Log detailed transaction analytics to the log file
        logger.info("\n" + "="*60)
        logger.info("DETAILED TRANSACTION ANALYTICS")
        logger.info("="*60)
        logger.info(f"Total Completed Transactions: {len(sell_transactions)}")
        logger.info(f"Profit Transactions: {total_profit_transactions}")
        logger.info(f"Loss Transactions: {total_loss_transactions}")
        logger.info(f"Win Rate: {(total_profit_transactions/(total_profit_transactions+total_loss_transactions)*100):.1f}%" if (total_profit_transactions+total_loss_transactions) > 0 else "N/A")
        logger.info("")
        logger.info("PROFIT ANALYSIS:")
        logger.info(f"  Total Profit Amount: ₹{total_profit_amount:,.2f}")
        logger.info(f"  Profit Percentage (vs Seed): {total_profit_percent:.2f}%")
        logger.info(f"  Maximum Single Profit: ₹{max_profit_trade:,.2f} ({max_profit_trade_percent:.2f}%)")
        if self.profit_transactions:
            avg_profit = total_profit_amount / len(self.profit_transactions)
            logger.info(f"  Average Profit per Trade: ₹{avg_profit:,.2f}")
        logger.info("")
        logger.info("LOSS ANALYSIS:")
        logger.info(f"  Total Loss Amount: ₹{total_loss_amount:,.2f}")
        logger.info(f"  Loss Percentage (vs Seed): {total_loss_percent:.2f}%")
        logger.info(f"  Maximum Single Loss: ₹{max_loss_trade:,.2f} ({max_loss_trade_percent:.2f}%)")
        if self.loss_transactions:
            avg_loss = total_loss_amount / len(self.loss_transactions)
            logger.info(f"  Average Loss per Trade: ₹{avg_loss:,.2f}")
        logger.info("")
        logger.info("NET PERFORMANCE:")
        logger.info(f"  Net Trading P&L: ₹{total_profit_amount + total_loss_amount:,.2f}")
        logger.info(f"  Total P&L (Realized + Unrealized): ₹{total_profit_loss:,.2f} ({total_pnl_percent:.2f}%)")
        logger.info("="*60)
        
        # Compile results
        buy_transactions = [t for t in self.transaction_log if t['action'] == 'BUY']
        sell_transactions = [t for t in self.transaction_log if t['action'] == 'SELL']
        
        results = {
            'total_transactions': len(self.transaction_log),
            'total_buy_transactions': len(buy_transactions),
            'total_sell_transactions': len(sell_transactions),
            'active_positions': len(self.portfolio),
            'unique_stocks_traded': len(set(t['symbol'] for t in buy_transactions)),
            'total_invested': sum(t['amount'] for t in buy_transactions),
            'total_sold': sum(t['amount'] for t in sell_transactions),
            'total_realized_pnl': sum(t.get('pnl', 0) for t in sell_transactions),
            'missed_opportunities': len(self.missed_opportunities),
            'days_processed': processed_days
        }
        
        return results
    
    def send_telegram_message(self, message: str) -> bool:
        """Send message to Telegram"""
        try:
            if not TradingConfig.TELEGRAM_BOT_TOKEN or not TradingConfig.TELEGRAM_CHAT_ID:
                logger.warning("Telegram bot token or chat ID not configured. Skipping Telegram message.")
                return False
                
            if TradingConfig.TELEGRAM_BOT_TOKEN == "YOUR_BOT_TOKEN_HERE" or TradingConfig.TELEGRAM_CHAT_ID == "YOUR_CHAT_ID_HERE":
                logger.warning("Telegram bot token or chat ID not properly configured. Skipping Telegram message.")
                return False
            
            url = f"https://api.telegram.org/bot{TradingConfig.TELEGRAM_BOT_TOKEN}/sendMessage"
            
            # Split long messages into smaller chunks (Telegram has a 4096 character limit)
            max_length = 4000  # Leave some buffer
            messages = []
            
            if len(message) <= max_length:
                messages.append(message)
            else:
                # Split by lines to keep formatting
                lines = message.split('\n')
                current_chunk = ""
                
                for line in lines:
                    if len(current_chunk + line + '\n') <= max_length:
                        current_chunk += line + '\n'
                    else:
                        if current_chunk:
                            messages.append(current_chunk.rstrip())
                        current_chunk = line + '\n'
                
                if current_chunk:
                    messages.append(current_chunk.rstrip())
            
            # Send each chunk
            success = True
            for i, msg in enumerate(messages):
                if len(messages) > 1:
                    msg = f"📊 Part {i+1}/{len(messages)}\n\n{msg}"
                
                payload = {
                    'chat_id': TradingConfig.TELEGRAM_CHAT_ID,
                    'text': msg,
                    'parse_mode': 'HTML'
                }
                
                response = requests.post(url, json=payload, timeout=30)
                
                if response.status_code == 200:
                    logger.info(f"Telegram message part {i+1}/{len(messages)} sent successfully")
                else:
                    logger.error(f"Failed to send Telegram message part {i+1}: {response.status_code} - {response.text}")
                    success = False
                
                # Small delay between messages
                if i < len(messages) - 1:
                    time.sleep(1)
            
            return success
            
        except Exception as e:
            logger.error(f"Error sending Telegram message: {e}")
            return False
    
    def send_telegram_file(self, file_path: str, caption: str = "") -> bool:
        """Send file to Telegram"""
        try:
            if not TradingConfig.TELEGRAM_BOT_TOKEN or not TradingConfig.TELEGRAM_CHAT_ID:
                logger.warning("Telegram bot token or chat ID not configured. Skipping file upload.")
                return False
                
            if TradingConfig.TELEGRAM_BOT_TOKEN == "YOUR_BOT_TOKEN_HERE" or TradingConfig.TELEGRAM_CHAT_ID == "YOUR_CHAT_ID_HERE":
                logger.warning("Telegram bot token or chat ID not properly configured. Skipping file upload.")
                return False
            
            if not os.path.exists(file_path):
                logger.error(f"File not found: {file_path}")
                return False
            
            url = f"https://api.telegram.org/bot{TradingConfig.TELEGRAM_BOT_TOKEN}/sendDocument"
            
            with open(file_path, 'rb') as file:
                files = {'document': file}
                data = {
                    'chat_id': TradingConfig.TELEGRAM_CHAT_ID,
                    'caption': caption
                }
                
                response = requests.post(url, files=files, data=data, timeout=60)
                
                if response.status_code == 200:
                    logger.info(f"File {os.path.basename(file_path)} sent to Telegram successfully")
                    return True
                else:
                    logger.error(f"Failed to send file to Telegram: {response.status_code} - {response.text}")
                    return False
                    
        except Exception as e:
            logger.error(f"Error sending file to Telegram: {e}")
            return False
    
    def generate_telegram_summary(self) -> str:
        """Generate comprehensive summary for Telegram"""
        # Get final portfolio summary
        portfolio_summary = self.get_portfolio_summary()
        
        # Calculate final metrics
        total_pnl = self.cumulative_realized_pnl + self.cumulative_unrealized_pnl
        total_pnl_percent = (total_pnl / TradingConfig.SEED_AMOUNT) * 100
        
        # Calculate transaction analytics
        sell_transactions = [t for t in self.transaction_log if t['action'] == 'SELL']
        profit_transactions = [t for t in sell_transactions if t.get('pnl', 0) > 0]
        loss_transactions = [t for t in sell_transactions if t.get('pnl', 0) < 0]
        
        total_profit_amount = sum(t['pnl'] for t in profit_transactions)
        total_loss_amount = sum(t['pnl'] for t in loss_transactions)
        
        win_rate = (len(profit_transactions) / len(sell_transactions) * 100) if sell_transactions else 0
        
        # Calculate XIRR
        current_portfolio_value = sum(pos['total_amount'] for pos in self.consolidated_portfolio.values())
        final_xirr = self.calculate_xirr(self.transaction_log, current_portfolio_value, datetime.now())
        
        summary = f"""🚀 <b>NIFTY 100 TRADING SIMULATION COMPLETED</b>

💰 <b>FINANCIAL OVERVIEW</b>
• Seed Capital: ₹{TradingConfig.SEED_AMOUNT:,}
• Available Capital: ₹{self.available_capital:,.0f} ({(self.available_capital/TradingConfig.SEED_AMOUNT)*100:.1f}%)
• Portfolio Value: ₹{portfolio_summary['portfolio_value']:,.0f}
• Total Value: ₹{portfolio_summary['total_value']:,.0f} ({portfolio_summary['total_value_percent']:.1f}%)

📈 <b>P&L BREAKDOWN</b>
• Realized P&L: ₹{self.cumulative_realized_pnl:,.0f} ({(self.cumulative_realized_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)
• Unrealized P&L: ₹{self.cumulative_unrealized_pnl:,.0f} ({(self.cumulative_unrealized_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)
• Total P&L: ₹{total_pnl:,.0f} ({total_pnl_percent:.2f}%)
• XIRR: {final_xirr:.2f}%

📊 <b>PORTFOLIO STATISTICS</b>
• Active Positions: {len(self.consolidated_portfolio)} stocks
• Total Lots: {sum(len(lots) for lots in self.position_lots.values())}
• Unique Stocks Traded: {len(set(t['symbol'] for t in self.transaction_log if t['action'] == 'BUY'))}
• Total Transactions: {len(self.transaction_log)}

⚡ <b>TRADING PERFORMANCE</b>
• Profit Trades: {len(profit_transactions)} (₹{total_profit_amount:,.0f})
• Loss Trades: {len(loss_transactions)} (₹{total_loss_amount:,.0f})
• Win Rate: {win_rate:.1f}%
• Max Single Profit: ₹{max([t['pnl'] for t in profit_transactions], default=0):,.0f}
• Max Single Loss: ₹{min([t['pnl'] for t in loss_transactions], default=0):,.0f}"""

        # Add top positions if available
        if self.consolidated_portfolio:
            summary += f"\n\n🔝 <b>TOP OPEN POSITIONS</b>\n"
            sorted_positions = sorted(self.consolidated_portfolio.items(), 
                                    key=lambda x: x[1]['total_amount'], reverse=True)[:5]
            
            for symbol, position in sorted_positions:
                lots = len(self.position_lots[symbol])
                value = position['total_amount']
                summary += f"• {symbol}: ₹{value:,.0f} ({position['total_quantity']} qty, {lots} lots)\n"
        
        summary += f"\n⏱️ Simulation completed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        
        return summary
    
    def send_simulation_results_to_telegram(self):
        """Send simulation results and files to Telegram"""
        try:
            logger.info("Sending simulation results to Telegram...")
            
            # Generate and send summary message
            summary_message = self.generate_telegram_summary()
            message_sent = self.send_telegram_message(summary_message)
            
            if not message_sent:
                logger.warning("Failed to send summary message to Telegram")
                return False
            
            # List of files to send
            files_to_send = [
                ("trading_results/transactions.csv", "📊 Complete Transaction Log"),
                ("trading_results/daily_summaries.csv", "📅 Daily Portfolio Summaries"),
                ("trading_results/active_portfolio.csv", "💼 Current Active Portfolio"),
                ("trading_results/missed_opportunities.csv", "❌ Missed Trading Opportunities")
            ]
            
            # Send each file
            files_sent = 0
            for file_path, caption in files_to_send:
                if os.path.exists(file_path):
                    if self.send_telegram_file(file_path, caption):
                        files_sent += 1
                        time.sleep(2)  # Delay between file uploads
                    else:
                        logger.warning(f"Failed to send {file_path} to Telegram")
                else:
                    logger.warning(f"File not found: {file_path}")
            
            logger.info(f"Telegram integration completed. Sent {files_sent}/{len(files_to_send)} files.")
            return files_sent > 0
            
        except Exception as e:
            logger.error(f"Error in Telegram integration: {e}")
            return False
    
    def save_results(self):
        """Save all results to CSV files"""
        try:
            os.makedirs('trading_results', exist_ok=True)
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            
            # Save transaction log
            if self.transaction_log:
                transactions_df = pd.DataFrame(self.transaction_log)
                transactions_file = f"trading_results/transactions.csv"
                transactions_df.to_csv(transactions_file, index=False)
                logger.info(f"Transactions saved to {transactions_file}")
            
            # Save daily summaries
            if self.daily_summaries:
                summaries_df = pd.DataFrame(self.daily_summaries)
                summaries_file = f"trading_results/daily_summaries.csv"
                summaries_df.to_csv(summaries_file, index=False)
                logger.info(f"Daily summaries saved to {summaries_file}")
            
            # Save missed opportunities
            if self.missed_opportunities:
                missed_df = pd.DataFrame(self.missed_opportunities)
                missed_file = f"trading_results/missed_opportunities.csv"
                missed_df.to_csv(missed_file, index=False)
                logger.info(f"Missed opportunities saved to {missed_file}")
            
            # Save active portfolio
            if self.portfolio:
                portfolio_df = pd.DataFrame(self.portfolio)
                portfolio_file = f"trading_results/active_portfolio.csv"
                portfolio_df.to_csv(portfolio_file, index=False)
                logger.info(f"Active portfolio saved to {portfolio_file}")
            
        except Exception as e:
            logger.error(f"Error saving results: {e}")

def main():
    """Main function"""
    try:
        main_start_time = time.time()
        logger.info("="*60)
        logger.info("NIFTY 100 TRADING SIMULATOR STARTED")
        logger.info("="*60)
        
        # Initialize simulator
        init_start_time = time.time()
        simulator = TradingSimulator()
        init_time = time.time() - init_start_time
        logger.info(f"Simulator initialization completed in {init_time:.2f} seconds")
        
        # Log simulation start to daily loggers
        simulator.daily_summary_logger.info("="*60)
        simulator.daily_summary_logger.info("NIFTY 100 TRADING SIMULATION STARTED")
        simulator.daily_summary_logger.info(f"Seed Capital: ₹{TradingConfig.SEED_AMOUNT:,.2f}")
        simulator.daily_summary_logger.info(f"Date Range: {TradingConfig.START_DATE} to {TradingConfig.END_DATE}")
        simulator.daily_summary_logger.info("="*60)
        
        simulator.daily_tx_logger.info("="*60)
        simulator.daily_tx_logger.info("NIFTY 100 TRADING SIMULATION STARTED")
        simulator.daily_tx_logger.info(f"Seed Capital: ₹{TradingConfig.SEED_AMOUNT:,.2f}")
        simulator.daily_tx_logger.info("="*60)
        
        # Run simulation
        results = simulator.simulate_trading()
        
        # Save results
        save_start_time = time.time()
        simulator.save_results()
        save_time = time.time() - save_start_time
        logger.info(f"Results saved in {save_time:.2f} seconds")
        
        # Send results to Telegram
        telegram_start_time = time.time()
        try:
            telegram_success = simulator.send_simulation_results_to_telegram()
            telegram_time = time.time() - telegram_start_time
            if telegram_success:
                logger.info(f"Telegram integration completed successfully in {telegram_time:.2f} seconds")
            else:
                logger.info(f"Telegram integration completed with warnings in {telegram_time:.2f} seconds")
        except Exception as e:
            logger.error(f"Error in Telegram integration: {e}")
        
        # Display summary
        logger.info("\n" + "="*60)
        logger.info("NIFTY 100 TRADING SIMULATION RESULTS")
        logger.info("="*60)
        
        if results:
            logger.info(f"Seed Capital: ₹{TradingConfig.SEED_AMOUNT:,.2f}")
            logger.info(f"Days Processed: {results.get('days_processed', 0)}")
            logger.info(f"Total Transactions: {results.get('total_transactions', 0)}")
            logger.info(f"Buy Transactions: {results.get('total_buy_transactions', 0)}")
            logger.info(f"Sell Transactions: {results.get('total_sell_transactions', 0)}")
            logger.info(f"Active Positions: {results.get('active_positions', 0)}")
            logger.info(f"Unique Stocks Traded: {results.get('unique_stocks_traded', 0)}")
            logger.info(f"Total Invested: ₹{results.get('total_invested', 0):,.2f}")
            logger.info(f"Total Sold: ₹{results.get('total_sold', 0):,.2f}")
            logger.info(f"Total Realized P&L: ₹{results.get('total_realized_pnl', 0):,.2f} ({(results.get('total_realized_pnl', 0)/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
            logger.info(f"Total Unrealized P&L: ₹{simulator.cumulative_unrealized_pnl:,.2f} ({(simulator.cumulative_unrealized_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
            logger.info(f"Total P&L (Realized + Unrealized): ₹{results.get('total_realized_pnl', 0) + simulator.cumulative_unrealized_pnl:,.2f} ({((results.get('total_realized_pnl', 0) + simulator.cumulative_unrealized_pnl)/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
            logger.info(f"Missed Opportunities: {results.get('missed_opportunities', 0)}")
        else:
            logger.info("No results available - simulation may have failed")
        
        total_main_time = time.time() - main_start_time
        logger.info(f"\nTotal execution time: {total_main_time:.2f} seconds ({total_main_time/60:.1f} minutes)")
        logger.info("Simulation completed!")
        
        # End-of-simulation logging to daily loggers
        if results:
            # Final detailed portfolio summary
            final_portfolio_summary = simulator.get_portfolio_summary()
            final_total_value = simulator.available_capital + final_portfolio_summary['portfolio_value']
            final_total_pnl = results.get('total_realized_pnl', 0) + simulator.cumulative_unrealized_pnl
            
            # Enhanced final summary to main log
            logger.info("\n" + "="*80)
            logger.info("🏁 FINAL PORTFOLIO SUMMARY")
            logger.info("="*80)
            logger.info(f"💰 FINAL FINANCIAL OVERVIEW:")
            logger.info(f"   • Final Available Capital: ₹{simulator.available_capital:,.2f}")
            logger.info(f"   • Final Portfolio Value: ₹{final_portfolio_summary['portfolio_value']:,.2f}")
            logger.info(f"   • Final Total Value: ₹{final_total_value:,.2f} ({(final_total_value/TradingConfig.SEED_AMOUNT)*100:.1f}%)")
            logger.info(f"   • Net Gain/Loss: ₹{final_total_value - TradingConfig.SEED_AMOUNT:,.2f}")
            
            if simulator.consolidated_portfolio:
                logger.info(f"📋 FINAL OPEN POSITIONS ({len(simulator.consolidated_portfolio)} stocks):")
                for symbol, position in sorted(simulator.consolidated_portfolio.items()):
                    total_lots = len(simulator.position_lots.get(symbol, []))
                    current_value = position['total_quantity'] * position['avg_cost']
                    logger.info(f"   • {symbol:<12}: {position['total_quantity']:>4} qty @ ₹{position['avg_cost']:>7.2f} = ₹{current_value:>8,.0f} ({total_lots} lots)")
            logger.info("="*80)
            
            # Detailed logging to daily summary logger
            simulator.daily_summary_logger.info("="*60)
            simulator.daily_summary_logger.info("FINAL SIMULATION SUMMARY")
            simulator.daily_summary_logger.info("="*60)
            simulator.daily_summary_logger.info(f"Seed Capital: ₹{TradingConfig.SEED_AMOUNT:,.2f}")
            simulator.daily_summary_logger.info(f"Total Days Processed: {results.get('days_processed', 0)}")
            simulator.daily_summary_logger.info(f"Total Transactions: {results.get('total_transactions', 0)} (Buy: {results.get('total_buy_transactions', 0)}, Sell: {results.get('total_sell_transactions', 0)})")
            simulator.daily_summary_logger.info(f"Total Invested: ₹{results.get('total_invested', 0):,.2f} | Total Sold: ₹{results.get('total_sold', 0):,.2f}")
            simulator.daily_summary_logger.info(f"Final Realized P&L: ₹{results.get('total_realized_pnl', 0):,.2f} ({(results.get('total_realized_pnl', 0)/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
            simulator.daily_summary_logger.info(f"Final Unrealized P&L: ₹{simulator.cumulative_unrealized_pnl:,.2f} ({(simulator.cumulative_unrealized_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
            simulator.daily_summary_logger.info(f"Final Total P&L: ₹{final_total_pnl:,.2f} ({(final_total_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
            simulator.daily_summary_logger.info(f"Final Available Capital: ₹{simulator.available_capital:,.2f}")
            simulator.daily_summary_logger.info(f"Final Portfolio Value: ₹{final_portfolio_summary['portfolio_value']:,.2f}")
            simulator.daily_summary_logger.info(f"Final Total Value: ₹{final_total_value:,.2f} ({(final_total_value/TradingConfig.SEED_AMOUNT)*100:.1f}%)")
            simulator.daily_summary_logger.info(f"Active Positions: {results.get('active_positions', 0)} | Unique Stocks Traded: {results.get('unique_stocks_traded', 0)}")
            simulator.daily_summary_logger.info(f"Execution Time: {total_main_time:.2f} seconds ({total_main_time/60:.1f} minutes)")
            
            if simulator.consolidated_portfolio:
                simulator.daily_summary_logger.info("FINAL OPEN POSITIONS:")
                for symbol, position in sorted(simulator.consolidated_portfolio.items()):
                    total_lots = len(simulator.position_lots.get(symbol, []))
                    current_value = position['total_quantity'] * position['avg_cost']
                    simulator.daily_summary_logger.info(f"  {symbol}: {position['total_quantity']} qty @ ₹{position['avg_cost']:.2f} = ₹{current_value:,.0f} ({total_lots} lots)")
            
            simulator.daily_summary_logger.info("="*60)
            
            simulator.daily_tx_logger.info("="*60)
            simulator.daily_tx_logger.info("SIMULATION COMPLETED")
            simulator.daily_tx_logger.info(f"Total Transactions: {results.get('total_transactions', 0)} | Final P&L: ₹{final_total_pnl:,.2f} ({(final_total_pnl/TradingConfig.SEED_AMOUNT)*100:.2f}%)")
            simulator.daily_tx_logger.info("="*60)
        
    except Exception as e:
        logger.error(f"Error in main execution: {e}")
        raise

if __name__ == "__main__":
    main()
