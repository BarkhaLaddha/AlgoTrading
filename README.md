# NIFTY 100 Algorithmic Trading System

A comprehensive Python-based trading simulator that implements momentum-based trading strategies on NIFTY 100 stocks using real-time Zerodha Kite API data with advanced features including dynamic lot sizing, unrealized P&L tracking, and Telegram bot integration.

## 📋 Project Overview

This project consists of **six main components** that work together to create a complete algorithmic trading system:

### 1. **callback_server.py** 
- **Purpose**: Flask-based local server to handle Zerodha OAuth callbacks
- **Function**: Receives the `request_token` from Zerodha's authentication flow and displays it for access token generation
- **Location**: `/server/callback_server.py`

### 2. **generate_access_token.py**
- **Purpose**: Handles Zerodha Kite API authentication and access token generation
- **Function**: 
  - Generates login URL for Zerodha Kite Connect
  - Exchanges request token for access token
  - Saves access token to `access_token.txt` for reuse across all scripts
- **Location**: `/trading/generate_access_token.py`

### 3. **trading_utils.py** ⭐ **NEW**
- **Purpose**: Common utility functions for trading scripts
- **Function**:
  - Centralized access token management (`load_access_token()`, `save_access_token()`)
  - Eliminates code duplication across scripts
  - Provides consistent error handling and logging
- **Location**: `/trading/trading_utils.py`

### 4. **nifty50_historical_data.py** ⭐ **ENHANCED**
- **Purpose**: Comprehensive historical data fetcher with advanced technical indicators and **intelligent API chunking**
- **Function**:
  - Fetches historical OHLC data for all NIFTY 100 stocks from 2016-2025+ 
  - **🚀 NEW: Handles Kite API's 2000-day limit with intelligent chunking** - can fetch unlimited historical data
  - Calculates 9 technical indicators using **pandas-ta library**: `close_3_days_ago`, `avg_10_day_close`, `avg_20_day_close`, `avg_50_day_close`, `avg_200_day_close`, `52_week_high`, `52_week_low`, `RSI`, `Supertrend` (with direction)
  - **Enhanced progress tracking** with real-time chunk progress and visual indicators
  - Generates comprehensive dataset with 300,000+ records (9+ years of data)
  - **Robust error handling** - continues processing even if individual chunks/symbols fail
- **Location**: `/trading/nifty50_historical_data.py`

### 5. **nifty_trading_simulator.py** ⭐ **ENHANCED**
- **Purpose**: Advanced trading simulator with intelligent scoring-based buy logic, **dynamic lot sizing**, **unrealized P&L tracking**, and **improved XIRR calculation**
- **Function**:
  - Simulates momentum-based trading with 60-minute intervals on NIFTY 100 stocks
  - **🆕 Dynamic Lot Sizing**: Automatically increases max lots from 5 to 10 when portfolio value reaches ₹500,000
  - **🆕 Enhanced Unrealized P&L Tracking**: Individual lot-level P&L with days held for each position
  - **🆕 Improved XIRR Calculation**: Robust Newton-Raphson algorithm for accurate returns calculation
  - **Enhanced FIFO portfolio management** with consolidated position tracking
  - **Complete audit trail** with transaction-level metadata and comprehensive CSV exports
- **Location**: `/trading/nifty_trading_simulator.py`

### 6. **Telegram Bot Integration** ⭐ **NEW**
- **Purpose**: Automated result delivery and notification system
- **Function**:
  - **telegram_config.py**: External configuration for bot credentials
  - **send_results_to_telegram.py**: Standalone script for sending simulation results
  - **Built-in Telegram methods** in main simulator for automatic result delivery
  - Sends comprehensive analysis with all CSV files after simulation completion
- **Location**: `/trading/telegram_config.py`, `/trading/send_results_to_telegram.py`

## 🚀 Getting Started

### Prerequisites
- Python 3.8+ (Python 3.12+ recommended for pandas-ta)
- Zerodha Kite Connect API credentials (API Key & Secret)
- **Telegram Bot** (optional, for result notifications)
- Required Python packages: `kiteconnect`, `pandas`, `pandas-ta`, `flask`, `logging`, `numpy`, `requests`

### Installation Steps

1. **Clone the repository**
   ```bash
   git clone <your-repo-url>
   cd algotrading
   ```

2. **Install dependencies**
   ```bash
   pip install kiteconnect pandas pandas-ta flask numpy requests
   ```

3. **Setup API credentials**
   - Update `API_KEY` and `API_SECRET` in `generate_access_token.py`
   - The same credentials will be automatically used across all scripts via `trading_utils.py`

4. **Setup Telegram Bot (Optional)**
   ```bash
   # Create a new Telegram bot via @BotFather
   # Update telegram_config.py with your bot token and chat ID
   cp trading/telegram_config.py.example trading/telegram_config.py
   # Edit telegram_config.py with your credentials
   ```

## 📖 Step-by-Step Usage Guide

### Step 1: Start the Callback Server
```bash
cd server
python3 callback_server.py
```
- Server starts at `http://localhost:8080/callback`
- Keep this terminal window open throughout the authentication process
- You'll see the request token appear here after login

### Step 2: Generate Access Token
**In a new terminal window:**
```bash
cd trading
python3 generate_access_token.py
```

**Follow the authentication flow:**
1. Script displays a Zerodha login URL
2. Open the URL in your browser
3. Login with your Zerodha credentials
4. After successful login, you'll be redirected to callback server
5. Copy the `request_token` from the callback server terminal
6. Paste it back into the `generate_access_token.py` prompt
7. Access token will be generated and saved to `access_token.txt`
8. **🔄 All scripts now automatically load this token** - no need to update multiple files!

### Step 3: Fetch Historical Data ⭐ **ENHANCED**
```bash
python3 nifty50_historical_data.py
```
- **🚀 NEW: Automatically handles any date range** - no more 2000-day API limit errors!
- Fetches comprehensive historical data for NIFTY 100 stocks (2016-2025+ by default)
- **Intelligent chunking** breaks large requests into API-safe chunks automatically
- **Real-time progress tracking** shows chunk progress and success rates
- Creates `output/nifty50_historical_data.csv` with technical indicators
- **Robust error handling** - continues even if individual stocks/chunks fail

### Step 4: Run Trading Simulation ⭐ **ENHANCED**
```bash
python3 nifty_trading_simulator.py
```
- **🆕 NIFTY 100 Coverage**: Now simulates on all 100 NIFTY stocks for broader opportunities
- **🆕 Dynamic Lot Sizing**: Automatically increases max lots from 5 to 10 when portfolio reaches ₹500,000
- **🆕 Enhanced P&L Tracking**: Individual lot-level unrealized P&L with days held for each position
- **🆕 Improved XIRR Calculation**: Robust Newton-Raphson algorithm for accurate returns
- **🆕 Automatic Telegram Delivery**: Sends comprehensive results with CSV files to Telegram bot
- Enhanced FIFO position tracking with consolidated portfolio management

### Step 5: Send Results to Telegram ⭐ **NEW**
```bash
python3 send_results_to_telegram.py
```
- **📱 Instant Notifications**: Comprehensive trading summary delivered to your Telegram
- **📊 Detailed Analysis**: Complete simulation metrics with open positions and P&L breakdown
- **📁 File Attachments**: All 4 CSV files (transactions, daily summaries, active portfolio, missed opportunities)
- **🔍 Enhanced Message**: Includes simulation duration, CAGR, individual position details with unrealized P&L

## ⚙️ Configuration & Customization

The trading simulator can be extensively customized by modifying the `TradingConfig` class in `nifty_trading_simulator.py`:

### Core Trading Parameters ⭐ **UPDATED**
```python
class TradingConfig:
    # Capital Management
    SEED_AMOUNT = 100000                              # Starting capital (₹1,00,000)
    MAX_SINGLE_TRANSACTION = 20000                    # Maximum per trade (₹20,000)
    MAX_DAILY_INVESTMENT = 60000                      # Daily investment limit (₹60,000)
    MAX_LOTS_PER_STOCK = 5                           # Base maximum lots per stock
    PORTFOLIO_THRESHOLD_FOR_MAX_LOTS = 500000        # 🆕 Portfolio threshold to increase max lots to 10
    
    # Date Range - Now supports extended historical data
    START_DATE = datetime(2016, 1, 1).date()         # Simulation start (extended to 2016)
    END_DATE = datetime(2025, 10, 17).date()         # Simulation end
    
    # Buy/Sell Triggers
    PRICE_TOLERANCE_PERCENT = 3.0                     # Buy within 3% of 50-day avg
    RSI_THRESHOLD = 50.0                             # 🆕 RSI must cross above 50 for buy signal
    STOP_LOSS_PERCENT = 5.0                          # 5% trailing stop loss (moves up with price)
    TAKE_PROFIT_PERCENT = 12.5                       # Sell at 12.5% profit
    
    # Trading Frequency
    INTERVAL_MINUTES = 60                            # Check every 60 minutes
    MARKET_START_HOUR = 9                           # 9:15 AM
    MARKET_START_MINUTE = 15
    MARKET_END_HOUR = 15                            # 3:30 PM
    MARKET_END_MINUTE = 30
    
    # API Configuration - Now loads automatically from file! ⭐
    API_KEY = "your_api_key_here"
    API_SECRET = "your_api_secret_here"
    ACCESS_TOKEN = load_access_token()               # 🔄 Automatically loads from access_token.txt
```

### Dynamic Lot Sizing ⭐ **NEW**
The simulator now features **intelligent position scaling** based on portfolio performance:

```python
def get_dynamic_max_lots_per_stock(self) -> int:
    """
    Calculate dynamic maximum lots per stock based on total portfolio value.
    Returns 10 if total value >= ₹500,000, otherwise returns 5.
    """
    total_value_with_pnl = self.available_capital + self.cumulative_realized_pnl
    
    # Add value of all open positions at current cost
    for symbol, position in self.consolidated_portfolio.items():
        total_value_with_pnl += position['total_amount']
    
    if total_value_with_pnl >= TradingConfig.PORTFOLIO_THRESHOLD_FOR_MAX_LOTS:
        return 10  # Increased lot limit for larger portfolios
    else:
        return TradingConfig.MAX_LOTS_PER_STOCK  # Standard lot limit
```

**Benefits:**
- **🎯 Risk-Adjusted Scaling**: More positions allowed as portfolio grows
- **📈 Growth Accommodation**: System adapts to increased capital availability
- **⚖️ Balanced Risk**: Maintains concentration limits relative to portfolio size
- **🔧 Configurable Threshold**: Easy to adjust via `PORTFOLIO_THRESHOLD_FOR_MAX_LOTS` constant

### Telegram Bot Configuration ⭐ **NEW**

Set up automated result delivery to your Telegram:

```python
# telegram_config.py
TELEGRAM_BOT_TOKEN = "your_bot_token_here"  # Get from @BotFather
TELEGRAM_CHAT_ID = "your_chat_id_here"     # Your chat ID or group ID

def get_telegram_config():
    """Get Telegram configuration for bot messaging"""
    return {
        'bot_token': TELEGRAM_BOT_TOKEN,
        'chat_id': TELEGRAM_CHAT_ID
    }

def is_telegram_configured():
    """Check if Telegram bot is properly configured"""
    return (TELEGRAM_BOT_TOKEN and TELEGRAM_BOT_TOKEN != "your_bot_token_here" and
            TELEGRAM_CHAT_ID and TELEGRAM_CHAT_ID != "your_chat_id_here")
```

**Setup Steps:**
1. Create bot with @BotFather on Telegram
2. Get your chat ID (message @userinfobot)
3. Update `telegram_config.py` with your credentials
4. Run simulation - results automatically sent to Telegram!

**Features:**
- **📱 Instant Notifications**: Results delivered immediately after simulation
- **📊 Comprehensive Analysis**: Detailed metrics including CAGR, win rate, position details
- **📁 File Attachments**: All CSV files automatically uploaded
- **🔍 Individual Position Tracking**: Each open position with unrealized P&L
- **📅 Simulation Duration**: Start/end dates with total runtime
- **💰 Financial Breakdown**: Seed capital, current value, total P&L with percentages

**High-Frequency Trading:**
```python
INTERVAL_MINUTES = 15  # Check every 15 minutes
MAX_DAILY_INVESTMENT = 100000
```

### Portfolio Valuation Formula ⭐ **FIXED**

The simulator now uses the **corrected total value calculation**:

```python
# ✅ CORRECT FORMULA (current implementation)
total_portfolio_value = available_capital + current_portfolio_value

# ❌ PREVIOUS INCORRECT FORMULA (was double-counting)
# total_portfolio_value = available_capital + current_portfolio_value + realized_pnl

# EXPLANATION:
# available_capital = seed_amount + net_realized_pnl (already includes all completed trades)
# current_portfolio_value = sum(current_price * quantity) for all holdings
```

### Scoring Algorithm Customization

The buy scoring logic in `calculate_buy_score()` can be modified:
```python
def calculate_buy_score(self, current_price: float, daily_indicators: pd.Series) -> float:
    # Current: 50% avg_50_day + 50% close_3_days_ago
    # Customize weights here:
    avg_50_weight = 0.5  # Change to 0.7 for more emphasis on 50-day average
    lag_3_weight = 0.5   # Change to 0.3 to reduce 3-day lag importance
```

## 📊 Output Files & Data Analysis

### Log Files Location: `/trading/trading_logs/`

#### 1. **daily_transactions.log**
**Content**: Detailed transaction-by-transaction log with enhanced P&L tracking
**Format**: Timestamp | Action | Stock | Quantity | Price | Amount | Reasoning | Unrealized P&L
```
2024-01-02 09:15:00 | BUY | RELIANCE | 8 | ₹2,486.50 | ₹19,892.00 | 50-day avg: ₹2,455.30, RSI: 52.3
2024-01-02 14:30:00 | SELL | RELIANCE | 8 | ₹2,798.25 | ₹22,386.00 | PnL: ₹2,494.00 (12.5%) | Trail Stop
```

#### 2. **daily_summaries.log**
**Content**: End-of-day portfolio summaries with unrealized P&L and position details
**Format**: Date | Trades | P&L | Portfolio Value | Positions | Individual Lot Details
```
2024-01-02 | Buys: 3 | Sells: 1 | Realized P&L: ₹2,494.00 (2.49%) | Unrealized P&L: ₹1,250.00 | Portfolio: ₹98,456.00 | Positions: 5 (13 lots)
Open Positions: RELIANCE: 2 lots, ₹1,200 unrealized | TCS: 1 lot, ₹50 unrealized
```

#### 3. **trade_simulation_logs.log**
**Content**: System logs, errors, detailed execution flow, and dynamic lot sizing decisions

### CSV Files Location: `/trading/trading_results/`

#### 1. **transactions.csv** ⭐ **ENHANCED**
**Columns**: 
- `date`, `timestamp`, `symbol`, `action`, `price`, `quantity`, `amount`
- `reason`, `pnl`, `pnl_percent`, `holding_days`
- `avg_50_day_close`, `close_3_days_ago`, `rsi_at_buy`, `rsi_at_sell`
- `buy_price`, `buy_date`, `buy_timestamp`, `buy_amount` (for FIFO tracking)

#### 2. **daily_summaries.csv** ⭐ **ENHANCED**
**Columns**:
- `date`, `total_buys`, `total_sells`, `total_invested`, `total_sold`
- `realized_pnl`, `unrealized_pnl`, `portfolio_value`, `available_capital`
- `active_positions`, `active_lots`, `unique_stocks`, `missed_opportunities`
- `available_capital_percent`, `portfolio_value_percent`, `total_value`, `total_pnl`

#### 3. **active_portfolio.csv** ⭐ **ENHANCED**
**Columns**:
- `symbol`, `buy_date`, `buy_timestamp`, `buy_price`, `quantity`, `amount`
- `max_price`, `max_price_timestamp`, `buy_reason`
- `avg_50_day_at_buy`, `close_3_days_ago_at_buy`, `rsi_at_buy`

#### 4. **missed_opportunities.csv**
**Columns**:
- `date`, `timestamp`, `symbol`, `action`, `price`, `quantity`, `amount`
- `reason`, `avg_50_day_close`, `close_3_days_ago`, `daily_total_investment_so_far`

### Telegram Delivery ⭐ **NEW**
All CSV files are automatically sent to your Telegram bot with a comprehensive summary including:
- **📅 Simulation Period**: Start/end dates and duration
- **💰 Financial Overview**: Capital allocation and P&L breakdown
- **📊 Trading Statistics**: Transaction counts, win rates, performance metrics
- **💼 Open Positions**: Individual position details with unrealized P&L and days held
- **📈 Performance Metrics**: CAGR, total returns, and risk-adjusted metrics

### Data Analysis Examples

**Performance Metrics Available:**
- **CAGR**: Compound Annual Growth Rate for annualized returns
- **Win Rate**: Percentage of profitable trades
- **Average Holding Period**: Days per completed trade
- **Sharpe Ratio**: Risk-adjusted returns
- **Maximum Drawdown**: Largest portfolio decline
- **Total Return**: Absolute and percentage gains/losses
- **Unrealized P&L**: Current value vs cost for all open positions
- **Dynamic Lot Utilization**: Usage of increased lot limits based on portfolio growth

**Key Analytics:**
```
=== ENHANCED TRANSACTION ANALYTICS ===
Profit Transactions: 583 (47.8% win rate)
Total Realized P&L: ₹411,799.00 (411.80%)
Total Unrealized P&L: ₹541,365.00 (541.37%)
Combined P&L: ₹953,164.00 (953.16%)
Maximum Single Profit: ₹3,582.00 (2.49%)
Average Holding Days: 127.3 days
Portfolio Growth Factor: 10.53x (from ₹100K to ₹1.05M)
CAGR: 26.89% per annum (9.79 years)
Dynamic Lot Scaling: Activated at ₹500K portfolio value
```

## 🔧 Troubleshooting

### Common Issues

**1. Authentication Errors**
- Ensure callback server is running before generating access token
- Check API credentials are correct in `generate_access_token.py`
- **🔄 NEW: Access tokens expire daily** - simply re-run `generate_access_token.py` and all scripts will use the new token automatically

**2. Historical Data Issues ⭐ **ENHANCED**
- **API Limit Errors**: ✅ **SOLVED** - New chunking system handles unlimited date ranges automatically
- **Large Dataset Downloads**: The script now shows real-time progress and handles failures gracefully
- **Missing Data**: Check individual symbol/chunk logs for specific failures
- **Date Range Issues**: Verify your desired date range in the script's main() function

**3. Simulation Errors**
- Verify historical data file exists: `output/nifty50_historical_data.csv`
- Check available capital vs transaction limits
- Review start/end date compatibility with data range
- **🔧 Portfolio Valuation**: Fixed formula eliminates previous double-counting issues
- **🆕 Dynamic Lot Limits**: Monitor logs for lot scaling decisions based on portfolio value

**4. Performance Issues**
- **Large Simulations**: Progress tracking now shows real-time status
- **Memory Usage**: Chunking system processes data efficiently
- **API Rate Limits**: Built-in delays prevent rate limiting errors

**5. Telegram Integration Issues ⭐ **NEW**
- **Bot Configuration**: Ensure `telegram_config.py` has valid bot token and chat ID
- **Message Delivery**: Check internet connection and bot permissions
- **File Upload Errors**: Large CSV files may take time to upload, be patient
- **Character Limits**: Messages automatically split into chunks if too long
- **API Errors**: Verify bot token is active and chat ID is correct (test with @userinfobot)

### API Limitations & Solutions ⭐ **NEW**

**Kite API 2000-Day Limit:**
- **Problem**: Kite API restricts historical data requests to 2000 trading days maximum
- **Solution**: ✅ **SOLVED** - Intelligent chunking system automatically splits large requests
- **Benefits**: 
  - Can fetch **unlimited historical data** (years of data)
  - **Automatic error recovery** - continues even if individual chunks fail
  - **Progress tracking** - see exactly what's being downloaded
  - **Rate limiting protection** - built-in delays prevent API throttling

**Example Chunking Output:**
```
📊 Starting to fetch data for 49 NIFTY 50 stocks
📅 Date range: 2018-01-01 to 2025-10-18 (2847 days)
🔄 Estimated 2 chunks per symbol (max 1900 days per chunk)

🔄 Processing 1/49: RELIANCE
Chunk 1: Fetching RELIANCE data from 2018-01-01 to 2023-03-16 (1900 days)
✅ Chunk 1: Fetched 1291 records for RELIANCE
Chunk 2: Fetching RELIANCE data from 2023-03-17 to 2025-10-18 (946 days)
✅ Chunk 2: Fetched 672 records for RELIANCE
✅ RELIANCE: 1963 records processed successfully
```

### Performance Optimization ⭐ **ENHANCED**

**For Large Simulations:**
- **Extended Date Ranges**: Now supported seamlessly with automatic chunking
- **Memory Efficiency**: Improved data processing and deduplication
- **Progress Monitoring**: Real-time status updates with visual indicators
- **Error Recovery**: Robust handling of network issues and API failures

**Recommended Settings for Different Use Cases:**

**Quick Testing (1-2 years):**
```python
from_date = datetime(2023, 1, 1).date()
to_date = datetime(2024, 12, 31).date()
# Will require 1 chunk per symbol, fast download
```

**Comprehensive Analysis (5+ years):**
```python
from_date = datetime(2018, 1, 1).date()  
to_date = datetime.now().date()
# Will require 2-3 chunks per symbol, ~5-10 minutes download
```

**Maximum Historical Data (10+ years):**
```python
from_date = datetime(2010, 1, 1).date()
to_date = datetime.now().date()
# Will require 5-8 chunks per symbol, ~15-20 minutes download
```

## 📈 Advanced Features

### Intelligent API Chunking System ⭐ **NEW**
The historical data fetcher now includes a sophisticated chunking system that:
- **Automatically detects** when date ranges exceed Kite API's 2000-day limit
- **Intelligently splits** large requests into optimal chunks (1900 days each for safety)
- **Handles errors gracefully** - continues processing even if individual chunks fail
- **Provides real-time progress** with visual indicators (✅❌⚠️🔄📅📊📈)
- **Eliminates duplicate data** at chunk boundaries
- **Built-in rate limiting** to prevent API throttling

### Centralized Access Token Management ⭐ **NEW**
- **Single point of configuration**: Update `access_token.txt` once, used everywhere
- **Automatic loading**: All scripts load tokens dynamically via `trading_utils.py`
- **Error handling**: Graceful failure with helpful error messages
- **Logging integration**: Track token loading success/failure across scripts

### Corrected Portfolio Valuation ⭐ **FIXED**
The simulator now uses the mathematically correct formula:
```python
# ✅ CORRECT: Available Capital already includes realized P&L
total_value = available_capital + current_portfolio_value

# Where:
# available_capital = initial_seed + cumulative_realized_pnl
# current_portfolio_value = sum(current_price × quantity) for all holdings
```

**Benefits:**
- **Accurate P&L tracking** without double-counting
- **Realistic portfolio valuation** for performance analysis
- **Proper cash flow representation** in trading simulations

### Enhanced Buy Signal Logic ⭐ **NEW**

The simulator now implements sophisticated **5-criteria buy validation** for more precise entry signals:

#### **Buy Criteria (ALL must be met):**
1. **Price Tolerance**: Current price within 3% of 50-day moving average
   ```python
   # Current price must be close to 50-day average (prevents buying overvalued stocks)
   price_diff_percent = abs(current_price - avg_50_day_close) / avg_50_day_close * 100
   criterion_1 = price_diff_percent <= 3.0
   ```

2. **3-Day Momentum**: Current price at least 0.1% above price from 3 days ago  
   ```python
   # Stock must show recent upward momentum
   momentum_percent = (current_price - close_3_days_ago) / close_3_days_ago * 100
   criterion_2 = momentum_percent >= 0.1
   ```

3. **50-Day MA Slope Positive**: Today's 50-day MA > Yesterday's 50-day MA ⭐ **NEW**
   ```python
   # Moving average must be trending upward (bull market signal)
   # Compares current day's MA50 vs previous day's MA50 for same symbol
   criterion_3 = current_ma50 > previous_ma50
   ```

4. **RSI Above Threshold**: RSI(14) must be > 50 ⭐ **NEW**
   ```python
   # Relative Strength Index indicates bullish momentum
   # RSI > 50 suggests buying pressure > selling pressure
   criterion_4 = rsi >= 50.0
   ```

5. **Supertrend Uptrend**: Supertrend direction must be +1 (uptrend) ⭐ **NEW**
   ```python
   # Supertrend indicator confirms overall trend direction
   # Only buy when Supertrend shows uptrend (direction == 1)
   # Calculated using pandas-ta: ta.supertrend(high, low, close, length=10, multiplier=3)
   criterion_5 = supertrend_direction == 1
   ```

#### **Enhanced Logic Benefits:**
- **Trend Confirmation**: MA50 slope ensures we're buying into uptrends, not falling knives
- **Momentum Validation**: RSI > 50 confirms bullish sentiment and buying pressure
- **Supertrend Filter**: Only enters positions when overall trend is bullish (prevents counter-trend trades)
- **Reduced False Signals**: 5-criteria validation eliminates weak buy opportunities
- **Technical Analysis Integration**: Combines price action, moving averages, momentum, and trend indicators
- **Backtesting Accuracy**: More realistic signals that align with professional trading strategies

#### **Example Buy Decision:**
```
Stock: RELIANCE | Price: ₹2,450
✅ Price Tolerance: ₹2,450 vs ₹2,455 MA50 (0.2% diff < 3%)
✅ 3-Day Momentum: ₹2,450 vs ₹2,430 3-days-ago (0.8% gain > 0.1%)  
✅ MA50 Slope: Today ₹2,455 > Yesterday ₹2,448 (uptrend confirmed)
✅ RSI Signal: 52.3 > 50.0 threshold (bullish momentum)
✅ Supertrend: Direction = +1 (uptrend confirmed)
→ BUY SIGNAL TRIGGERED
```

### Momentum Scoring System ⭐ **ENHANCED**
The simulator uses a sophisticated scoring algorithm that evaluates:
- **Price vs 50-day Moving Average** (50% weight)
- **Price vs 3-day Lag** (50% weight)
- Higher scores = higher buying priority when multiple stocks meet criteria
- **Prevents over-concentration** in any single stock

### Enhanced Risk Management ⭐ **ENHANCED**
- **Position Sizing**: Automatic quantity calculation based on available capital
- **Trailing Stop Loss**: Dynamic 5% stop loss that moves up with price to protect profits
- **Take Profit**: Automatic profit booking at target levels (12.5% default)
- **Daily Limits**: Maximum daily investment caps (₹60,000 default)
- **Stock Concentration Limits**: Maximum per-stock allocation (₹20,000 default)
- **🆕 Maximum Lots per Stock**: Limited to 2 lots per stock to prevent over-concentration
- **🆕 Individual Lot Management**: Each purchase tracked separately for granular control

### Advanced Individual Lot Selling with Trailing Stop Loss ⭐ **NEW**
The simulator now supports sophisticated **individual lot-based selling** with FIFO constraints and **trailing stop loss protection**:

#### **How Trailing Stop Loss Works:**
```python
# Example: Buy RELIANCE at ₹1000
# Initial trailing stop: ₹950 (5% below buy price)

# Price movements:
# Price rises to ₹1100 → Trail stop moves to ₹1045 (5% below ₹1100)
# Price rises to ₹1200 → Trail stop moves to ₹1140 (5% below ₹1200)
# Price drops to ₹1130 → SELL TRIGGERED (below ₹1140 trail stop)
# Result: Captured ₹130 profit (13%) instead of potential larger loss
```

#### **Individual Lot Evaluation with Trailing Stops:**
```python
# Example: You buy RELIANCE twice
# Lot 1: 10 shares at ₹1000 (older) - Jan 1st, trail stop at ₹1045
# Lot 2: 15 shares at ₹1100 (newer) - Jan 15th, trail stop at ₹1140

# Current Price: ₹1040
# Lot 1: Above its trail stop (₹1045) → Hold
# Lot 2: Below its trail stop (₹1140) → SELL (FIFO allows newer lot exit)

# Current Price: ₹1020  
# Lot 1: Below its trail stop (₹1045) → SELL
# Lot 2: Below its trail stop (₹1140) → Must sell with Lot 1 (FIFO compliance)
```

#### **Trailing Stop Benefits:**
- **Profit Protection**: Locks in gains as stock price rises (trail stop moves up)
- **Loss Limitation**: Still provides downside protection like fixed stop loss
- **Automatic Adjustment**: No manual intervention required
- **FIFO Compatible**: Works seamlessly with multiple lots at different buy prices
- **Individual Tracking**: Each lot has its own highest price and trailing stop level

#### **FIFO Selling Constraints:**
- **Older lots can sell independently**: No restrictions on selling the oldest lot
- **Newer lots require FIFO order**: Can only sell if all older lots are also being sold
- **Individual lot triggers**: Each lot evaluated separately based on its own buy price
- **Prevents non-FIFO selling**: Maintains proper accounting and tax compliance

#### **Benefits:**
- **Granular P&L Management**: Each purchase evaluated independently with its own trailing stop
- **Tax Optimization**: FIFO compliance for proper tax calculations  
- **Profit Protection**: Trailing stops lock in gains while allowing continued upside
- **Risk Control**: Can exit losing positions without affecting profitable ones
- **Flexible Position Management**: Partial exits while maintaining profitable positions
- **Automatic Profit Capture**: No need to manually monitor and adjust stop levels

### Comprehensive Logging & Analytics ⭐ **ENHANCED**
- **Real-time Transaction Tracking**: Every buy/sell with detailed reasoning
- **Daily Portfolio Summaries**: Performance metrics and position analytics
- **CSV Export Capabilities**: Machine-readable data for further analysis
- **Performance Metrics**: Win rates, holding periods, profit distributions
- **Progress Tracking**: Visual indicators for long-running operations
- **Error Recovery Logs**: Detailed information about failures and recovery attempts

## 📋 Quick Command Reference ⭐ **UPDATED**

```bash
# Start callback server (Terminal 1)
cd server && python3 callback_server.py

# Generate access token (Terminal 2) - Run once, or when token expires
cd trading && python3 generate_access_token.py

# Fetch comprehensive historical data ⭐ NEW: Unlimited date ranges for NIFTY 100!
cd trading && python3 nifty50_historical_data.py

# Run enhanced trading simulation ⭐ ENHANCED: Dynamic lots + unrealized P&L tracking
cd trading && python3 nifty_trading_simulator.py

# Send results to Telegram ⭐ NEW: Instant notification with CSV files
cd trading && python3 send_results_to_telegram.py
```

### 🔄 What's New in This Version

#### ✅ **Major Enhancements & New Features**

1. **🎯 NIFTY 100 Coverage**: Expanded from NIFTY 50 to all 100 stocks for broader opportunities
2. **� Dynamic Lot Sizing**: Automatically scales from 5 to 10 lots when portfolio reaches ₹500,000
3. **� Enhanced P&L Tracking**: Individual lot-level unrealized P&L with days held for each position
4. **🧮 Improved XIRR Calculation**: Robust Newton-Raphson algorithm with better convergence
5. **� Telegram Bot Integration**: Comprehensive result delivery with automated CSV file uploads
6. **⚙️ Configuration Constants**: Extracted hardcoded values into `TradingConfig` for better maintainability
7. **📊 Extended Data Range**: Historical data coverage from 2016-2025+ (9+ years)
8. **🚀 Unlimited Historical Data**: Intelligent chunking system eliminates Kite API's 2000-day limit
9. **🔄 Centralized Token Management**: Single `access_token.txt` file used across all scripts
10. **📊 Enhanced Progress Tracking**: Real-time visual indicators for all operations
11. **🎯 pandas-ta Integration**: RSI and Supertrend indicators now calculated using pandas-ta library ⭐ **NEW**
12. **📈 Supertrend Buy Filter**: Buy signals now require Supertrend uptrend (+1 direction) ⭐ **NEW**

#### 🎯 **Benefits You'll Notice**

- **📊 Broader Market Coverage**: NIFTY 100 stocks provide more trading opportunities than NIFTY 50
- **💡 Intelligent Scaling**: Portfolio automatically adapts lot limits based on performance
- **🔍 Granular P&L Insights**: See exactly how each position is performing with unrealized gains/losses
- **📱 Instant Results**: Get comprehensive trading analysis delivered to your phone via Telegram
- **⚙️ Better Configuration**: All parameters centralized in `TradingConfig` class for easy customization
- **📈 Accurate Analytics**: Improved XIRR calculation provides precise annualized returns
- **� No More API Errors**: Download years of historical data without "interval exceeds max limit" errors
- **📊 Real-time Monitoring**: See exactly what's happening during long operations
- **🔧 Simplified Setup**: Generate access token once, all scripts use it automatically
- **📁 Complete Analysis**: All CSV files automatically delivered with detailed summary
- **🎯 Professional Indicators**: Industry-standard technical indicators using pandas-ta library ⭐ **NEW**
- **📈 Trend-Following Strategy**: Only buy stocks in confirmed uptrends (Supertrend filter) ⭐ **NEW**

#### 📈 **Technical Improvements**

- **NIFTY 100 Support**: Expanded universe from 50 to 100 stocks for enhanced diversification
- **Dynamic Lot Algorithm**: Intelligent scaling based on portfolio value thresholds (₹500,000)
- **Individual Lot P&L Tracking**: Granular position management with unrealized gains/losses per lot
- **Robust XIRR Implementation**: Newton-Raphson method with improved convergence and error handling
- **Telegram API Integration**: Complete messaging and file upload system with external configuration
- **Configuration Management**: Centralized constants in `TradingConfig` class for maintainability
- **Extended Historical Coverage**: 9+ years of data (2016-2025+) with 300,000+ records
- **Chunking Algorithm**: Automatically splits large date ranges into API-safe requests
- **Enhanced Unrealized P&L**: Real-time tracking of open position performance with days held
- **FIFO Portfolio Management**: Proper first-in-first-out position tracking with individual lot control
- **Comprehensive CSV Exports**: Enhanced data exports with detailed transaction metadata
- **pandas-ta Integration**: Professional technical indicator library for RSI and Supertrend calculations ⭐ **NEW**
- **5-Criteria Buy Validation**: Enhanced buy logic with Supertrend uptrend requirement ⭐ **NEW**
- **Message Chunking**: Automatic splitting of large Telegram messages to handle character limits
- **File Upload Automation**: Seamless delivery of all CSV files with progress tracking
- **Error Recovery Systems**: Robust handling of network issues and API failures
- **Memory Optimization**: Efficient processing of large datasets without memory issues

---

**Happy Trading! 📈💰**

*This system now features NIFTY 100 coverage with dynamic lot sizing, individual lot-level unrealized P&L tracking, improved XIRR calculation, comprehensive Telegram bot integration with automated result delivery, pandas-ta powered technical indicators (RSI & Supertrend), 5-criteria buy validation with Supertrend uptrend filter, and professional-grade algorithmic trading simulation capabilities.*
