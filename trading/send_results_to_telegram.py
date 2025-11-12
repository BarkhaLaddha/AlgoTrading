#!/usr/bin/env python3
"""
Send Trading Simulation Results to Telegram

This script sends the summary of the last trading simulation run
along with all generated CSV files to Telegram.
"""

import os
import sys
import pandas as pd
import requests
import time
from datetime import datetime
from telegram_config import get_telegram_config, is_telegram_configured

# Import config to access MA_TYPE
sys.path.append(os.path.dirname(__file__))
from nifty_trading_simulator_vectorized import VectorizedTradingConfig

def send_telegram_message(message: str, bot_token: str, chat_id: str) -> bool:
    """Send message to Telegram"""
    try:
        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        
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
                'chat_id': chat_id,
                'text': msg,
                'parse_mode': 'HTML'
            }
            
            response = requests.post(url, json=payload, timeout=30)
            
            if response.status_code == 200:
                print(f"✅ Telegram message part {i+1}/{len(messages)} sent successfully")
            else:
                print(f"❌ Failed to send Telegram message part {i+1}: {response.status_code} - {response.text}")
                success = False
            
            # Small delay between messages
            if i < len(messages) - 1:
                time.sleep(1)
        
        return success
        
    except Exception as e:
        print(f"❌ Error sending Telegram message: {e}")
        return False

def send_telegram_file(file_path: str, caption: str, bot_token: str, chat_id: str) -> bool:
    """Send file to Telegram"""
    try:
        if not os.path.exists(file_path):
            print(f"❌ File not found: {file_path}")
            return False
        
        url = f"https://api.telegram.org/bot{bot_token}/sendDocument"
        
        with open(file_path, 'rb') as file:
            files = {'document': file}
            data = {
                'chat_id': chat_id,
                'caption': caption
            }
            
            response = requests.post(url, files=files, data=data, timeout=60)
            
            if response.status_code == 200:
                print(f"✅ File {os.path.basename(file_path)} sent to Telegram successfully")
                return True
            else:
                print(f"❌ Failed to send file to Telegram: {response.status_code} - {response.text}")
                return False
                
    except Exception as e:
        print(f"❌ Error sending file to Telegram: {e}")
        return False

def analyze_csv_files():
    """Analyze CSV files and generate summary statistics"""
    try:
        results = {}

        # Calculate from daily_summaries.csv (most reliable fallback for dates)
        if 'simulation_years' not in results and os.path.exists('trading_results/daily_summaries.csv'):
            try:
                daily_df = pd.read_csv('trading_results/daily_summaries.csv')
                if not daily_df.empty and 'date' in daily_df.columns:
                    # Get first and last date from daily summaries
                    daily_df['date'] = pd.to_datetime(daily_df['date'])
                    start_dt = daily_df['date'].min()
                    end_dt = daily_df['date'].max()
                    
                    results['start_date'] = start_dt.strftime('%d %b %Y')
                    results['end_date'] = end_dt.strftime('%d %b %Y')
                    results['simulation_days'] = (end_dt - start_dt).days
                    results['simulation_years'] = results['simulation_days'] / 365.25
                    print(f"✅ Calculated simulation duration from daily summaries: {results['simulation_years']:.2f} years ({results['simulation_days']} days)")
            except Exception as e:
                print(f"⚠️ Error calculating duration from daily_summaries.csv: {e}")
        
        # Fallback: Try simulation_summary.csv (legacy format)
        if 'simulation_years' not in results and os.path.exists('trading_results/simulation_summary.csv'):
            try:
                summary_df = pd.read_csv('trading_results/simulation_summary.csv')
                if not summary_df.empty:
                    date_range = summary_df.iloc[0].get('date_range', '2015-01-01 to 2025-10-17')
                    if 'to' in date_range:
                        start_date_str, end_date_str = date_range.split(' to ')
                        
                        # Parse dates and format them nicely
                        try:
                            start_dt = pd.to_datetime(start_date_str.strip())
                            end_dt = pd.to_datetime(end_date_str.strip())
                            
                            results['start_date'] = start_dt.strftime('%d %b %Y')
                            results['end_date'] = end_dt.strftime('%d %b %Y')
                            results['simulation_days'] = (end_dt - start_dt).days
                            results['simulation_years'] = results['simulation_days'] / 365.25
                        except Exception as e:
                            print(f"⚠️ Error parsing dates from simulation summary: {e}")
                            results['start_date'] = '1st Jan 2016'
                            results['end_date'] = '17th Oct 2025'
                            results['simulation_days'] = 1
                            results['simulation_years'] = 1
                    
            except Exception as e:
                print(f"⚠️ Error analyzing simulation_summary.csv: {e}")
        
        # Try to get execution time from log file (if metadata not available)
        if 'execution_time_seconds' not in results and os.path.exists('vectorized_simulation_logs.log'):
            try:
                with open('vectorized_simulation_logs.log', 'r') as f:
                    log_content = f.read()
                    # Look for the total execution time in the logs
                    import re
                    # Try multiple patterns
                    time_match = re.search(r'Total:\s*([\d.]+)\s*seconds', log_content, re.IGNORECASE)
                    if not time_match:
                        # Try alternative pattern from performance summary
                        time_match = re.search(r'(?:Total|Simulation).*?:\s*([\d.]+)\s*seconds', log_content, re.IGNORECASE)
                    
                    if time_match:
                        results['execution_time_seconds'] = float(time_match.group(1))
                        print(f"✅ Found execution time in logs: {results['execution_time_seconds']:.1f}s")
                    else:
                        print(f"⚠️ Could not find execution time in logs")
            except Exception as e:
                print(f"⚠️ Error reading execution time from logs: {e}")
        
        # Analyze transactions
        if os.path.exists('trading_results/transactions.csv'):
            transactions_df = pd.DataFrame()
            try:
                transactions_df = pd.read_csv('trading_results/transactions.csv')
                
                buy_transactions = transactions_df[transactions_df['action'] == 'BUY']
                sell_transactions = transactions_df[transactions_df['action'] == 'SELL']
                
                results['total_transactions'] = len(transactions_df)
                results['buy_transactions'] = len(buy_transactions)
                results['sell_transactions'] = len(sell_transactions)
                results['total_invested'] = buy_transactions['total_amount'].sum() if 'total_amount' in buy_transactions.columns and not buy_transactions.empty else 0
                results['total_sold'] = sell_transactions['total_amount'].sum() if 'total_amount' in sell_transactions.columns and not sell_transactions.empty else 0
                results['total_realized_pnl'] = sell_transactions['pnl'].sum() if 'pnl' in sell_transactions.columns and not sell_transactions.empty else 0
                
                # Unique stocks traded
                results['unique_stocks'] = transactions_df['stock_name'].nunique() if 'stock_name' in transactions_df.columns else 0
                
                # Profit/Loss analysis
                if 'pnl' in sell_transactions.columns and not sell_transactions.empty:
                    profit_trades = sell_transactions[sell_transactions['pnl'] > 0]
                    loss_trades = sell_transactions[sell_transactions['pnl'] < 0]
                    
                    results['profit_trades'] = len(profit_trades)
                    results['loss_trades'] = len(loss_trades)
                    results['win_rate'] = (len(profit_trades) / len(sell_transactions) * 100) if len(sell_transactions) > 0 else 0
                    results['max_profit'] = profit_trades['pnl'].max() if not profit_trades.empty else 0
                    results['max_loss'] = loss_trades['pnl'].min() if not loss_trades.empty else 0
                    results['total_profit_amount'] = profit_trades['pnl'].sum() if not profit_trades.empty else 0
                    results['total_loss_amount'] = loss_trades['pnl'].sum() if not loss_trades.empty else 0
                
            except Exception as e:
                print(f"⚠️ Error analyzing transactions.csv: {e}")
        
        # Analyze daily summaries
        if os.path.exists('trading_results/daily_summaries.csv'):
            try:
                daily_df = pd.read_csv('trading_results/daily_summaries.csv')
                
                if not daily_df.empty:
                    # Get final day metrics
                    last_day = daily_df.iloc[-1]
                    
                    results['final_available_capital'] = last_day.get('available_capital', 100000)
                    results['cumulative_realized_pnl'] = last_day.get('realized_pnl', 0)  # Use realized_pnl column
                    results['daily_portfolio_value'] = last_day.get('portfolio_value', 0)  # Get portfolio value from daily summary
                    results['daily_unrealized_pnl'] = last_day.get('unrealized_pnl', 0)  # Get unrealized PnL from daily summary
                    
                    # Days processed
                    results['days_processed'] = len(daily_df)
                    
            except Exception as e:
                print(f"⚠️ Error analyzing daily_summaries.csv: {e}")
        
        # Analyze active portfolio for portfolio value and unrealized P&L
        if os.path.exists('trading_results/active_portfolio.csv'):
            try:
                portfolio_df = pd.read_csv('trading_results/active_portfolio.csv')
                results['active_positions'] = len(portfolio_df) if not portfolio_df.empty else 0
                results['total_lots'] = len(portfolio_df) if not portfolio_df.empty else 0
                
                # Calculate portfolio value and unrealized PnL from open positions
                if not portfolio_df.empty:
                    # Portfolio value = sum of current values of all open positions
                    if 'current_value' in portfolio_df.columns:
                        results['final_portfolio_value'] = portfolio_df['current_value'].sum()
                    elif 'invested_amount' in portfolio_df.columns:
                        # Fallback to invested amount if current_value not available
                        results['final_portfolio_value'] = portfolio_df['invested_amount'].sum()
                    else:
                        results['final_portfolio_value'] = results.get('daily_portfolio_value', 0)
                    
                    # Calculate unrealized PnL manually if not available in CSV
                    if 'unrealized_pnl' in portfolio_df.columns and portfolio_df['unrealized_pnl'].sum() != 0:
                        results['cumulative_unrealized_pnl'] = portfolio_df['unrealized_pnl'].sum()
                    elif 'current_value' in portfolio_df.columns and 'invested_amount' in portfolio_df.columns:
                        # Calculate as current_value - invested_amount
                        results['cumulative_unrealized_pnl'] = (portfolio_df['current_value'] - portfolio_df['invested_amount']).sum()
                    else:
                        results['cumulative_unrealized_pnl'] = results.get('daily_unrealized_pnl', 0)
                else:
                    # Use daily summary values as fallback
                    results['final_portfolio_value'] = results.get('daily_portfolio_value', 0)
                    results['cumulative_unrealized_pnl'] = results.get('daily_unrealized_pnl', 0)
                
            except Exception as e:
                print(f"⚠️ Error analyzing active_portfolio.csv: {e}")
                results['final_portfolio_value'] = 0
                results['cumulative_unrealized_pnl'] = 0
        
        # Set defaults for missing values
        results.setdefault('total_transactions', 0)
        results.setdefault('unique_stocks', 0)
        results.setdefault('active_positions', 0)
        results.setdefault('total_lots', 0)
        results.setdefault('profit_trades', 0)
        results.setdefault('loss_trades', 0)
        results.setdefault('win_rate', 0)
        results.setdefault('max_profit', 0)
        results.setdefault('max_loss', 0)
        results.setdefault('total_profit_amount', 0)
        results.setdefault('total_loss_amount', 0)
        results.setdefault('total_realized_pnl', 0)
        results.setdefault('cumulative_unrealized_pnl', 0)
        results.setdefault('final_available_capital', 100000)
        results.setdefault('final_portfolio_value', 0)
        results.setdefault('daily_portfolio_value', 0)
        results.setdefault('daily_unrealized_pnl', 0)
        results.setdefault('simulation_days', 1)
        results.setdefault('simulation_years', 1)
        results.setdefault('start_date', '1st Jan 2016')
        results.setdefault('end_date', '17th Oct 2025')
        results.setdefault('execution_time_seconds', 0.0)
        
        return results
        
    except Exception as e:
        print(f"❌ Error analyzing CSV files: {e}")
        return {}

def generate_summary_message(results):
    """Generate summary message matching the requested format"""
    
    # Constants
    seed_amount = 100000
    
    # Extract metrics
    total_transactions = results.get('total_transactions', 0)
    unique_stocks = results.get('unique_stocks', 0)
    active_positions = results.get('active_positions', 0)
    total_lots = results.get('total_lots', 0)
    
    profit_trades = results.get('profit_trades', 0)
    loss_trades = results.get('loss_trades', 0)
    win_rate = results.get('win_rate', 0)
    max_profit = results.get('max_profit', 0)
    max_loss = results.get('max_loss', 0)
    total_profit_amount = results.get('total_profit_amount', 0)
    total_loss_amount = results.get('total_loss_amount', 0)
    
    # Financial data
    final_available_capital = results.get('final_available_capital', 100000)
    final_portfolio_value = results.get('final_portfolio_value', 0)
    total_value = final_available_capital + final_portfolio_value
    
    realized_pnl = results.get('total_realized_pnl', 0)
    unrealized_pnl = results.get('cumulative_unrealized_pnl', 0) 
    total_pnl = realized_pnl + unrealized_pnl
    
    # Dates and time
    start_date = results.get('start_date', '1st Jan 2016')
    end_date = results.get('end_date', '17th Oct 2025')
    simulation_years = results.get('simulation_years', 1)
    simulation_days = results.get('simulation_days', 1)
    execution_time_seconds = results.get('execution_time_seconds', 0.0)
    
    # Calculate percentages
    available_capital_pct = (final_available_capital / seed_amount) * 100
    total_value_pct = (total_value / seed_amount) * 100
    realized_pnl_pct = (realized_pnl / seed_amount) * 100
    unrealized_pnl_pct = (unrealized_pnl / seed_amount) * 100
    total_pnl_pct = (total_pnl / seed_amount) * 100
    
    # Calculate CAGR
    cagr = ((total_value / seed_amount) ** (1 / simulation_years) - 1) * 100 if simulation_years > 0 and total_value > 0 else 0
    
    # Get MA type from config
    config = VectorizedTradingConfig()
    ma_type_name = f"{config.MA_PERIOD}-day {config.MA_TYPE}" if config.MA_TYPE else "MA50"
    
    # Trading rules summary
    trading_rules = f"Algorithmic momentum trading using 15-minute price data with daily technical indicators (RSI & Supertrend via pandas-ta). Buy signals require ALL 5 criteria: (1) Price within {config.PRICE_TOLERANCE_PERCENT}% of {ma_type_name}, (2) Price above 3-day lag, (3) Positive {ma_type_name} slope, (4) RSI in range ({config.RSI_MIN}-{config.RSI_MAX}), (5) Supertrend uptrend (+1). Trailing stop loss at {config.STOP_LOSS_PERCENT}% and {config.TAKE_PROFIT_PERCENT}% profit targets."
    
    # Format execution time nicely
    def format_execution_time(seconds):
        """Format execution time in a user-friendly way"""
        if seconds < 60:
            return f"{seconds:.2f}s"
        elif seconds < 3600:
            minutes = int(seconds // 60)
            remaining_seconds = seconds % 60
            return f"{minutes}m {remaining_seconds:.1f}s"
        else:
            hours = int(seconds // 3600)
            remaining_minutes = int((seconds % 3600) // 60)
            return f"{hours}h {remaining_minutes}m"
    
    execution_time_formatted = format_execution_time(execution_time_seconds)
    
    # Generate message in requested format
    summary = f"""🚀 <b>NIFTY 100 TRADING SIMULATION COMPLETED</b>
From - {start_date}
To - {end_date}

<i>{trading_rules}</i>

💰 <b>FINANCIAL OVERVIEW</b>
• Seed Capital: ₹{seed_amount:,}
• Available Capital: ₹{final_available_capital:,.0f} ({available_capital_pct:.1f}%)
• Portfolio Value: ₹{final_portfolio_value:,.0f}
• Total Value: ₹{total_value:,.0f} ({total_value_pct:.1f}%)

📈 <b>P&L BREAKDOWN</b>
• Realized P&L: ₹{realized_pnl:,.0f} ({realized_pnl_pct:.2f}%)
• Unrealized P&L: ₹{unrealized_pnl:,.0f} ({unrealized_pnl_pct:.2f}%)
• Total P&L: ₹{total_pnl:,.0f} ({total_pnl_pct:.2f}%)
• CAGR: {cagr:.2f}%

📊 <b>PORTFOLIO STATISTICS</b>
• Active Positions: {active_positions} stocks
• Total Lots: {total_lots}
• Unique Stocks Traded: {unique_stocks}
• Total Transactions: {total_transactions}

⚡ <b>TRADING PERFORMANCE</b>
• Profit Trades: {profit_trades} (₹{total_profit_amount:,.0f})
• Loss Trades: {loss_trades} (₹{total_loss_amount:,.0f})
• Win Rate: {win_rate:.1f}%
• Max Single Profit: ₹{max_profit:,.0f}
• Max Single Loss: ₹{max_loss:,.0f}

⏱️ Simulation completed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
Simulation time taken: {execution_time_formatted}"""

    return summary

def main():
    """Main function to send results to Telegram"""
    print("🚀 NIFTY 100 Trading Results - Telegram Sender")
    print("=" * 50)
    
    # Check if Telegram is configured
    if not is_telegram_configured():
        print("❌ Telegram bot not properly configured!")
        print("Please update telegram_config.py with your bot token and chat ID.")
        return False
    
    # Get Telegram config
    config = get_telegram_config()
    bot_token = config['bot_token']
    chat_id = config['chat_id']
    
    print(f"✅ Telegram configured - Chat ID: {chat_id}")
    
    # Check if we're in the right directory
    if not os.path.exists('trading_results'):
        print("❌ trading_results directory not found!")
        print("Please run this script from the trading directory where simulation results are stored.")
        return False
    
    # Analyze CSV files
    print("📊 Analyzing simulation results...")
    results = analyze_csv_files()
    
    if not results:
        print("❌ No results found or error analyzing files!")
        return False
    
    # Generate and send summary message
    print("📤 Sending summary message to Telegram...")
    summary_message = generate_summary_message(results)
    message_sent = send_telegram_message(summary_message, bot_token, chat_id)
    
    if not message_sent:
        print("❌ Failed to send summary message!")
        return False
    
    # List of files to send (as requested)
    files_to_send = [
        ("trading_results/transactions.csv", "📊 Complete Transaction Log"),
        ("trading_results/daily_summaries.csv", "📅 Daily Portfolio Summaries"),
        ("trading_results/active_portfolio.csv", "💼 Current Active Portfolio"),
        ("trading_results/yearly_cagr.csv", "📈 Year-by-Year CAGR Analysis"),
        ("trading_results/missed_opportunities.csv", "❌ Missed Trading Opportunities")
    ]
    
    # Send each file
    print("📁 Sending CSV files to Telegram...")
    files_sent = 0
    for file_path, caption in files_to_send:
        if os.path.exists(file_path):
            if send_telegram_file(file_path, caption, bot_token, chat_id):
                files_sent += 1
                time.sleep(2)  # Delay between file uploads
            else:
                print(f"⚠️ Failed to send {file_path}")
        else:
            print(f"⚠️ File not found: {file_path}")
    
    print(f"\n🎉 Telegram integration completed!")
    print(f"📊 Summary message sent: {'✅' if message_sent else '❌'}")
    print(f"📁 Files sent: {files_sent}/{len(files_to_send)}")
    
    return files_sent > 0

if __name__ == "__main__":
    success = main()
    if success:
        print("\n✅ All done! Check your Telegram for the trading results.")
    else:
        print("\n❌ Something went wrong. Please check the error messages above.")
