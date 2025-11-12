#!/usr/bin/env python3
"""
Telegram Bot Configuration for Trading Simulator

Instructions to set up Telegram Bot:
1. Contact @BotFather on Telegram
2. Create a new bot with /newbot command
3. Copy the bot token and replace YOUR_BOT_TOKEN_HERE below
4. Get your chat ID by sending a message to your bot and visiting:
   https://api.telegram.org/bot<YOUR_BOT_TOKEN>/getUpdates
5. Copy the chat ID and replace YOUR_CHAT_ID_HERE below

Example:
TELEGRAM_BOT_TOKEN = "1234567890:ABCdefGHijklMNopQRstuvWXyz"
TELEGRAM_CHAT_ID = "1234567890"
"""

# Telegram Bot Configuration
TELEGRAM_BOT_TOKEN = "8094805735:AAE9x2P-z5qmXj3CZgxPdHjS4-dF0gIqfM0"  # Replace with your bot token from @BotFather
TELEGRAM_CHAT_ID = "-1002902570484"      # Replace with your chat ID

def get_telegram_config():
    """Get Telegram configuration"""
    return {
        'bot_token': TELEGRAM_BOT_TOKEN,
        'chat_id': TELEGRAM_CHAT_ID
    }

def is_telegram_configured():
    """Check if Telegram is properly configured"""
    return (TELEGRAM_BOT_TOKEN != "YOUR_BOT_TOKEN_HERE" and 
            TELEGRAM_CHAT_ID != "YOUR_CHAT_ID_HERE" and
            TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)
