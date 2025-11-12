#!/usr/bin/env python3
"""
Kite Connect API Configuration for Trading Simulator

This file contains centralized API credentials for Kite Connect.
All trading modules should import from this file instead of hardcoding credentials.

Security Note:
- Keep this file secure and never commit it to public repositories
- Consider using environment variables for production deployments
- Rotate API keys regularly for security

To get your API credentials:
1. Login to https://kite.zerodha.com/
2. Go to Apps section and create a new app
3. Copy API Key and API Secret from your app
"""

import os
from typing import Optional

# Kite Connect API Credentials
API_KEY = "x92w5xi7bl3zrrib"
API_SECRET = "6bn4vx745kokgx1vlh2gkuze22k6zgdd"

def get_kite_credentials():
    """
    Get Kite API credentials from environment variables or fallback to constants
    
    Returns:
        tuple: (api_key, api_secret)
    """
    # Try to get from environment variables first (for production security)
    api_key = os.getenv('KITE_API_KEY', API_KEY)
    api_secret = os.getenv('KITE_API_SECRET', API_SECRET)
    
    return api_key, api_secret

def get_api_key() -> str:
    """Get Kite API Key"""
    api_key, _ = get_kite_credentials()
    return api_key

def get_api_secret() -> str:
    """Get Kite API Secret"""
    _, api_secret = get_kite_credentials()
    return api_secret

def load_access_token() -> Optional[str]:
    """
    Load access token from file
    
    Returns:
        str: Access token if found, None otherwise
    """
    try:
        token_file = "access_token.txt"
        if os.path.exists(token_file):
            with open(token_file, 'r') as f:
                token = f.read().strip()
                if token:
                    return token
        return None
    except Exception as e:
        print(f"Error loading access token: {e}")
        return None

def save_access_token(access_token: str) -> bool:
    """
    Save access token to file
    
    Args:
        access_token: The access token to save
        
    Returns:
        bool: True if saved successfully, False otherwise
    """
    try:
        with open("access_token.txt", 'w') as f:
            f.write(access_token)
        print("Access token saved successfully to access_token.txt")
        return True
    except Exception as e:
        print(f"Error saving access token: {e}")
        return False

def is_kite_configured() -> bool:
    """
    Check if Kite API is properly configured
    
    Returns:
        bool: True if both API key and secret are configured
    """
    api_key, api_secret = get_kite_credentials()
    return (api_key and api_key != "your_api_key_here" and 
            api_secret and api_secret != "your_api_secret_here")

# Backward compatibility - these can be imported directly
KITE_API_KEY = get_api_key()
KITE_API_SECRET = get_api_secret()
ACCESS_TOKEN = load_access_token()

if __name__ == "__main__":
    # Test the configuration
    print("🔑 Kite API Configuration Test")
    print("=" * 40)
    
    api_key, api_secret = get_kite_credentials()
    print(f"API Key: {api_key[:10]}... (truncated)")
    print(f"API Secret: {api_secret[:10]}... (truncated)")
    print(f"Configuration Status: {'✅ Valid' if is_kite_configured() else '❌ Invalid'}")
    
    access_token = load_access_token()
    if access_token:
        print(f"Access Token: {access_token[:20]}... (truncated)")
        print("Access Token Status: ✅ Found")
    else:
        print("Access Token Status: ❌ Not found - run generate_access_token.py first")
