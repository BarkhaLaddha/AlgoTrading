from kiteconnect import KiteConnect
from kite_config import get_kite_credentials, save_access_token

# Step 1: Get credentials from centralized config
API_KEY, API_SECRET = get_kite_credentials()

print(f"🔑 Using API Key: {API_KEY[:10]}... (from kite_config.py)")

# Step 2: Initialize KiteConnect
kite = KiteConnect(api_key=API_KEY)

# Step 3: Print login URL (visit this manually)
print("Login URL (open this in browser):")
print(kite.login_url())

# Step 4: After login, you'll be redirected to your redirect URL with ?request_token=xxxx
request_token = input("\nPaste the 'request_token' you got from the redirect URL: ")

# Step 5: Generate Access Token
data = kite.generate_session(request_token, api_secret=API_SECRET)
access_token = data["access_token"]

print("\n✅ Your Access Token:")
print(access_token)

# Save using centralized function
if save_access_token(access_token):
    print("✅ Access token saved successfully using kite_config.py")
else:
    print("❌ Failed to save access token")
