from flask import Flask, request, jsonify
import json

app = Flask(__name__)

@app.route("/callback", methods=["POST", "GET"])
def handle_callback():
    if request.method == "GET":
        # For Zerodha login redirects (request_token)
        token = request.args.get("request_token")
        status = request.args.get("status")
        print(f"✅ Received login callback -> request_token={token}, status={status}")
        return "Login callback received! You can close this window."

    elif request.method == "POST":
        # For webhook payloads (like order updates)
        try:
            payload = request.get_json(force=True)
            print("📩 Received POST payload:")
            print(json.dumps(payload, indent=4))
        except Exception as e:
            print("❌ Error parsing payload:", e)
            return jsonify({"status": "error"}), 400

        return jsonify({"status": "ok"}), 200


if __name__ == "__main__":
    # Run Flask on localhost:8080
    print("🚀 Starting local callback server at http://localhost:8080/callback")
    app.run(host="0.0.0.0", port=8080, debug=True)
