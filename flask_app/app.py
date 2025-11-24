# flask_app/app.py
import sqlite3
import pathlib
from flask import Flask, render_template, jsonify, request, redirect, url_for
import json
import subprocess
import os

app = Flask(__name__, template_folder="templates")
DB_PATH = pathlib.Path("../data/orders.db")  # relative to flask_app folder

def get_db_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

@app.route("/")
def index():
    conn = get_db_conn()
    cur = conn.cursor()
    cur.execute("SELECT product, avgPrice, count, last_updated FROM aggregates ORDER BY product")
    aggregates = cur.fetchall()
    conn.close()
    # convert timestamp to readable form in template if desired
    return render_template("index.html", aggregates=aggregates)

@app.route("/dlq")
def dlq_view():
    conn = get_db_conn()
    cur = conn.cursor()
    cur.execute("SELECT id, order_json, error_message, attempts, failed_at FROM dlq ORDER BY failed_at DESC LIMIT 200")
    rows = cur.fetchall()
    conn.close()
    # Parse order_json for nicer display
    parsed = []
    for r in rows:
        order = None
        try:
            order = json.loads(r["order_json"]) if r["order_json"] else None
        except Exception:
            order = r["order_json"]
        parsed.append({
            "id": r["id"],
            "order": order,
            "error_message": r["error_message"],
            "attempts": r["attempts"],
            "failed_at": r["failed_at"]
        })
    return render_template("dlq.html", entries=parsed)

# Simple endpoint to trigger the producer script (optional)
@app.route("/produce", methods=["POST"])
def produce_route():
    # You can call the producer script with subprocess
    # Warning: launching long-running producers from Flask is simplistic; use only for demo
    qty = int(request.form.get("qty", 10))
    # call python producer.py with qty as env var or arg (we'll assume producer accepts arg)
    cmd = ["python", "../producer.py", str(qty)]
    try:
        proc = subprocess.Popen(cmd, cwd=os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
        return redirect(url_for("index"))
    except Exception as e:
        return f"Failed to start producer: {e}", 500

if __name__ == "__main__":
    app.run(debug=True, host="0.0.0.0", port=5000)
