# flask_app/app.py
import sqlite3
import pathlib
from flask import Flask, render_template, request, redirect, url_for
import json
import os
import subprocess

app = Flask(__name__, template_folder="templates", static_folder="static")
DB_PATH = pathlib.Path("../data/orders.db")  # relative to flask_app/

def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

@app.route("/")
def index():
    conn = get_conn()
    cur = conn.cursor()

    # total orders
    cur.execute("SELECT COUNT(*) as cnt FROM orders")
    total_orders = cur.fetchone()["cnt"] or 0

    # avg price overall (from orders)
    cur.execute("SELECT AVG(price) as avg_price FROM orders")
    avg_price = cur.fetchone()["avg_price"] or 0.0

    # retried messages count (rows in retries)
    cur.execute("SELECT COUNT(*) as cnt FROM retries")
    retried_count = cur.fetchone()["cnt"] or 0

    # dlq messages count
    cur.execute("SELECT COUNT(*) as cnt FROM dlq")
    dlq_count = cur.fetchone()["cnt"] or 0

    # recent orders (last 20)
    cur.execute("SELECT orderId, product, price, processed_at FROM orders ORDER BY processed_at DESC LIMIT 20")
    recent_orders = cur.fetchall()

    # recent retries (last 20)
    cur.execute("SELECT orderId, product, price, attempt, logged_at FROM retries ORDER BY logged_at DESC LIMIT 20")
    recent_retries = cur.fetchall()

    # recent dlq (last 20)
    cur.execute("SELECT id, order_json, error_message, attempts, failed_at FROM dlq ORDER BY failed_at DESC LIMIT 20")
    recent_dlq = cur.fetchall()

    # per-product aggregates
    cur.execute("SELECT product, avgPrice, count, last_updated FROM aggregates ORDER BY product")
    aggregates = cur.fetchall()

    conn.close()

    return render_template("index.html",
                           total_orders=total_orders,
                           avg_price=avg_price,
                           retried_count=retried_count,
                           dlq_count=dlq_count,
                           recent_orders=recent_orders,
                           recent_retries=recent_retries,
                           recent_dlq=recent_dlq,
                           aggregates=aggregates)

# optional endpoint to start producer (demo-only)
@app.route("/produce", methods=["POST"])
def produce_route():
    qty = int(request.form.get("qty", 10))
    # call producer as subprocess; ensure cwd is project root
    cmd = ["python", "producer.py", str(qty)]
    try:
        subprocess.Popen(cmd, cwd=os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
        return redirect(url_for("index"))
    except Exception as e:
        return f"Failed to start producer: {e}", 500

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
