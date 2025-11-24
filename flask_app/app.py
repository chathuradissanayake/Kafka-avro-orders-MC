# flask_app/app.py
import utils.session
from flask import Flask, render_template, request, redirect
import sqlite3
import pathlib
import subprocess
import sys

app = Flask(__name__)
DB_PATH = pathlib.Path("../data/orders.db")

def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

@app.route("/")
def index():
    conn = get_conn()
    c = conn.cursor()
    
    # Get all orders (no limit)
    c.execute("SELECT * FROM orders ORDER BY processed_at DESC")
    recent_orders = [dict(r) for r in c.fetchall()]
    
    # Get all retries (no limit)
    c.execute("SELECT * FROM retries ORDER BY logged_at DESC")
    recent_retries = [dict(r) for r in c.fetchall()]
    
    # Get all aggregates
    c.execute("SELECT * FROM aggregates ORDER BY product")
    aggregates = [dict(r) for r in c.fetchall()]
    
    # Get all DLQ entries (no limit)
    c.execute("SELECT * FROM dlq ORDER BY failed_at DESC")
    recent_dlq = [dict(r) for r in c.fetchall()]
    
    # Metrics
    c.execute("SELECT COUNT(*) as cnt FROM orders")
    total_orders = c.fetchone()["cnt"]
    
    c.execute("SELECT AVG(price) as avg FROM orders")
    avg_price = c.fetchone()["avg"] or 0.0
    
    c.execute("SELECT COUNT(*) as cnt FROM retries")
    retried_count = c.fetchone()["cnt"]
    
    c.execute("SELECT COUNT(*) as cnt FROM dlq")
    dlq_count = c.fetchone()["cnt"]
    
    conn.close()
    
    return render_template(
        "index.html",
        recent_orders=recent_orders,
        recent_retries=recent_retries,
        aggregates=aggregates,
        recent_dlq=recent_dlq,
        total_orders=total_orders,
        avg_price=avg_price,
        retried_count=retried_count,
        dlq_count=dlq_count
    )

@app.route("/produce", methods=["POST"])
def produce():
    qty = request.form.get("qty", "10")
    try:
        qty = int(qty)
    except:
        qty = 10
    
    # Run producer.py with quantity argument
    producer_path = pathlib.Path("../producer.py")
    subprocess.Popen([sys.executable, str(producer_path), str(qty)])
    
    return redirect("/")

@app.route("/clear", methods=["POST"])
def clear_storage():
    """Clear all data from database tables"""
    conn = get_conn()
    c = conn.cursor()
    
    # Delete all records from each table
    c.execute("DELETE FROM orders")
    c.execute("DELETE FROM retries")
    c.execute("DELETE FROM dlq")
    c.execute("DELETE FROM aggregates")
    
    conn.commit()
    conn.close()
    
    return redirect("/")

if __name__ == "__main__":
    app.run(debug=True, port=5000)
