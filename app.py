from flask import Flask, request, jsonify, render_template_string
from dotenv import load_dotenv
import os
import time
from datetime import datetime
import csv
import json
import requests
from apscheduler.schedulers.background import BackgroundScheduler
from threading import Lock
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
import redis
import logging
import pytz
import krakenex

now = datetime.now(pytz.timezone("America/Toronto"))

load_dotenv()

app = Flask(__name__)

redis_store = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)

limiter = Limiter(
    get_remote_address,
    app=app,
    storage_uri="redis://localhost:6379",
    default_limits=["20 per 10 seconds"]
)

WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "Macalaca1!")
KRAKEN_API_KEY = os.getenv("KRAKEN_API_KEY")
KRAKEN_API_SECRET = os.getenv("KRAKEN_API_SECRET")
DEFAULT_CAD_AMOUNT = float(os.getenv("TRADE_AMOUNT_CAD", 10.0))
ALLOW_SHORTS = os.getenv("ALLOW_SHORTS", "False").lower() == "true"

k = krakenex.API()
k.key = KRAKEN_API_KEY
k.secret = KRAKEN_API_SECRET

trade_log = []
cooldowns = {}
cooldown_period = 30
log_lock = Lock()

TRADE_LOG_FILE = 'trade_history.csv'
WEBHOOK_LOG_FILE = 'webhook_log.jsonl'

logging.basicConfig(filename='webhook_errors.log', level=logging.ERROR,
                    format='%(asctime)s %(levelname)s: %(message)s')
rebalance_logger = logging.getLogger("rebalance")
rebalance_handler = logging.FileHandler("rebalance.log")
rebalance_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s: %(message)s'))
rebalance_logger.addHandler(rebalance_handler)
rebalance_logger.setLevel(logging.INFO)


import requests
import csv
from datetime import datetime, timezone
import time

# Symbols to backfill
symbols = ["XRPCAD", "ETHCAD", "BTCCAD"]

# Kraken API pairs usually differ from your symbol strings:
kraken_symbol_map = {
    "XRPCAD": "XXRPZCAD",
    "ETHCAD": "XETHZCAD",
    "BTCCAD": "XXBTZCAD"
}

# Kraken API URL for OHLC data (1 day interval)
api_url = "https://api.kraken.com/0/public/OHLC"

def fetch_ohlc(pair, since=None):
    params = {
        "pair": pair,
        "interval": 1440  # 1 day in minutes
    }
    if since:
        params["since"] = since
    response = requests.get(api_url, params=params)
    data = response.json()
    if data.get("error"):
        print(f"Error fetching OHLC for {pair}: {data['error']}")
        return None
    return data.get("result", {})

def backfill_price_history(symbol, kraken_pair):
    print(f"Backfilling price history for {symbol} ({kraken_pair})...")
    ohlc_data = fetch_ohlc(kraken_pair)
    if not ohlc_data or kraken_pair not in ohlc_data:
        print(f"No OHLC data for {kraken_pair}")
        return

    rows = []
    for entry in ohlc_data[kraken_pair]:
        # entry format: [time, open, high, low, close, vwap, volume, count]
        timestamp = int(entry[0])
        date = datetime.fromtimestamp(timestamp, tz=timezone.utc).strftime("%Y-%m-%d")
        close_price = float(entry[4])
        rows.append([date, close_price])

    # Save to CSV (overwrite)
    filename = f"{symbol}_history.csv"
    with open(filename, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerows(rows)

    print(f"Saved {len(rows)} rows to {filename}")

def place_kraken_order(symbol, action, volume):
    kraken_pair = kraken_symbol_map.get(symbol, symbol)
    order_type = None
    if action == "ENTER-LONG":
        order_type = "buy"
    elif action == "EXIT-LONG":
        order_type = "sell"
    else:
        print(f"Unsupported action for order placement: {action}")
        return False

    try:
        response = k.query_private('AddOrder', {
            'pair': kraken_pair,
            'type': order_type,
            'ordertype': 'market',
            'volume': str(volume),
        })
        print(f"Kraken {order_type} order response:", response)

        if response.get('error'):
            print(f"Kraken API error details: {response['error']}")
            logging.error(f"Kraken API error: {response['error']}")
            return False
        return True
    except Exception as e:
        logging.error(f"Kraken order failed: {str(e)}")
        print(f"Exception while placing {order_type} order:", str(e))
        return False


def get_portfolio():
    try:
        data = redis_store.get("portfolio")
        if data:
            return json.loads(data)
        else:
            initial = {"CAD": 1000.0}
            redis_store.set("portfolio", json.dumps(initial))
            return initial
    except Exception as e:
        logging.error(f"Redis get_portfolio error: {e}")
        return {"CAD": 1000.0}


def save_portfolio(portfolio_data):
    try:
        redis_store.set("portfolio", json.dumps(portfolio_data))
    except Exception as e:
        logging.error(f"Redis save_portfolio error: {e}")


def rebalance_portfolio(weights):
    portfolio = get_portfolio()
    total_value = sum(portfolio.get(asset, 0.0) for asset in portfolio)
    new_allocations = {}
    for asset, target_weight in weights.items():
        target_value = round(total_value * target_weight, 2)
        new_allocations[asset] = target_value
    save_portfolio(new_allocations)
    return new_allocations

def get_open_positions():
    try:
        data = redis_store.get("open_positions")
        if data:
            positions = json.loads(data)
            # Ensure nested dict structure
            for symbol, value in list(positions.items()):
                if not isinstance(value, dict):  # old single-position format
                    positions[symbol] = {
                        value.get("bot_id", "default_bot"): value
                    }
            return positions
        else:
            empty = {}
            redis_store.set("open_positions", json.dumps(empty))
            return empty
    except Exception as e:
        logging.error(f"Redis get_open_positions error: {e}")
        return {}

def save_open_positions(positions_data):
    try:
        redis_store.set("open_positions", json.dumps(positions_data))
    except Exception as e:
        logging.error(f"Redis save_open_positions error: {e}")

def remove_open_position(symbol, strategy):
    try:
        positions = get_open_positions()
        if symbol in positions and strategy in positions[symbol]:
            del positions[symbol][strategy]
            if not positions[symbol]:  # if no other bots remain on this symbol
                del positions[symbol]
            save_open_positions(positions)
            logging.info(f"Removed open position for {symbol} - {strategy}")
    except Exception as e:
        logging.error(f"Error removing open position: {e}")

def log_event(**kwargs):
    with log_lock:
        with open(WEBHOOK_LOG_FILE, 'a') as f:
            kwargs['timestamp'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S %Z")
            json.dump(kwargs, f)
            f.write("\n")


def in_cooldown(key):
    now = datetime.now(pytz.timezone("America/Toronto"))
    return cooldowns.get(key, 0) > now


def set_cooldown(key, seconds):
    cooldowns[key] = time.time() + seconds


@app.route('/ping')
def ping():
    return "OK", 200

@app.route('/health')
def health():
    return jsonify({"status": "ok"}), 200

@app.route('/webhook', methods=['POST'])
@limiter.limit("20 per 10 seconds")
def webhook():
    data = request.get_json()
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    trade_log = get_trade_log()

    if not data or data.get("webhook_secret") != WEBHOOK_SECRET:
        return jsonify({"status": "unauthorized"}), 401

    symbol = data.get("symbol")
    action = data.get("action")
    bot_id = data.get("bot_id", "N/A")
    raw_strategy = data.get("strategy", "unknown")
    strategy = raw_strategy.split("-")[0] if raw_strategy else "unknown"
    txid = data.get("txid", "")

    price = fetch_real_price(symbol) if symbol else 0.0

    # New: Try CAD-based fixed investment amount first
    cad_env_key = f"{symbol}_CAD"
    try:
        cad_amount = float(os.getenv(cad_env_key, "0"))
    except Exception:
        cad_amount = 0

    try:
        if cad_amount > 0 and price > 0:
            volume = round(cad_amount / price, 8)
        else:
            # Fallback to old volume-based env var
            volume_env = os.getenv(f"{symbol}_VOL", "0.01")
            volume = round(float(volume_env), 6)
    except Exception:
        volume = 0.01

    key = f"{bot_id}:{symbol}"
    if in_cooldown(key):
        log_event(symbol=symbol, action=action, bot_id=bot_id, status="ignored - cooldown")
        return jsonify({"status": "cooldown - try later"}), 429
    set_cooldown(key, cooldown_period)

    portfolio = get_portfolio()
    open_positions = get_open_positions()

    result = {
        "symbol": symbol,
        "action": action,
        "bot_id": bot_id,
        "timestamp": timestamp,
    }

    # Check if shorts are globally disabled
    if action.startswith("ENTER-SHORT") or action.startswith("EXIT-SHORT"):
        if not ALLOW_SHORTS:
            result["status"] = "shorts disabled"
            log_event(**result)
            return jsonify(result)

    try:
        if action == "ENTER-LONG":
            if symbol in open_positions and strategy in open_positions[symbol]:
                # Already have open long position for this bot on this symbol
                result["status"] = "ignored - already in position for this bot"
            else:
                if place_kraken_order(symbol, "ENTER-LONG", volume):
                    if symbol not in open_positions:
                        open_positions[symbol] = {}
                    open_positions[symbol][strategy] = {
                        "side": "long",
                        "entry_time": timestamp,
                        "volume": volume,
                        "entry_price": price
                    }
                    save_trade_log(trade_log)
                    save_open_positions(open_positions)
                    log_trade(symbol, "BUY", volume, price, strategy, txid)
                    result["status"] = "buy"
                else:
                    result["status"] = "error placing buy order"

        elif action == "EXIT-LONG":
            if symbol in open_positions and strategy in open_positions[symbol] and open_positions[symbol][strategy]["side"] == "long":
                entry_data = open_positions[symbol][strategy]
                pnl = (price - entry_data["entry_price"]) * entry_data["volume"]
                roi = (pnl / (entry_data["entry_price"] * entry_data["volume"])) * 100 if entry_data["entry_price"] else 0

                if place_kraken_order(symbol, "EXIT-LONG", volume):
                    trade_log.append({
                        "symbol": symbol,
                        "side": "long",
                        "entry_time": entry_data["entry_time"],
                        "exit_time": timestamp,
                        "entry_price": entry_data["entry_price"],
                        "exit_price": price,
                        "pnl": round(pnl, 2),
                        "roi": round(roi, 2)
                    })
                    save_trade_log(trade_log)
                    log_trade(symbol, "SELL", volume, price, strategy, txid)
                    remove_open_position(symbol, strategy)
                    result["status"] = "sell"
                else:
                    result["status"] = "error placing sell order"
            else:
                result["status"] = "ignored - no long to exit for this bot"

        elif action == "ENTER-SHORT":
            if symbol in open_positions and strategy in open_positions[symbol]:
                # Already have open short position for this bot on this symbol
                result["status"] = "ignored - already in position for this bot"
            else:
                if place_kraken_order(symbol, "ENTER-SHORT", volume):
                    if symbol not in open_positions:
                        open_positions[symbol] = {}
                    open_positions[symbol][strategy] = {
                        "side": "short",
                        "entry_time": timestamp,
                        "volume": volume,
                        "entry_price": price
                    }
                    save_trade_log(trade_log)
                    save_open_positions(open_positions)
                    log_trade(symbol, "SELL", volume, price, strategy, txid)
                    result["status"] = "short opened"
                else:
                    result["status"] = "error placing short sell order"

        elif action == "EXIT-SHORT":
            if symbol in open_positions and strategy in open_positions[symbol] and open_positions[symbol][strategy]["side"] == "short":
                entry_data = open_positions[symbol][strategy]
                pnl = (entry_data["entry_price"] - price) * entry_data["volume"]
                roi = (pnl / (entry_data["entry_price"] * entry_data["volume"])) * 100 if entry_data["entry_price"] else 0

                if place_kraken_order(symbol, "EXIT-SHORT", volume):
                    trade_log.append({
                        "symbol": symbol,
                        "side": "short",
                        "entry_time": entry_data["entry_time"],
                        "exit_time": timestamp,
                        "entry_price": entry_data["entry_price"],
                        "exit_price": price,
                        "pnl": round(pnl, 2),
                        "roi": round(roi, 2)
                    })
                    save_trade_log(trade_log)
                    log_trade(symbol, "BUY", volume, price, strategy, txid)
                    remove_open_position(symbol, strategy)
                    result["status"] = "short closed"
                else:
                    result["status"] = "error placing short cover order"
            else:
                result["status"] = "ignored - no short to exit for this bot"

        elif action == "REBALANCE":
            weights = data.get("weights", {})
            rebalanced = rebalance_portfolio(weights)
            result["status"] = "portfolio rebalanced"
            result["new_allocations"] = rebalanced

        else:
            result["status"] = "error - unsupported action"

    except Exception as e:
        logging.error(f"Webhook failure: {str(e)}")
        result["status"] = "exception"
        result["error"] = str(e)

    log_event(**result)
    print(result)
    return jsonify(result)

def get_trade_log():
    try:
        data = redis_store.get("trade_log")
        if data:
            return json.loads(data)
        return []
    except Exception as e:
        logging.error(f"Redis get_trade_log error: {e}")
        return []

def save_trade_log(trades):
    try:
        redis_store.set("trade_log", json.dumps(trades))
    except Exception as e:
        logging.error(f"Redis save_trade_log error: {e}")

@app.route("/dashboard")
def dashboard():
    portfolio = get_portfolio()
    open_positions = get_open_positions()
    trade_log = get_trade_log()  # Load persistent trade log from Redis

    total_trades = len(trade_log)
    open_count = len(open_positions)

    total_pnl = sum(trade.get("pnl", 0.0) for trade in trade_log)
    average_roi = (sum(trade.get("roi", 0.0) for trade in trade_log) / total_trades) if total_trades else 0.0

    html = """
    <html>
    <head><title>Trade Dashboard</title></head>
    <body style="font-family:sans-serif; padding:30px;">
        <h1>📈 Trading Dashboard</h1>
        <p><b>Total closed trades:</b> {{ total_trades }}</p>
        <p><b>Total Realized PnL:</b> ${{ '%.2f'|format(total_pnl) }}</p>
        <p><b>Average ROI:</b> {{ '%.2f'|format(average_roi) }}%</p>
        <p><b>Open positions:</b> {{ open_count }}</p>

        <h2>🟢 Open Positions</h2>
        <ul>
        {% for symbol, bots in open_positions.items() %}
        {% for bot_id, pos in bots.items() %}
            <li><b>{{ symbol }}</b> [{{ bot_id }}]: {{ pos.side }} (since {{ pos.entry_time }})</li>
        {% endfor %}
        {% else %}
        <li>None</li>
        {% endfor %}
        </ul>

        <h2>📊 Portfolio Allocation</h2>
        <ul>
        {% for asset, amount in portfolio.items() %}
            <li><b>{{ asset }}</b>: ${{ '%.2f'|format(amount) }}</li>
        {% else %}
            <li>No assets</li>
        {% endfor %}
        </ul>

        <h2>📜 Trade Log</h2>
        <table border="1" cellpadding="5">
            <tr><th>Symbol</th><th>Side</th><th>Entry Time</th><th>Exit Time</th><th>Entry Price</th><th>Exit Price</th><th>PnL</th><th>ROI (%)</th></tr>
            {% for trade in trade_log[::-1] %}
            <tr>
                <td>{{ trade.symbol }}</td>
                <td>{{ trade.side }}</td>
                <td>{{ trade.entry_time }}</td>
                <td>{{ trade.exit_time }}</td>
                <td>{{ trade.entry_price }}</td>
                <td>{{ trade.exit_price }}</td>
                <td>{{ trade.pnl }}</td>
                <td>{{ trade.roi }}</td>
            </tr>
            {% else %}
            <tr><td colspan="8">No trades yet</td></tr>
            {% endfor %}
        </table>
    </body>
    </html>
    """
    return render_template_string(
        html,
        total_trades=total_trades,
        open_count=open_count,
        open_positions=open_positions,
        trade_log=trade_log,
        portfolio=portfolio,
        total_pnl=total_pnl,
        average_roi=average_roi
    )

def log_trade(symbol, action, volume, price, strategy, txid):
    with open(TRADE_LOG_FILE, 'a', newline='') as file:
        writer = csv.writer(file)
        writer.writerow([datetime.now(), symbol, action, volume, price, strategy, txid])


def fetch_real_price(symbol):
    try:
        if not symbol:
            return 0.0
        kraken_pair = kraken_symbol_map.get(symbol, symbol)
        kraken_symbol_map.get(symbol, symbol).upper()
        url = f"https://api.kraken.com/0/public/Ticker?pair={kraken_pair}"
        response = requests.get(url)
        data = response.json()
        result = list(data['result'].values())[0]
        return float(result['c'][0])
    except Exception as e:
        app.logger.error(f"Failed to fetch price for {symbol}: {e}")
        return 0.0

MOMENTUM_DAYS = 14
MIN_MOMENTUM_THRESHOLD = 0.02  # 2%
MIN_WEIGHT_CHANGE = 0.05       # 5% minimum weight change to rebalance

def get_price_history(symbol, days):
    history_file = f"{symbol}_history.csv"
    if not os.path.exists(history_file):
        return []
    with open(history_file, 'r') as f:
        rows = [r for r in csv.reader(f) if r]
    return rows[-days:] if len(rows) >= days else rows

def calculate_momentum(symbol):
    rows = get_price_history(symbol, MOMENTUM_DAYS)
    if len(rows) < 2:
        return 0.0
    try:
        old_price = float(rows[0][1])
        new_price = float(rows[-1][1])
        if old_price <= 0:
            return 0.0
        return (new_price - old_price) / old_price
    except Exception as e:
        rebalance_logger.error(f"Error calculating momentum for {symbol}: {e}")
        return 0.0

def smooth_weights(current_weights, target_weights, smoothing_factor=0.3):
    # Move current weights towards target weights by smoothing_factor
    new_weights = {}
    for asset in target_weights:
        current = current_weights.get(asset, 0)
        target = target_weights[asset]
        new_weights[asset] = round(current + smoothing_factor * (target - current), 4)
    return new_weights

def perform_rotation():
    app.logger.info("Smart Portfolio Rotation triggered.")
    price_today = datetime.now().date()

    # Update price history for each symbol
    for sym in symbols:
        try:
            with open(f"{sym}_history.csv", 'a') as f:
                writer = csv.writer(f)
                price = fetch_real_price(sym)
                writer.writerow([price_today, price])
        except Exception as e:
            rebalance_logger.error(f"Error updating price history for {sym}: {e}")

    # Calculate momentum and filter by threshold
    momentum_data = {}
    for sym in symbols:
        mom = calculate_momentum(sym)
        if mom >= MIN_MOMENTUM_THRESHOLD:
            momentum_data[sym] = mom

    if not momentum_data:
        app.logger.info("No assets passed momentum threshold.")
        rebalance_logger.info("No assets passed momentum threshold.")
        return

    # Sort by momentum descending
    sorted_assets = sorted(momentum_data.items(), key=lambda x: x[1], reverse=True)
    top_assets = [asset for asset, mom in sorted_assets[:3]]

    # Define target weights (70/20/10)
    target_weights = {}
    if len(top_assets) == 3:
        target_weights = {
            top_assets[0]: 0.7,
            top_assets[1]: 0.2,
            top_assets[2]: 0.1
        }
    else:
        app.logger.info("Not enough assets for full rebalance.")
        rebalance_logger.info("Not enough assets for full rebalance.")
        return

    # Get current portfolio weights, normalize to sum to 1 (ignore CAD)
    portfolio = get_portfolio()
    total_value = sum(value for asset, value in portfolio.items() if asset != "CAD")
    if total_value <= 0:
        app.logger.info("Empty portfolio, skipping rebalance.")
        rebalance_logger.info("Empty portfolio, skipping rebalance.")
        return

    current_weights = {}
    for asset in target_weights:
        current_weights[asset] = portfolio.get(asset, 0) / total_value

    # Check if weight changes exceed minimum threshold
    max_change = max(abs(current_weights.get(a, 0) - target_weights[a]) for a in target_weights)
    if max_change < MIN_WEIGHT_CHANGE:
        app.logger.info(f"Weight change {max_change:.3f} below threshold {MIN_WEIGHT_CHANGE}, skipping rebalance.")
        rebalance_logger.info(f"Weight change {max_change:.3f} below threshold {MIN_WEIGHT_CHANGE}, skipping rebalance.")
        return

    # Smooth weights to avoid big jumps (optional)
    smoothed_weights = smooth_weights(current_weights, target_weights, smoothing_factor=0.3)

    rebalance_payload = {
        "webhook_secret": WEBHOOK_SECRET,
        "action": "REBALANCE",
        "weights": smoothed_weights
    }

    try:
        response = requests.post("http://localhost:5002/webhook", json=rebalance_payload, timeout=15)
        app.logger.info(f"Rebalance webhook sent: {smoothed_weights} | Status: {response.status_code}")
        rebalance_logger.info(f"Rebalance webhook sent: {smoothed_weights} | Status: {response.status_code}")
    except Exception as e:
        app.logger.error(f"Rebalance webhook failed: {e}")
        rebalance_logger.error(f"Rebalance webhook failed: {e}")

# Scheduler to run every 3 days at midnight Toronto time
scheduler = BackgroundScheduler(timezone=pytz.timezone("America/Toronto"))
scheduler.add_job(func=perform_rotation, trigger='cron', hour=0, minute=0, day='*/3')
scheduler.start()

for job in scheduler.get_jobs():
    print(f"Scheduled job: {job}")


@app.route("/rotate", methods=['POST'])
def manual_rotation():
    data = request.get_json()
    if not data or data.get("webhook_secret") != WEBHOOK_SECRET:
        return jsonify({"error": "unauthorized"}), 401
    try:
        perform_rotation()
        return jsonify({"status": "rotation triggered"})
    except Exception as e:
        app.logger.error(f"Error during manual rotation: {e}", exc_info=True)
        return jsonify({"error": "rotation failed", "message": str(e)}), 500


@app.route("/rebalance", methods=['POST'])
def manual_rebalance():
    data = request.get_json()
    if not data or data.get("webhook_secret") != WEBHOOK_SECRET:
        return jsonify({"error": "unauthorized"}), 401

    try:
        perform_rotation()
        return jsonify({"message": "Smart portfolio rebalance triggered manually."}), 200
    except Exception as e:
        logging.error(f"Manual rebalance error: {e}")
        return jsonify({"error": str(e)}), 500

for job in scheduler.get_jobs():
    print(f"Scheduled job: {job}")

if __name__ == "__main__":
    app.run(port=5002, threaded=True)