"""
project_consumer_strickland.py
Real-time avg sentiment by category from either:
- Kafka topic (PROJECT_INGEST=kafka), or
- File tail of data/project_live.json (PROJECT_INGEST=file)

Matches the provided project_producer_case.py fields:
{
  "message": "...",
  "author": "...",
  "timestamp": "YYYY-MM-DD HH:MM:SS",
  "category": "tech|humor|food|travel|entertainment|gaming|other",
  "sentiment": float in [0,1],
  "keyword_mentioned": "...",
  "message_length": int
}
"""

import os
import json
import time
import pathlib
from typing import Any, Dict
from collections import deque, defaultdict

from dotenv import load_dotenv
import matplotlib.pyplot as plt

from utils.utils_logger import logger
from utils.utils_consumer import create_kafka_consumer  # for Kafka mode

load_dotenv()

# -----------------------------
# Config
# -----------------------------
WINDOW = int(os.getenv("PROJECT_WINDOW_SIZE", "50"))      # rolling window per category
MAX_BARS = int(os.getenv("PROJECT_MAX_BARS", "8"))        # render at most N categories
INGEST_MODE = os.getenv("PROJECT_INGEST", "kafka").lower()  # "kafka" or "file"

# Topic & group from THIS project’s producer
def get_json_topic() -> str:
    # Align with project_producer_case.py (PROJECT_TOPIC default 'buzzline-topic')
    return (
        os.getenv("PROJECT_TOPIC")
        or os.getenv("PROJECT_JSON_TOPIC")
        or os.getenv("KAFKA_TOPIC_JSON")
        or "buzzline-topic"
    )

def get_group_id() -> str:
    return os.getenv("PROJECT_GROUP_ID", "buzzline04_group")

# Data file (producer writes here every message)
PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[1]
DATA_FOLDER = PROJECT_ROOT / "data"
DATA_FILE = DATA_FOLDER / "project_live.json"

# State: category -> deque of recent sentiments
category_windows: Dict[str, deque] = defaultdict(lambda: deque(maxlen=WINDOW))

# -----------------------------
# Helpers
# -----------------------------
def _to_json(value: Any):
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        s = value.decode("utf-8", errors="ignore")
    else:
        s = str(value)
    try:
        return json.loads(s)
    except json.JSONDecodeError:
        logger.warning(f"Skipping non-JSON: {s[:120]}")
        return None

def _update_state(msg: dict) -> bool:
    """
    Use 'category' and 'sentiment' if present (producer always sets them).
    Returns True if state updated.
    """
    cat = msg.get("category")
    sent = msg.get("sentiment")
    if cat is None or sent is None:
        logger.warning(f"missing fields: category={cat} sentiment={sent} in {msg}")
        return False
    try:
        sent = float(sent)
    except Exception:
        logger.warning(f"non-numeric sentiment={sent!r} in {msg}")
        return False
    category_windows[cat].append(sent)
    return True

def _averages() -> Dict[str, float]:
    return {c: (sum(d)/len(d)) for c, d in category_windows.items() if len(d) > 0}

def _redraw(ax):
    ax.clear()
    avgs = _averages()
    ax.set_xlim(-1, 1)   # keep symmetric; producer's stub outputs [0,1]
    ax.set_xlabel(f"Avg sentiment (last {WINDOW} msgs/category)")
    ax.set_title("Real-time Avg Sentiment by Category")

    if not avgs:
        ax.text(0.5, 0.5, "Waiting for messages…", ha="center", va="center", transform=ax.transAxes)
        return

    # Show top MAX_BARS by sample size then mean
    ranked = sorted(avgs.items(), key=lambda kv: (len(category_windows[kv[0]]), kv[1]), reverse=True)[:MAX_BARS]
    cats = [c for c, _ in ranked]
    vals = [avgs[c] for c in cats]
    bars = ax.barh(cats, vals)
    for i, c in enumerate(cats):
        n = len(category_windows[c])
        ax.text(vals[i], i, f" {vals[i]:.2f} (n={n})", va="center")

# -----------------------------
# Ingest loops
# -----------------------------
def run_kafka_loop(ax):
    topic = get_json_topic()
    group_id = get_group_id()
    logger.info(f"[KAFKA] topic={topic} group={group_id}")

    consumer = create_kafka_consumer(
        topic_provided=topic,
        group_id_provided=group_id,
        value_deserializer_provided=lambda b: b.decode("utf-8", errors="replace"),
    )

    logger.info("Entering Kafka consume loop…")
    msg_count = 0
    for record in consumer:
        value = getattr(record, "value", None)   # already decoded str
        msg = _to_json(value)
        if not msg:
            continue
        msg_count += 1
        if msg_count % 10 == 0:
            logger.info(f"Kafka received {msg_count} msgs; last keys={list(msg.keys())}")
        used = _update_state(msg)
        if not used:
            logger.debug(f"Skipped msg: {msg}")
        _redraw(ax)
        plt.pause(0.001)

def run_file_loop(ax):
    logger.info(f"[FILE] tailing {DATA_FILE}")
    DATA_FOLDER.mkdir(parents=True, exist_ok=True)
    DATA_FILE.touch(exist_ok=True)

    # Start reading from end (fresh stream). Change to 0 to ingest historical lines too.
    start_at_end = True

    with DATA_FILE.open("r", encoding="utf-8") as f:
        if start_at_end:
            f.seek(0, os.SEEK_END)
        logger.info("Entering file tail loop…")
        msg_count = 0
        while True:
            line = f.readline()
            if not line:
                time.sleep(0.2)
                continue
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except Exception as e:
                logger.warning(f"Bad JSON line: {line[:120]} | {e}")
                continue
            msg_count += 1
            if msg_count % 10 == 0:
                logger.info(f"File received {msg_count} msgs; last keys={list(msg.keys())}")
            used = _update_state(msg)
            if not used:
                logger.debug(f"Skipped msg: {msg}")
            _redraw(ax)
            plt.pause(0.001)

# -----------------------------
# Main
# -----------------------------
def main():
    # Interactive plotting setup
    plt.ion()
    fig, ax = plt.subplots(figsize=(8, 5))
    plt.tight_layout()
    _redraw(ax)
    plt.show()
    plt.pause(0.001)

    mode = INGEST_MODE
    if mode == "file":
        run_file_loop(ax)
    else:
        run_kafka_loop(ax)

if __name__ == "__main__":
    main()
