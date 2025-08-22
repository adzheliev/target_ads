import os
import uuid
import random
from datetime import datetime, timedelta, timezone

import pandas as pd

DATA_DIR = os.environ.get("DATA_DIR", "/opt/airflow/data")

def _random_ip():
    return f"203.0.113.{random.randint(1, 254)}"

def generate():
    os.makedirs(DATA_DIR, exist_ok=True)

    now = datetime.now(timezone.utc)
    start = now - timedelta(minutes=45)

    n_impr = 500
    rows_impr = []
    for _ in range(n_impr):
        ts = start + timedelta(seconds=random.randint(0, 45*60))
        rows_impr.append({
            "req_id": str(uuid.uuid4()),
            "user_id": random.randint(1, 1_000_000),
            "campaign_id": random.randint(1, 12),
            "creative_id": random.randint(1, 40),
            "ip": _random_ip(),
            "ua": random.choice([
                "Mozilla/5.0", "Chrome/131.0", "Safari/605.1.15", "", "Firefox/128.0"
            ]),
            "ts": ts.isoformat()
        })
    impr = pd.DataFrame(rows_impr)

    for _ in range(5):
        impr = pd.concat([impr, impr.sample(1, random_state=random.randint(1, 9999))], ignore_index=True)

    n_clicks = 150
    rows_clk = []
    burst_ip = "203.0.113.99"
    burst_start = now - timedelta(minutes=1, seconds=20)
    for i in range(8):
        ts = burst_start + timedelta(seconds=i % 9)
        rows_clk.append({
            "req_id": str(uuid.uuid4()),
            "user_id": random.randint(1, 1_000_000),
            "campaign_id": random.randint(1, 12),
            "creative_id": random.randint(1, 40),
            "ip": burst_ip,
            "ua": "Mozilla/5.0",
            "ts": ts.isoformat()
        })

    for _ in range(n_clicks - len(rows_clk)):
        ts = start + timedelta(seconds=random.randint(0, 45*60))
        rows_clk.append({
            "req_id": str(uuid.uuid4()),
            "user_id": random.randint(1, 1_000_000),
            "campaign_id": random.randint(1, 12),
            "creative_id": random.randint(1, 40),
            "ip": _random_ip(),
            "ua": random.choice(["Mozilla/5.0", "", "Chrome/131.0"]),
            "ts": ts.isoformat()
        })

    clk = pd.DataFrame(rows_clk)

    impr_path = os.path.join(DATA_DIR, "impressions.csv")
    clk_path = os.path.join(DATA_DIR, "clicks.csv")
    impr.to_csv(impr_path, index=False)
    clk.to_csv(clk_path, index=False)
    print(f"Generated {impr_path} & {clk_path}")

if __name__ == "__main__":
    generate()
