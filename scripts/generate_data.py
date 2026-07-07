"""generate_data.py — 產生本課程所有練習用的合成資料(純標準函式庫、可重現)。

執行:
    python3 scripts/generate_data.py

輸出(全部在 data/ 底下):
    data/taxi_trips.csv        — 類 NYC Taxi 行程,含髒資料(缺值/負值/離群/重複),用於清洗練習
    data/zones.csv             — 區域維度表(小表,用於 broadcast join 練習)
    data/users.csv             — 使用者維度
    data/transactions.csv      — 交易事實表(用於 join / groupBy / window)
    data/events.jsonl          — 半結構化事件(巢狀 JSON,用於 VARIANT / from_json / streaming)
    data/skewed_orders.csv     — 刻意製造傾斜的訂單(少數 key 佔大量資料,用於 data skew 練習)
    data/many_small/*.csv      — 大量小檔(small files problem 練習)

所有隨機皆固定 seed,任何人重跑結果一致。
"""

import csv
import json
import os
import random
from datetime import datetime, timedelta

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DATA = os.path.join(ROOT, "data")
os.makedirs(DATA, exist_ok=True)

RNG = random.Random(42)
BASE = datetime(2024, 1, 1, 0, 0, 0)


def _ts(offset_minutes):
    return (BASE + timedelta(minutes=offset_minutes)).strftime("%Y-%m-%d %H:%M:%S")


def gen_taxi(n=60000):
    """類 NYC Taxi。刻意混入髒資料以供清洗:
    - 約 3% 缺 passenger_count
    - 約 2% trip_distance 為負或 0
    - 約 1% fare_amount 為極端離群值
    - 約 1% 為重複列
    - 少數 pickup 時間晚於 dropoff
    """
    path = os.path.join(DATA, "taxi_trips.csv")
    header = [
        "trip_id", "vendor_id", "pickup_datetime", "dropoff_datetime",
        "passenger_count", "trip_distance", "pickup_zone", "dropoff_zone",
        "payment_type", "fare_amount", "tip_amount", "total_amount",
    ]
    rows = []
    for i in range(n):
        start = RNG.randint(0, 60 * 24 * 120)  # 120 天內
        dur = RNG.randint(3, 90)
        dist = round(RNG.expovariate(1 / 3.0), 2)
        pcount = RNG.choices([1, 2, 3, 4, 5], weights=[60, 20, 8, 7, 5])[0]
        fare = round(2.5 + dist * RNG.uniform(2.0, 3.5) + dur * 0.2, 2)
        tip = round(fare * RNG.choice([0, 0, 0.1, 0.15, 0.2, 0.25]), 2)
        total = round(fare + tip + 0.5, 2)
        pay = RNG.choice(["credit", "cash", "credit", "credit", "no_charge"])
        row = {
            "trip_id": i,
            "vendor_id": RNG.choice(["V1", "V2", "V3"]),
            "pickup_datetime": _ts(start),
            "dropoff_datetime": _ts(start + dur),
            "passenger_count": pcount,
            "trip_distance": dist,
            "pickup_zone": RNG.randint(1, 60),
            "dropoff_zone": RNG.randint(1, 60),
            "payment_type": pay,
            "fare_amount": fare,
            "tip_amount": tip,
            "total_amount": total,
        }
        # 注入髒資料
        r = RNG.random()
        if r < 0.03:
            row["passenger_count"] = ""              # 缺值
        elif r < 0.05:
            row["trip_distance"] = round(-RNG.uniform(0.1, 5), 2)  # 負距離
        elif r < 0.06:
            row["fare_amount"] = round(RNG.uniform(5000, 20000), 2)  # 離群
            row["total_amount"] = row["fare_amount"] + row["tip_amount"]
        elif r < 0.065:
            row["dropoff_datetime"] = _ts(start - 5)  # 下車早於上車
        rows.append(row)
        if r > 0.99:  # 重複列
            rows.append(dict(row))

    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=header)
        w.writeheader()
        w.writerows(rows)
    print(f"  taxi_trips.csv: {len(rows)} rows")


def gen_zones():
    path = os.path.join(DATA, "zones.csv")
    boroughs = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["zone_id", "zone_name", "borough"])
        for z in range(1, 61):
            w.writerow([z, f"Zone_{z}", RNG.choice(boroughs)])
    print("  zones.csv: 60 rows")


def gen_users(n=5000):
    path = os.path.join(DATA, "users.csv")
    countries = ["TW", "US", "JP", "DE", "IN", "BR"]
    tiers = ["free", "pro", "enterprise"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["user_id", "signup_date", "country", "tier", "age"])
        for u in range(1, n + 1):
            d = (BASE - timedelta(days=RNG.randint(0, 900))).strftime("%Y-%m-%d")
            w.writerow([u, d, RNG.choice(countries),
                        RNG.choices(tiers, weights=[70, 25, 5])[0],
                        RNG.randint(18, 70)])
    print(f"  users.csv: {n} rows")


def gen_transactions(n=200000, n_users=5000):
    path = os.path.join(DATA, "transactions.csv")
    cats = ["books", "electronics", "grocery", "toys", "clothing", "sports"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["txn_id", "user_id", "ts", "category", "amount", "quantity"])
        for t in range(n):
            w.writerow([
                t,
                RNG.randint(1, n_users),
                _ts(RNG.randint(0, 60 * 24 * 180)),
                RNG.choice(cats),
                round(RNG.uniform(1, 500), 2),
                RNG.randint(1, 5),
            ])
    print(f"  transactions.csv: {n} rows")


def gen_events(n=30000):
    """半結構化巢狀事件(JSON Lines),用於 from_json / VARIANT / schema 演進。"""
    path = os.path.join(DATA, "events.jsonl")
    types = ["click", "view", "purchase", "signup", "error"]
    with open(path, "w", encoding="utf-8") as f:
        for i in range(n):
            et = RNG.choice(types)
            evt = {
                "event_id": i,
                "type": et,
                "ts": _ts(RNG.randint(0, 60 * 24 * 30)),
                "user": {"id": RNG.randint(1, 5000),
                         "device": RNG.choice(["ios", "android", "web"])},
                "props": {},
            }
            if et == "purchase":
                evt["props"] = {"sku": f"SKU-{RNG.randint(1, 999)}",
                                "price": round(RNG.uniform(1, 300), 2),
                                "items": RNG.randint(1, 4)}
            elif et == "error":
                evt["props"] = {"code": RNG.choice([500, 502, 400, 404]),
                                "msg": "something failed"}
            elif et == "click":
                evt["props"] = {"x": RNG.randint(0, 1920), "y": RNG.randint(0, 1080)}
            f.write(json.dumps(evt, ensure_ascii=False) + "\n")
    print(f"  events.jsonl: {n} rows")


def gen_skewed(n=300000):
    """刻意傾斜:key='HOT' 佔 ~70% 的列,其餘平均分佈,用於 salting / AQE skew join。"""
    path = os.path.join(DATA, "skewed_orders.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "cust_key", "amount"])
        for i in range(n):
            if RNG.random() < 0.70:
                key = "HOT"
            else:
                key = f"C{RNG.randint(1, 5000)}"
            w.writerow([i, key, round(RNG.uniform(1, 1000), 2)])
    print(f"  skewed_orders.csv: {n} rows (key 'HOT' ~70%)")

    # 對應的維度表(每個 cust_key 一列),用於 join
    dpath = os.path.join(DATA, "customers.csv")
    keys = ["HOT"] + [f"C{i}" for i in range(1, 5001)]
    with open(dpath, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["cust_key", "segment"])
        for k in keys:
            w.writerow([k, RNG.choice(["A", "B", "C"])])
    print(f"  customers.csv: {len(keys)} rows")


def gen_many_small(n_files=200, rows_each=50):
    """大量小檔,用於 small files problem 練習。"""
    d = os.path.join(DATA, "many_small")
    os.makedirs(d, exist_ok=True)
    for fi in range(n_files):
        with open(os.path.join(d, f"part_{fi:04d}.csv"), "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["id", "value"])
            for r in range(rows_each):
                w.writerow([fi * rows_each + r, round(RNG.uniform(0, 1), 4)])
    print(f"  many_small/: {n_files} files x {rows_each} rows")


if __name__ == "__main__":
    print("Generating synthetic datasets into data/ ...")
    gen_taxi()
    gen_zones()
    gen_users()
    gen_transactions()
    gen_events()
    gen_skewed()
    gen_many_small()
    print("Done. 全部資料已產生於 data/")
