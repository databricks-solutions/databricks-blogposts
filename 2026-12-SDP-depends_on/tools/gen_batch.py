"""Generate one "hour" of synthetic landing files.

Usage: python3 tools/gen_batch.py <batch_no> [new_customers=50] [existing_orders=200]

Writes data/batches/bNN/customers_bNN.json and orders_bNN.json:
- <new_customers> new customers NNN-xxxx, each with one first order in the same hour
  (an early-arriving fact relative to the dimension).
- <existing_orders> orders for customers created in earlier batches (none for batch 1).
Order IDs are BNN-Oxxxxx, so null counts can be split by batch.
"""
import datetime as dt
import json
import os
import random
import sys

b = int(sys.argv[1])
n_new = int(sys.argv[2]) if len(sys.argv) > 2 else 50
n_exist = int(sys.argv[3]) if len(sys.argv) > 3 else 200
random.seed(b)
t0 = dt.datetime(2026, 12, 1, 9, 0) + dt.timedelta(hours=b)
out = f"data/batches/b{b:02d}"
os.makedirs(out, exist_ok=True)
regions = ["EAST", "WEST", "NORTH", "SOUTH"]
segments = ["GOLD", "SILVER", "BRONZE"]

customers, orders = [], []
for i in range(1, n_new + 1):
    cid = f"N{b:02d}-{i:04d}"
    customers.append({"customer_id": cid, "email": f"{cid.lower()}@example.com",
                      "region": random.choice(regions), "segment": random.choice(segments),
                      "updated_at": (t0 + dt.timedelta(minutes=1)).isoformat()})
    orders.append({"customer_id": cid})
earlier = [f"N{pb:02d}-{i:04d}" for pb in range(1, b) for i in range(1, n_new + 1)]
for _ in range(n_exist if earlier else 0):
    orders.append({"customer_id": random.choice(earlier)})
random.shuffle(orders)
for k, o in enumerate(orders, 1):
    o.update({"order_id": f"B{b:02d}-O{k:05d}", "store_id": f"S{random.randint(1, 300):03d}",
              "amount": round(random.uniform(5, 250), 2),
              "order_ts": (t0 + dt.timedelta(seconds=k)).isoformat()})


def dump(path, rows):
    with open(path, "w") as f:
        f.write("\n".join(json.dumps(r) for r in rows) + "\n")


dump(f"{out}/customers_b{b:02d}.json", customers)
dump(f"{out}/orders_b{b:02d}.json", orders)
print(f"batch {b}: {len(customers)} new customers, {len(orders)} orders "
      f"({n_new} new-customer first orders)")
