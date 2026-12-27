# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Generate reference data
# MAGIC
# MAGIC Writes the slowly-changing **reference files** into the landing volume, from the sampled
# MAGIC Complete Journey data in `_seed/` plus generated attributes it lacks:
# MAGIC
# MAGIC | Folder | Format | Source | Loaded in Phase 2 by |
# MAGIC |---|---|---|---|
# MAGIC | `stores/` | CSV | generated (region, city, format) | COPY INTO |
# MAGIC | `products/` | Parquet | Complete Journey | COPY INTO |
# MAGIC | `campaign_descriptions/` | CSV | Complete Journey | COPY INTO |
# MAGIC | `campaigns/`, `coupons/` | CSV | Complete Journey | streaming tables (`read_files`) |
# MAGIC | `members/` | CSV (change feed) | demographics + generated contact/tier | streaming table → AUTO CDC (SCD2) |
# MAGIC
# MAGIC Safe to re-run: output is deterministic and files are overwritten.

# COMMAND ----------

dbutils.widgets.text("landing", "")   # passed by the job, e.g. /Volumes/<catalog>/landing/raw_files
LANDING = dbutils.widgets.get("landing")
assert LANDING, "Set the landing parameter"
SEED = f"{LANDING}/_seed"

import hashlib
import os
from datetime import date

import numpy as np
import pandas as pd


def h(*parts) -> int:
    """Stable hash so generated values are the same on every run."""
    return int(hashlib.md5("|".join(map(str, parts)).encode()).hexdigest(), 16)


def out(folder: str, filename: str) -> str:
    path = f"{LANDING}/{folder}"
    os.makedirs(path, exist_ok=True)
    return f"{path}/{filename}"


tx = pd.read_parquet(f"{SEED}/transactions.parquet")

# Folders that only receive files later in the replay; created now so streaming readers can start.
os.makedirs(f"{LANDING}/coupon_redemptions", exist_ok=True)

# COMMAND ----------

# MAGIC %md ## Stores (generated)

# COMMAND ----------

REGIONS = {
    "East":    [("Boston", "MA"), ("New York", "NY"), ("Philadelphia", "PA")],
    "West":    [("Seattle", "WA"), ("Portland", "OR"), ("San Diego", "CA")],
    "Central": [("Chicago", "IL"), ("Denver", "CO"), ("Minneapolis", "MN")],
    "South":   [("Dallas", "TX"), ("Atlanta", "GA"), ("Miami", "FL")],
}

rows = []
for sid in sorted(tx.store_id.unique(), key=int):
    region = list(REGIONS)[h(sid, "region") % len(REGIONS)]
    city, state = REGIONS[region][h(sid, "city") % 3]
    rows.append({
        "store_id": sid,
        "store_name": f"Warehouse #{sid}",
        "store_format": "Business Center" if h(sid, "format") % 5 == 0 else "Warehouse",
        "region": region,
        "city": city,
        "state": state,
        "open_date": date(2000 + h(sid, "y") % 16, 1 + h(sid, "m") % 12, 1).isoformat(),
    })
stores = pd.DataFrame(rows)
stores.to_csv(out("stores", "stores_2017-01-01.csv"), index=False)
print(f"stores: {len(stores)}")

# COMMAND ----------

# MAGIC %md ## Products, campaigns, coupons (Complete Journey)

# COMMAND ----------

pd.read_parquet(f"{SEED}/products.parquet").to_parquet(out("products", "products_2017-01-01.parquet"), index=False)
for name in ("campaign_descriptions", "campaigns", "coupons"):
    df = pd.read_parquet(f"{SEED}/{name}.parquet")
    df.to_csv(out(name, f"{name}_2017-01-01.csv"), index=False)
    print(f"{name}: {len(df)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Members: initial snapshot of the change feed
# MAGIC
# MAGIC Demographics plus generated contact details (fake `example.com` emails, `555` phones — used later
# MAGIC for the column-mask demo), home store/region, and membership tier. Every row is an `INSERT`;
# MAGIC the replay notebook later appends `UPDATE` rows (moves, tier changes, cancellations).

# COMMAND ----------

demo = pd.read_parquet(f"{SEED}/demographics.parquet")
home_store = tx.groupby("household_id").store_id.agg(lambda s: s.mode().iat[0])
spend = tx.groupby("household_id").sales_value.sum()
store_by_id = stores.set_index("store_id")

m = demo.copy()
m["home_store_id"] = m.household_id.map(home_store)
m["region"] = m.home_store_id.map(store_by_id.region)
m["city"] = m.home_store_id.map(store_by_id.city)
m["state"] = m.home_store_id.map(store_by_id.state)
m["zip_code"] = [f"{10000 + h(x, 'zip') % 89999:05d}" for x in m.household_id]
m["email"] = [f"member{x}@example.com" for x in m.household_id]
m["phone"] = [f"555-{h(x, 'ph') % 10000:04d}" for x in m.household_id]
m["membership_tier"] = np.where(m.household_id.map(spend) >= spend.quantile(0.7), "Executive", "Gold Star")
m["member_since"] = [date(2008 + h(x, 'since') % 9, 1 + h(x, 'sm') % 12, 1).isoformat() for x in m.household_id]
m["membership_status"] = "ACTIVE"
m["operation"] = "INSERT"
m["change_ts"] = "2016-12-31T00:00:00"
m.to_csv(out("members", "members_2016-12-31.csv"), index=False)
print(f"members: {len(m)}")
display(m.head(5))
