# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Replay the next days
# MAGIC
# MAGIC Simulates the nightly feeds of a warehouse club. Each run releases the **next `days` days**
# MAGIC (starting 2017-01-01, ending 2017-03-31) into the landing volume:
# MAGIC
# MAGIC | Folder | Format | Content | Loaded in Phase 2 by |
# MAGIC |---|---|---|---|
# MAGIC | `transactions/date=…/` | JSON lines | that day's basket lines | Auto Loader |
# MAGIC | `coupon_redemptions/date=…/` | CSV | coupons redeemed that day | streaming table |
# MAGIC | `inventory/date=…/` | JSON lines | end-of-day stock for items sold (generated) | streaming table |
# MAGIC | `members/` | CSV | member changes that day (generated) | streaming table → AUTO CDC |
# MAGIC | `promotions/week=…/` | CSV | displays/mailers, on the first day of each week | streaming table |
# MAGIC
# MAGIC **Deliberately messy** so Phase 3 data-quality rules have work: ~1% duplicate rows, an occasional
# MAGIC null `household_id` or negative `quantity`, and from **2017-02-15** transactions gain a new
# MAGIC `payment_method` field (schema evolution for Auto Loader).
# MAGIC
# MAGIC Already-released days are skipped, so re-running never duplicates a day.

# COMMAND ----------

dbutils.widgets.text("landing", "")   # passed by the job, e.g. /Volumes/<catalog>/landing/raw_files
dbutils.widgets.text("days", "7")
LANDING = dbutils.widgets.get("landing")
assert LANDING, "Set the landing parameter"
DAYS = int(dbutils.widgets.get("days"))
SEED = f"{LANDING}/_seed"

import glob
import hashlib
import os
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd

FIRST, LAST = date(2017, 1, 1), date(2017, 3, 31)
SCHEMA_CHANGE_DAY = date(2017, 2, 15)


def h(*parts) -> int:
    return int(hashlib.md5("|".join(map(str, parts)).encode()).hexdigest(), 16)


def payment_method(basket_id) -> str:
    """One method per basket, so every line of a checkout agrees: 60% card, 20% cash, 15% mobile, 5% EBT."""
    n = h(basket_id, "payment") % 100
    return "CARD" if n < 60 else "CASH" if n < 80 else "MOBILE" if n < 95 else "EBT"


def out(folder: str, filename: str) -> str:
    path = f"{LANDING}/{folder}"
    os.makedirs(path, exist_ok=True)
    return f"{path}/{filename}"

# COMMAND ----------

# MAGIC %md ## Which days are next?

# COMMAND ----------

tx_dir = f"{LANDING}/transactions"
released = sorted(
    date.fromisoformat(d.split("=", 1)[1])
    for d in (os.listdir(tx_dir) if os.path.isdir(tx_dir) else [])
    if d.startswith("date=")
)
start = released[-1] + timedelta(days=1) if released else FIRST
to_release = [start + timedelta(days=i) for i in range(DAYS) if start + timedelta(days=i) <= LAST]
print(f"already released: {len(released)} days; releasing now: {to_release[0] if to_release else '-'} .. {to_release[-1] if to_release else '-'}")
if not to_release:
    dbutils.notebook.exit("All days up to 2017-03-31 are already released.")

# COMMAND ----------

# MAGIC %md ## Load seed data and current member state

# COMMAND ----------

tx_all = pd.read_parquet(f"{SEED}/transactions.parquet")
tx_all["day"] = tx_all.transaction_timestamp.dt.date
redemptions = pd.read_parquet(f"{SEED}/coupon_redemptions.parquet")
redemptions["day"] = pd.to_datetime(redemptions.redemption_date).dt.date
promotions = pd.read_parquet(f"{SEED}/promotions.parquet")
stores = pd.concat(pd.read_csv(f, dtype=str) for f in glob.glob(f"{LANDING}/stores/*.csv"))

# Latest version of each member = last row per household across all change files
members = pd.concat(pd.read_csv(f, dtype=str) for f in glob.glob(f"{LANDING}/members/*.csv"))
members = members.sort_values("change_ts").groupby("household_id").tail(1).set_index("household_id")

# COMMAND ----------

# MAGIC %md ## Release each day

# COMMAND ----------

summary = []
for day in to_release:
    rng = np.random.default_rng(int(day.strftime("%Y%m%d")))
    n = {"day": day.isoformat()}

    # --- transactions (JSON) ------------------------------------------------
    t = tx_all[tx_all.day == day].drop(columns="day").copy()
    if len(t):
        dups = t.sample(n=max(1, len(t) // 100), random_state=int(day.strftime("%Y%m%d")))
        t = pd.concat([t, dups], ignore_index=True)                   # ~1% duplicates
        if rng.random() < 0.25:
            t.loc[t.index[0], "household_id"] = None                  # missing member id
        if rng.random() < 0.25:
            t.loc[t.index[-1], "quantity"] = -abs(t.loc[t.index[-1], "quantity"])  # bad quantity
        if day >= SCHEMA_CHANGE_DAY:                                  # schema evolution
            t["payment_method"] = t.basket_id.map(payment_method)
        t["transaction_timestamp"] = t.transaction_timestamp.dt.strftime("%Y-%m-%dT%H:%M:%S")
        t.to_json(out(f"transactions/date={day}", "transactions.json"), orient="records", lines=True)
    n["transactions"] = len(t)

    # --- coupon redemptions (CSV) -------------------------------------------
    r = redemptions[redemptions.day == day].drop(columns="day")
    if len(r):
        r.to_csv(out(f"coupon_redemptions/date={day}", "coupon_redemptions.csv"), index=False)
    n["redemptions"] = len(r)

    # --- inventory (JSON, generated): stock for every store/product sold today --
    sold = tx_all[tx_all.day == day].groupby(["store_id", "product_id"]).quantity.sum().reset_index()
    if len(sold):
        sold["on_hand_qty"] = rng.integers(0, 250, size=len(sold))
        sold.loc[rng.random(len(sold)) < 0.03, "on_hand_qty"] = 0     # some stock-outs
        sold["on_order_qty"] = np.where(sold.on_hand_qty < 25, rng.integers(50, 300, size=len(sold)), 0)
        sold["snapshot_date"] = day.isoformat()
        sold.rename(columns={"quantity": "units_sold"}).to_json(
            out(f"inventory/date={day}", "inventory.json"), orient="records", lines=True)
    n["inventory"] = len(sold)

    # --- promotions (CSV), released on the first day of each week ------------
    if (day - FIRST).days % 7 == 0:
        week = (day - FIRST).days // 7 + 1
        p = promotions[promotions.week == week]
        if len(p):
            p.to_csv(out(f"promotions/week={week:02d}", "promotions.csv"), index=False)
        n["promotions"] = len(p)

    # --- member changes (CSV, generated) -------------------------------------
    changes = []
    active = members[members.membership_status == "ACTIVE"]
    for i, hh in enumerate(rng.choice(active.index, size=min(len(active), rng.poisson(1.2)), replace=False)):
        row = members.loc[hh].copy()
        kind = rng.choice(["move", "tier", "cancel"], p=[0.45, 0.4, 0.15])
        if kind == "move":
            new_store = stores.sample(1, random_state=h(hh, day) % 2**32).iloc[0]
            row[["home_store_id", "region", "city", "state"]] = new_store[["store_id", "region", "city", "state"]].values
            row["zip_code"] = f"{10000 + h(hh, day, 'zip') % 89999:05d}"
        elif kind == "tier":
            row["membership_tier"] = "Gold Star" if row.membership_tier == "Executive" else "Executive"
        else:
            row["membership_status"] = "CANCELLED"
        row["operation"] = "UPDATE"
        row["change_ts"] = datetime(day.year, day.month, day.day, 18, 0, i).isoformat()
        members.loc[hh] = row
        changes.append(row.rename(hh))
    if changes:
        pd.DataFrame(changes).rename_axis("household_id").reset_index().to_csv(
            out("members", f"members_{day}.csv"), index=False)
    n["member_changes"] = len(changes)

    summary.append(n)

display(pd.DataFrame(summary).fillna(0))
