"""Sample dunnhumby Complete Journey down to the project's 10k-20k record limit.

Approach
- Window: first quarter of 2017 (Jan 1 - Mar 31) -> ~90 days of daily files to replay.
- Households: random households that have demographics (so members have a profile),
  added one by one until the window holds ~TARGET transactions.
- Every other table is trimmed to rows the sampled transactions reference.

Output: data/sample/<table>.parquet  (uploaded to the landing volume's _seed folder)
"""
from pathlib import Path

import pandas as pd
import pyreadr

ROOT = Path(__file__).resolve().parent.parent
RAW, OUT = ROOT / "data" / "raw", ROOT / "data" / "sample"
TARGET, MAX_ROWS, SEED = 15_000, 20_000, 42
START, END = pd.Timestamp("2017-01-01"), pd.Timestamp("2017-04-01")  # END exclusive
WEEKS = range(1, 14)  # weeks covering Q1


def load(name: str) -> pd.DataFrame:
    ext = ".rds" if name in ("transactions",) else ".rda"
    df = next(iter(pyreadr.read_r(str(RAW / f"{name}{ext}")).values()))
    # categoricals -> plain strings so Parquet/Spark see simple types
    for c in df.select_dtypes("category").columns:
        df[c] = df[c].astype("string")
    return df


tx = load("transactions")
tx = tx[(tx.transaction_timestamp >= START) & (tx.transaction_timestamp < END)]
demo = load("demographics")

# Pick households (with demographics) until we reach the target
per_hh = tx[tx.household_id.isin(demo.household_id)].groupby("household_id").size()
per_hh = per_hh.sample(frac=1, random_state=SEED)
chosen, total = [], 0
for hh, n in per_hh.items():
    if total + n > MAX_ROWS:
        continue
    chosen.append(hh)
    total += n
    if total >= TARGET:
        break

tx = tx[tx.household_id.isin(chosen)].reset_index(drop=True)
products = load("products")
products = products[products.product_id.isin(tx.product_id)]
demo = demo[demo.household_id.isin(chosen)]

campaigns = load("campaigns")
campaigns = campaigns[campaigns.household_id.isin(chosen)]
camp_desc = load("campaign_descriptions")
camp_desc = camp_desc[camp_desc.campaign_id.isin(campaigns.campaign_id)]

coupons = load("coupons")
coupons = coupons[coupons.campaign_id.isin(camp_desc.campaign_id) & coupons.product_id.isin(products.product_id)]

redemptions = load("coupon_redemptions")
red_day = pd.to_datetime(redemptions.redemption_date)
redemptions = redemptions[redemptions.household_id.isin(chosen) & (red_day >= START) & (red_day < END)]

promos = load("promotions_sample")
promos = promos[
    promos.product_id.isin(products.product_id)
    & promos.store_id.isin(tx.store_id)
    & promos.week.isin(WEEKS)
]

tables = {
    "transactions": tx,
    "products": products,
    "demographics": demo,
    "campaigns": campaigns,
    "campaign_descriptions": camp_desc,
    "coupons": coupons,
    "coupon_redemptions": redemptions,
    "promotions": promos,
}

OUT.mkdir(parents=True, exist_ok=True)
print(f"households: {len(chosen)}   window: {START.date()} .. {(END - pd.Timedelta(days=1)).date()}")
for name, df in tables.items():
    if len(df) > MAX_ROWS:
        df = df.sample(n=MAX_ROWS, random_state=SEED)
        tables[name] = df
    df.to_parquet(OUT / f"{name}.parquet", index=False)
    print(f"  {name:<22} {len(df):>7,} rows")
print(f"  {'TOTAL':<22} {sum(len(d) for d in tables.values()):>7,} rows")
print(f"stores in sample: {tx.store_id.nunique()}   days with sales: {tx.transaction_timestamp.dt.date.nunique()}")
