# Data Model

Two views of the same data: the **source entities** (landing → bronze → silver) and the **gold star schema**
used for analytics. Diagrams are Mermaid, so GitHub renders them directly.

## 1. Source entities

A warehouse club: **members** shop in **stores**, buying **products** in **baskets**. Marketing targets members
with **campaigns** that issue **coupons**; stores run **promotions** and hold **inventory**.

```mermaid
erDiagram
  MEMBERS ||--o{ TRANSACTIONS : buys
  STORES ||--o{ TRANSACTIONS : "sold at"
  PRODUCTS ||--o{ TRANSACTIONS : "line item"
  STORES ||--o{ MEMBERS : "home store"
  MEMBERS ||--o{ CAMPAIGNS : "targeted by"
  CAMPAIGN_DESCRIPTIONS ||--o{ CAMPAIGNS : describes
  CAMPAIGN_DESCRIPTIONS ||--o{ COUPONS : issues
  PRODUCTS ||--o{ COUPONS : "covered by"
  MEMBERS ||--o{ COUPON_REDEMPTIONS : redeems
  COUPONS ||--o{ COUPON_REDEMPTIONS : "redeemed as"
  STORES ||--o{ INVENTORY : stocks
  PRODUCTS ||--o{ INVENTORY : "stocked as"
  STORES ||--o{ PROMOTIONS : runs
  PRODUCTS ||--o{ PROMOTIONS : "promoted in"
  MEMBERS {
    string household_id PK
    string age
    string income
    string home_store_id FK
    string region
    string membership_tier
    string email "PII"
    string phone "PII"
    timestamp change_ts
  }
  STORES {
    string store_id PK
    string region
    string city
    string store_format
  }
  PRODUCTS {
    string product_id PK
    string department
    string brand
    string product_category
  }
  TRANSACTIONS {
    string basket_id
    string household_id FK
    string store_id FK
    string product_id FK
    double quantity
    double sales_value
    timestamp transaction_timestamp
  }
  CAMPAIGNS {
    string campaign_id FK
    string household_id FK
  }
  CAMPAIGN_DESCRIPTIONS {
    string campaign_id PK
    string campaign_type
    date start_date
    date end_date
  }
  COUPONS {
    string coupon_upc PK
    string product_id FK
    string campaign_id FK
  }
  COUPON_REDEMPTIONS {
    string household_id FK
    string coupon_upc FK
    date redemption_date
  }
  INVENTORY {
    string store_id FK
    string product_id FK
    date snapshot_date
    int on_hand_qty
  }
  PROMOTIONS {
    string product_id FK
    string store_id FK
    int week
    string display_location
  }
```

**Grain of `transactions`:** one product line in one basket (`basket_id` = one checkout visit).
**Generated** (not in Complete Journey): stores, inventory, member contact details/tier/home store, member changes.

## 2. Medallion layers

| Layer | Purpose | Status |
|---|---|---|
| Landing (volume) | Files exactly as delivered, by day | Built (Phase 1) |
| Bronze | Same data as tables + `_source_file`, `_ingested_at` | Built (Phase 2) |
| Silver | Typed, deduplicated, validated; members as SCD Type 2; bad rows in `silver.transactions_quarantine` | Built (Phase 3) |
| Gold | Star schema + business tables (materialized views) | Built (Phase 4) |

## 3. Gold star schema

As built: surrogate keys are `xxhash64` hashes of the natural key; `dim_product` has an "Unknown" row
(`product_sk = -1`); `fact_sales` also carries `item_units` (NULL for fuel/miscellaneous), `coupon_match_disc` and
`total_discount`. `payment_method` was added after the source started
sending it on 2017-02-15; earlier sales show `Not recorded`.

```mermaid
erDiagram
  DIM_MEMBER ||--o{ FACT_SALES : "who (version at purchase)"
  DIM_PRODUCT ||--o{ FACT_SALES : what
  DIM_STORE ||--o{ FACT_SALES : where
  DIM_DATE ||--o{ FACT_SALES : when
  FACT_SALES {
    string basket_id
    bigint member_sk FK
    bigint product_sk FK
    bigint store_sk FK
    int date_key FK
    timestamp transaction_ts
    double quantity
    double sales_value
    double retail_disc
    double coupon_disc
    double total_discount
    string payment_method
  }
  DIM_MEMBER {
    bigint member_sk PK
    string household_id
    string age_band
    string income_band
    string membership_tier
    string region
    string email "masked"
    string phone "masked"
    timestamp valid_from
    timestamp valid_to
    boolean is_current
  }
  DIM_PRODUCT {
    bigint product_sk PK
    string product_id
    string department
    string brand
    string product_category
    string product_type
  }
  DIM_STORE {
    bigint store_sk PK
    string store_id
    string region
    string city
    string state
    string store_format
  }
  DIM_DATE {
    int date_key PK
    date calendar_date
    string day_of_week
    int week_of_year
    int month
    int quarter
    boolean is_weekend
  }
  DIM_CAMPAIGN {
    string campaign_id PK
    string campaign_type
    date start_date
    date end_date
  }
```

Business tables on top (materialized views): `daily_sales_by_store`, `daily_sales_by_department`, `top_products`,
`member_spend_by_income`, `member_lifetime_value`, `coupon_effectiveness`.

## 4. Design decisions

1. **Surrogate keys in gold.** With SCD Type 2 one household has several `dim_member` rows, so `household_id`
   is no longer unique; `member_sk` identifies one version.
2. **SCD Type 2 for members.** A move or tier change closes the old row (`valid_to`) and adds a new one.
   Each sale joins to the version current at `transaction_ts`, so history stays accurate.
3. **IDs as strings.** IDs are labels, not quantities; strings also keep leading zeros.
4. **Region drives row-level security.** Stores and members carry `region`; the row filter sits on `daily_sales_by_store`.
5. **PII in one place.** In gold, email and phone exist only on `dim_member`, where column masks hide them. Bronze and
   silver keep the real values and are open to engineers only.
