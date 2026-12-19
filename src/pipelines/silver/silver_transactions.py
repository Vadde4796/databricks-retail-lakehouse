# Silver transactions: validated and de-duplicated, with a quarantine table for the rows that fail.
#
# Written in Python (the rest of silver is SQL) because streaming de-duplication with a watermark
# (dropDuplicatesWithinWatermark) is simplest in the DataFrame API.
#
#   bronze.transactions ──┬─> silver.transactions             rows that pass the rules, duplicates removed
#                         └─> silver.transactions_quarantine  rows that break a rule, with the rule names
#
# Both are streaming tables: each pipeline run reads only the bronze rows added since the last run.

import dlt
from pyspark.sql import functions as F

SOURCE = f"{spark.conf.get('source_catalog')}.bronze.transactions"

# Rows that break any of these go to quarantine instead of silver.
QUARANTINE_RULES = {
    "household_present": "household_id IS NOT NULL",
    "quantity_not_negative": "quantity >= 0",
    "sales_not_negative": "sales_value >= 0",
}
# All rules together; NULL (e.g. a missing quantity) counts as a failure.
ALL_RULES_PASS = "coalesce(" + " AND ".join(f"({r})" for r in QUARANTINE_RULES.values()) + ", false)"


def bronze_transactions():
    # Every column except the bronze-only rescued-data column, so new source columns
    # (payment_method from 2017-02-15) flow into silver without a code change.
    return spark.readStream.table(SOURCE).drop("_rescued_data")


@dlt.table(
    name="transactions",
    comment="One row per product per basket. Validated, duplicates removed. Failing rows are in transactions_quarantine.",
    table_properties={"quality": "silver"},
)
# Three expectation levels, all visible on the pipeline's Data quality tab:
@dlt.expect_all_or_fail({                               # FAIL: stop the update, something is badly wrong
    "basket_present": "basket_id IS NOT NULL",
    "timestamp_present": "transaction_timestamp IS NOT NULL",
})
@dlt.expect_all_or_drop(QUARANTINE_RULES)               # DROP: keep the row out of silver (quarantine has it)
@dlt.expect("quantity_positive", "quantity > 0")        # WARN: count only; zero-quantity lines are real in the source
def transactions():
    return (
        bronze_transactions()
        # The same (basket, product) line can arrive twice. Remember keys for 3 days of event time
        # and drop repeats; older state is cleaned up automatically.
        # _passes_rules is part of the key so a good row is only ever compared with good copies:
        # a bad copy (e.g. negative quantity) can't win the dedup and push out its good original.
        # Bad rows are still dropped by expect_all_or_drop above, so its counts stay meaningful.
        .withColumn("_passes_rules", F.expr(ALL_RULES_PASS))
        .withWatermark("transaction_timestamp", "3 days")
        .dropDuplicatesWithinWatermark(["basket_id", "product_id", "_passes_rules"])
        .drop("_passes_rules")
        .withColumn("_processed_at", F.current_timestamp())
    )


@dlt.table(
    name="transactions_quarantine",
    comment="Bronze transaction rows that broke a data-quality rule; failed_rules names which ones.",
    table_properties={"quality": "quarantine"},
)
def transactions_quarantine():
    failed = [
        F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(name))
        for name, rule in QUARANTINE_RULES.items()
    ]
    return (
        bronze_transactions()
        .where(f"NOT {ALL_RULES_PASS}")
        .withColumn("failed_rules", F.array_compact(F.array(*failed)))
        .withColumn("_processed_at", F.current_timestamp())
    )
