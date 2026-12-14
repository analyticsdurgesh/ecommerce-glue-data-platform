"""Standardise raw strings into typed columns. Pure DataFrame in, DataFrame out."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

TS = "yyyy-MM-dd HH:mm:ss"

# (pattern, parser). Each separator style in the source maps to exactly one layout, so there is no
# dd/MM versus MM/dd guessing: slashes are day first, dashes with a trailing year are month first.
_TS_FORMATS = [
    (r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$", TS),
    (r"^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}$", "yyyy/MM/dd HH:mm:ss"),
    (r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$", "dd/MM/yyyy HH:mm"),
    (r"^\d{2}-\d{2}-\d{4} \d{2}:\d{2}:\d{2}$", "MM-dd-yyyy HH:mm:ss"),
    (r"^\d{2}-[A-Za-z]{3}-\d{4} \d{2}:\d{2} [AP]M$", "dd-MMM-yyyy hh:mm a"),
]
_DATE_FORMATS = [
    (r"^\d{4}-\d{2}-\d{2}$", "yyyy-MM-dd"),
    (r"^\d{2}/\d{2}/\d{4}$", "dd/MM/yyyy"),
    (r"^\d{2}-\d{2}-\d{4}$", "MM-dd-yyyy"),
    (r"^\d{8}$", "yyyyMMdd"),
    (r"^\d{2}-[A-Za-z]{3}-\d{4}$", "dd-MMM-yyyy"),
    (r"^\d{2}\.\d{2}\.\d{4}$", "dd.MM.yyyy"),
]
EMAIL = r"^[A-Za-z0-9._%+-]+@([A-Za-z0-9-]+\.)+[A-Za-z]{2,}$"


def parse_timestamp(c: Column) -> Column:
    c = F.trim(c)
    tries = [F.when(c.rlike(p), F.to_timestamp(c, f)) for p, f in _TS_FORMATS]
    # The generator's trailing Z is cosmetic: the value is the same wall clock as created_at.
    tries.append(
        F.when(
            c.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$"),
            F.to_timestamp(F.regexp_replace(F.regexp_replace(c, "T", " "), "Z", ""), TS),
        )
    )
    tries.append(F.when(c.rlike(r"^\d{13}$"), F.timestamp_millis(c.cast("bigint"))))
    return F.coalesce(*tries)


def parse_date(c: Column) -> Column:
    c = F.trim(c)
    return F.coalesce(*[F.when(c.rlike(p), F.to_date(c, f)) for p, f in _DATE_FORMATS])


def _clean(name: str) -> Column:
    c = F.trim(F.col(name))
    return F.when(c != "", c)


def _ts(name: str) -> Column:
    return F.to_timestamp(F.col(name), TS)


def _money(name: str) -> Column:
    return F.col(name).cast("decimal(14,2)")


def _literal_map(d: dict[str, str]) -> Column:
    return F.create_map(*[F.lit(x) for kv in d.items() for x in kv])


def standardise_location(df: DataFrame, city: str, state: str, ref: dict) -> DataFrame:
    """Canonical city from its name or alias, and state derived from that city."""
    cities = {c.lower(): c for c in ref["city_state"]}
    cities.update({a.lower(): c for a, c in ref["city_aliases"].items()})
    canonical = _literal_map(cities)[F.lower(F.trim(F.col(city)))]
    df = df.withColumn("_city", canonical)
    return (
        df.withColumn("is_city_recognised", F.col("_city").isNotNull())
        .withColumn(state, F.coalesce(_literal_map(ref["city_state"])[F.col("_city")], _clean(state)))
        .withColumn(city, F.coalesce(F.col("_city"), _clean(city)))
        .drop("_city")
    )


def _orders(df: DataFrame, ref: dict) -> DataFrame:
    df = (
        df.withColumn("order_ts", parse_timestamp(F.col("order_date")))
        .withColumn("order_date", F.to_date("order_ts"))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("delivery_date", parse_date(F.col("delivery_date")))
        .withColumn("promised_delivery_date", parse_date(F.col("promised_delivery_date")))
    )
    for c in ("unit_price", "discount", "tax", "shipping_cost"):
        df = df.withColumn(c, _money(c))
    total = F.col("quantity") * F.col("unit_price") - F.col("discount") + F.col("tax") + F.col("shipping_cost")
    return df.withColumn("order_total", total.cast("decimal(14,2)"))


def _payments(df: DataFrame, ref: dict) -> DataFrame:
    return (
        df.withColumn("transaction_ts", _ts("transaction_timestamp"))
        .withColumn("transaction_date", F.to_date("transaction_ts"))
        .withColumn("transaction_amount", _money("transaction_amount"))
        .withColumn("refund_amount", _money("refund_amount"))
    )


def _customers(df: DataFrame, ref: dict) -> DataFrame:
    df = (
        df.withColumn("email", F.lower(_clean("email")))
        .withColumn("is_email_valid", F.coalesce(F.col("email").rlike(EMAIL), F.lit(False)))
        .withColumn("registration_date", parse_date(F.col("registration_date")))
        # A single-country dataset: every observed spelling (IN, india, INDIA, Bharat) means India.
        .withColumn(
            "country",
            F.when(F.lower(F.trim("country")).isin("in", "india", "bharat"), "India").otherwise(_clean("country")),
        )
    )
    return standardise_location(df, "city", "state", ref)


def _products(df: DataFrame, ref: dict) -> DataFrame:
    return (
        df.withColumn("cost_price", _money("cost_price"))
        .withColumn("selling_price", _money("selling_price"))
        .withColumn("inventory_quantity", F.col("inventory_quantity").cast("int"))
    )


def _sellers(df: DataFrame, ref: dict) -> DataFrame:
    df = df.withColumn("seller_rating", F.col("seller_rating").cast("decimal(3,1)")).withColumn(
        "seller_registration_date", parse_date(F.col("seller_registration_date"))
    )
    return standardise_location(df, "seller_city", "seller_state", ref)


_BY_ENTITY = {
    "orders": _orders, "payments": _payments, "customers": _customers, "products": _products, "sellers": _sellers,
}


def with_raw_identity(df: DataFrame, exclude: tuple[str, ...] = ()) -> DataFrame:
    """Keep the untouched source row as JSON (for quarantine and replay) and its hash (for idempotency)."""
    raw = F.to_json(F.struct(*[c for c in df.columns if c not in exclude]))
    return df.withColumn("raw_record", raw).withColumn("record_hash", F.sha2("raw_record", 256))


def standardise(entity: str, raw: DataFrame, ref: dict, defaults: dict) -> DataFrame:
    df = _BY_ENTITY[entity](raw, ref)
    for c in ("created_at", "updated_at", "ingestion_timestamp"):
        df = df.withColumn(c, _ts(c))
    lag_seconds = F.unix_timestamp("ingestion_timestamp") - F.unix_timestamp("updated_at")
    late = (lag_seconds >= defaults["late_arrival_hours"] * 3600) & (
        F.col("updated_at") >= F.lit(defaults["go_live"]).cast("timestamp")
    )
    return df.withColumn("record_version", F.col("record_version").cast("int")).withColumn(
        "_is_late", F.coalesce(late, F.lit(False))
    )
