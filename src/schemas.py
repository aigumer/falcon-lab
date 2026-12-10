"""Explicit StructType definitions for all 15 input tables.

Sources (all relative to ``{input_path}/dt=YYYY-MM-DD/``):
  requests             -> requests/*.jsonl.gz        JSON lines (gzip)
  impressions          -> impressions/*.parquet      Parquet
  clicks               -> clicks/*.parquet           Parquet
  postbacks            -> postbacks/*.parquet        Parquet
  orders               -> orders.csv                 CSV with header
  placement            -> dims/placement.csv         CSV with header
  site                 -> dims/site.csv              CSV with header
  publisher            -> dims/publisher.csv         CSV with header
  platform             -> dims/platform.csv          CSV with header
  category             -> dims/category.csv          CSV with header
  banner               -> dims/banner.csv            CSV with header
  campaign             -> dims/campaign.csv          CSV with header
  advertiser           -> dims/advertiser.csv        CSV with header
  site_enrichment      -> enrichment/site_enrichment.jsonl
  campaign_enrichment  -> enrichment/campaign_enrichment.jsonl

Staging keeps every field nullable on purpose: the layer is a faithful copy of
what arrived, so logical keys are documented by TABLE_GRAIN_KEYS but not
enforced here. CSV booleans (``t``/``f``) are staged as StringType because
Spark's CSV reader maps ``t``/``f`` to NULL under BooleanType; Phase 2 casts
them. ``requests.data`` stays a raw JSON string (its nested key spelling varies
by store integration). Money is DoubleType because the dictionary specifies
float/double, not decimal.
"""

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

REQUESTS_SCHEMA = StructType(
    [
        StructField("request_id", StringType(), True),
        StructField("placement_id", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("customer_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("user_agent", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("country", StringType(), True),
        StructField("has_preview", BooleanType(), True),
        StructField("data", StringType(), True),
    ]
)

IMPRESSIONS_SCHEMA = StructType(
    [
        StructField("impression_id", StringType(), True),
        StructField("fid", StringType(), True),
        StructField("placement_id", StringType(), True),
        StructField("banner_id", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("status", StringType(), True),
    ]
)

CLICKS_SCHEMA = StructType(
    [
        StructField("click_id", StringType(), True),
        StructField("fid", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("status", StringType(), True),
    ]
)

POSTBACKS_SCHEMA = StructType(
    [
        StructField("postback_id", StringType(), True),
        StructField("fid", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("revenue", DoubleType(), True),
        StructField("postback_source", StringType(), True),
    ]
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("site_id", StringType(), True),
        StructField("placement_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("payment_type", StringType(), True),
    ]
)

PLACEMENT_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("type", StringType(), True),
        StructField("template", IntegerType(), True),
        StructField("is_test_mode", StringType(), True),
        StructField("site_id", StringType(), True),
        StructField("surface_type", StringType(), True),
        StructField("user_initiated", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

SITE_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("domain", StringType(), True),
        StructField("status", StringType(), True),
        StructField("ads_enabled", StringType(), True),
        StructField("category_id", StringType(), True),
        StructField("publisher_id", StringType(), True),
        StructField("order_volume", DoubleType(), True),
        StructField("average_order", DoubleType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

PUBLISHER_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("status", StringType(), True),
        StructField("ads_enabled", StringType(), True),
        StructField("seller", StringType(), True),
        StructField("rev_share_percentage", DoubleType(), True),
        StructField("platform_id", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

PLATFORM_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("is_active", StringType(), True),
    ]
)

CATEGORY_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("parent_category_id", StringType(), True),
    ]
)

BANNER_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("title", StringType(), True),
        StructField("weight", DoubleType(), True),
        StructField("campaign_id", StringType(), True),
        StructField("is_active", StringType(), True),
        StructField("banner_type", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

CAMPAIGN_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("category_id", StringType(), True),
        StructField("weight", DoubleType(), True),
        StructField("priority", StringType(), True),
        StructField("cpa", DoubleType(), True),
        StructField("cpa_source", StringType(), True),
        StructField("advertiser_id", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

ADVERTISER_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("payout", DoubleType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)

SITE_ENRICHMENT_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("site_id", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
        StructField("resolved_domain", StringType(), True),
        StructField("main_category", StringType(), True),
        StructField("subcategory", StringType(), True),
        StructField("desktop_traffic_share", DoubleType(), True),
        StructField("mobile_traffic_share", DoubleType(), True),
        StructField("male_share", DoubleType(), True),
        StructField("female_share", DoubleType(), True),
        StructField("age_18_to_24", DoubleType(), True),
        StructField("age_25_to_34", DoubleType(), True),
        StructField("age_35_to_44", DoubleType(), True),
        StructField("age_45_to_54", DoubleType(), True),
        StructField("age_55_to_64", DoubleType(), True),
        StructField("age_65_plus", DoubleType(), True),
        StructField("top_country", StringType(), True),
    ]
)

CAMPAIGN_ENRICHMENT_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("campaign_id", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
        StructField("resolved_domain", StringType(), True),
        StructField("main_category", StringType(), True),
        StructField("subcategory", StringType(), True),
        StructField("desktop_traffic_share", DoubleType(), True),
        StructField("mobile_traffic_share", DoubleType(), True),
        StructField("male_share", DoubleType(), True),
        StructField("female_share", DoubleType(), True),
        StructField("age_18_to_24", DoubleType(), True),
        StructField("age_25_to_34", DoubleType(), True),
        StructField("age_35_to_44", DoubleType(), True),
        StructField("age_45_to_54", DoubleType(), True),
        StructField("age_55_to_64", DoubleType(), True),
        StructField("age_65_plus", DoubleType(), True),
        StructField("top_country", StringType(), True),
    ]
)

TABLE_GRAIN_KEYS = {
    "requests": ("one ad request / order page view", "request_id"),
    "impressions": ("one banner render in one slot (re-renders allowed)", "impression_id"),
    "clicks": ("one click on a slot", "click_id"),
    "postbacks": ("one advertiser-reported conversion", "postback_id"),
    "orders": ("one order on a publisher site", "order_id + site_id"),
    "placement": ("one placement row per id in the daily full snapshot", "id + dt"),
    "site": ("one site row per id in the daily full snapshot", "id + dt"),
    "publisher": ("one publisher row per id in the daily full snapshot", "id + dt"),
    "platform": ("one platform row per id in the daily full snapshot", "id + dt"),
    "category": ("one category row per id in the daily full snapshot", "id + dt"),
    "banner": ("one banner row per id in the daily full snapshot", "id + dt"),
    "campaign": ("one campaign row per id in the daily full snapshot", "id + dt"),
    "advertiser": ("one advertiser row per id in the daily full snapshot", "id + dt"),
    "site_enrichment": ("one enrichment row per id in the daily full snapshot", "id + dt"),
    "campaign_enrichment": ("one enrichment row per id in the daily full snapshot", "id + dt"),
}
