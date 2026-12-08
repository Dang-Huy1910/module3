import argparse
from datetime import datetime, timezone
import logging
import os
from typing import Any, Dict, List
import boto3
from botocore.client import Config
import clickhouse_connect

from src.common.serialization import deserialize_event
from src.common.validation import ValidationError, validate_order_created, validate_product_viewed

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("warehouse_loader")


class WarehouseLoader:
    """Reads raw JSON objects from S3 Data Lake, validates schemas,

    and loads into ClickHouse analytical tables.
    """

    def __init__(
        self,
        s3_endpoint: str,
        bucket_name: str,
        clickhouse_host: str,
        clickhouse_port: int,
        clickhouse_db: str,
        clickhouse_user: str = "default",
        clickhouse_password: str = "",
        aws_access_key: str = "anykey",
        aws_secret_key: str = "anysecret",
    ):
        self.bucket_name = bucket_name
        self.s3_client = boto3.client(
            "s3",
            endpoint_url=s3_endpoint,
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
            config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
            region_name="us-east-1",
        )
        self.ch_client = clickhouse_connect.get_client(
            host=clickhouse_host,
            port=clickhouse_port,
            database=clickhouse_db,
            username=clickhouse_user,
            password=clickhouse_password,
        )

    ORDER_COLUMNS = [
        "event_id",
        "event_time",
        "order_id",
        "customer_id",
        "total_amount",
        "currency",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
    ]
    VIEW_COLUMNS = [
        "event_id",
        "event_time",
        "customer_id",
        "product_id",
        "session_id",
        "device_type",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
    ]

    def _list_keys(self, prefix: str) -> List[str]:
        """Lists every object key under prefix (paginated). S3 errors propagate."""
        keys: List[str] = []
        paginator = self.s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket_name, Prefix=prefix):
            for obj in page.get("Contents", []) or []:
                key = obj["Key"]
                if key.endswith(".json"):
                    keys.append(key)
        return sorted(keys)

    @staticmethod
    def _provenance_from_key(key: str) -> Dict[str, Any]:
        """Fallback: recover Kafka provenance from the deterministic S3 key layout."""
        parts: Dict[str, Any] = {}
        for segment in key.split("/"):
            if "=" not in segment:
                continue
            name, value = segment.split("=", 1)
            if name == "topic":
                parts["topic"] = value
            elif name == "partition":
                parts["partition"] = int(value)
            elif name == "offset":
                parts["offset"] = int(value.removesuffix(".json"))
        return parts

    @staticmethod
    def _parse_event_time(value: str) -> datetime:
        raw = value.strip()
        if raw.endswith(("Z", "z")):
            raw = raw[:-1] + "+00:00"
        return datetime.fromisoformat(raw).astimezone(timezone.utc)

    def load_from_prefix(self, prefix: str = "raw/") -> Dict[str, int]:
        """Loads all raw JSON objects under prefix into ClickHouse.

        - S3 / ClickHouse errors propagate so the batch job fails and can be re-run.
        - Only events that are malformed or violate the data contract are skipped.
        - Re-loading the same prefix is safe: tables are ReplacingMergeTree(ORDER BY event_id),
          so queries with FINAL return each business event exactly once.
        """
        order_rows: List[List[Any]] = []
        view_rows: List[List[Any]] = []
        stats = {"objects": 0, "orders": 0, "product_views": 0, "skipped": 0}

        keys = self._list_keys(prefix)
        logger.info("Found %d objects in s3://%s/%s", len(keys), self.bucket_name, prefix)

        for key in keys:
            stats["objects"] += 1
            response = self.s3_client.get_object(Bucket=self.bucket_name, Key=key)
            raw_bytes = response["Body"].read()
            metadata = {k.lower(): v for k, v in (response.get("Metadata") or {}).items()}

            key_info = self._provenance_from_key(key)
            try:
                kafka_topic = metadata.get("kafka-topic") or key_info["topic"]
                kafka_partition = int(metadata.get("kafka-partition", key_info.get("partition")))
                kafka_offset = int(metadata.get("kafka-offset", key_info.get("offset")))
            except (KeyError, TypeError, ValueError):
                logger.warning("[SKIP] %s: missing Kafka provenance metadata", key)
                stats["skipped"] += 1
                continue

            try:
                event = deserialize_event(raw_bytes)
                event_type = event.get("event_type")
                if event_type == "OrderCreated":
                    validate_order_created(event)
                    order_rows.append(
                        [
                            event["event_id"],
                            self._parse_event_time(event["event_time"]),
                            event["order_id"],
                            event["customer_id"],
                            int(event["total_amount"]),
                            event["currency"],
                            kafka_topic,
                            kafka_partition,
                            kafka_offset,
                        ]
                    )
                elif event_type == "ProductViewed":
                    validate_product_viewed(event)
                    view_rows.append(
                        [
                            event["event_id"],
                            self._parse_event_time(event["event_time"]),
                            event["customer_id"],
                            event["product_id"],
                            event["session_id"],
                            event["device_type"],
                            kafka_topic,
                            kafka_partition,
                            kafka_offset,
                        ]
                    )
                else:
                    raise ValidationError(f"Unsupported event_type: {event_type!r}", error_type="UNKNOWN_EVENT_TYPE")
            except (ValueError, TypeError, ValidationError) as err:
                # ValidationError of our own; ValueError/TypeError from bad JSON / bad timestamps.
                logger.warning("[SKIP] %s: %s", key, err)
                stats["skipped"] += 1
                continue

        if order_rows:
            self.ch_client.insert("orders", order_rows, column_names=self.ORDER_COLUMNS)
        if view_rows:
            self.ch_client.insert("product_views", view_rows, column_names=self.VIEW_COLUMNS)

        stats["orders"] = len(order_rows)
        stats["product_views"] = len(view_rows)
        logger.info(
            "Load complete: objects=%d, orders=%d, product_views=%d, skipped=%d",
            stats["objects"],
            stats["orders"],
            stats["product_views"],
            stats["skipped"],
        )
        return stats


def main():
    default_s3 = os.getenv("S3_ENDPOINT_URL", "http://object-storage:8333")
    default_bucket = os.getenv("S3_BUCKET_NAME", "ecommerce-raw")
    default_ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    default_ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    default_ch_db = os.getenv("CLICKHOUSE_DB", "analytics")
    default_ch_user = os.getenv("CLICKHOUSE_USER", "default")
    default_ch_password = os.getenv("CLICKHOUSE_PASSWORD", "")
    default_access = os.getenv("AWS_ACCESS_KEY_ID", "anykey")
    default_secret = os.getenv("AWS_SECRET_ACCESS_KEY", "anysecret")

    parser = argparse.ArgumentParser(description="Load S3 raw events to ClickHouse.")
    parser.add_argument("--prefix", type=str, default="raw/")
    args = parser.parse_args()

    loader = WarehouseLoader(
        s3_endpoint=default_s3,
        bucket_name=default_bucket,
        clickhouse_host=default_ch_host,
        clickhouse_port=default_ch_port,
        clickhouse_db=default_ch_db,
        clickhouse_user=default_ch_user,
        clickhouse_password=default_ch_password,
        aws_access_key=default_access,
        aws_secret_key=default_secret,
    )
    loader.load_from_prefix(prefix=args.prefix)


if __name__ == "__main__":
    main()
