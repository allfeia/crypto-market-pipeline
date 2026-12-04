import os

from minio import Minio
from minio.commonconfig import ENABLED, Filter
from minio.lifecycleconfig import Expiration, LifecycleConfig, Rule

RULE_ID = "market-raw-expiration"


def main() -> None:
    days = int(os.environ["MINIO_RAW_RETENTION_DAYS"])
    if days < 1:
        raise ValueError("MINIO_RAW_RETENTION_DAYS must be positive")

    bucket = os.environ["MINIO_BUCKET"]
    client = Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    current = client.get_bucket_lifecycle(bucket)
    rules = [rule for rule in current.rules if rule.rule_id != RULE_ID] if current else []
    rules.append(
        Rule(
            ENABLED,
            rule_filter=Filter(prefix="date="),
            rule_id=RULE_ID,
            expiration=Expiration(days=days),
        )
    )
    client.set_bucket_lifecycle(bucket, LifecycleConfig(rules))
    print(f"{bucket}: expire date= objects after {days} days")


if __name__ == "__main__":
    main()
