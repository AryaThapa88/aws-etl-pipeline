"""AWS helper utilities: S3, Glue Data Catalog, SSM Parameter Store."""
from __future__ import annotations
import json, time
from typing import Any
import boto3
from botocore.exceptions import ClientError
from src.utils.logger import get_logger

log = get_logger(__name__)


def s3_key_exists(bucket: str, key: str, region: str = "us-east-1") -> bool:
    s3 = boto3.client("s3", region_name=region)
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise


def list_s3_prefixes(bucket: str, prefix: str, region: str = "us-east-1") -> list[str]:
    s3 = boto3.client("s3", region_name=region)
    paginator = s3.get_paginator("list_objects_v2")
    prefixes: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            prefixes.append(cp["Prefix"])
    return prefixes


def upload_json(obj: Any, bucket: str, key: str, region: str = "us-east-1") -> None:
    s3 = boto3.client("s3", region_name=region)
    s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(obj, indent=2, default=str), ContentType="application/json")
    log.info("Uploaded JSON", extra={"bucket": bucket, "key": key})


def delete_s3_prefix(bucket: str, prefix: str, region: str = "us-east-1", batch_size: int = 1000) -> int:
    s3 = boto3.client("s3", region_name=region)
    paginator = s3.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        for i in range(0, len(objects), batch_size):
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objects[i:i+batch_size]})
            deleted += len(objects[i:i+batch_size])
    log.info("Deleted objects", extra={"bucket": bucket, "prefix": prefix, "count": deleted})
    return deleted


def update_glue_table_location(database: str, table: str, new_location: str, region: str = "us-east-1") -> None:
    glue = boto3.client("glue", region_name=region)
    tbl = glue.get_table(DatabaseName=database, Name=table)["Table"]
    for f in ("DatabaseName","CreateTime","UpdateTime","IsRegisteredWithLakeFormation","CatalogId","VersionId"):
        tbl.pop(f, None)
    tbl["StorageDescriptor"]["Location"] = new_location
    glue.update_table(DatabaseName=database, TableInput=tbl)
    log.info("Updated Glue table", extra={"database": database, "table": table, "location": new_location})


def get_ssm_parameter(name: str, region: str = "us-east-1") -> str:
    ssm = boto3.client("ssm", region_name=region)
    return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]
