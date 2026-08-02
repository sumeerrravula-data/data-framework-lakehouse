"""
framework/ingestion/s3_reader.py

Reads files from AWS S3 into pandas DataFrames.
Supports CSV, JSON (records / lines), and Parquet.
Auto-detects format from the file extension; falls back to
content sniffing when the extension is ambiguous.

Usage:
    from framework.ingestion.s3_reader import S3Reader

    reader = S3Reader("s3://my-bucket/incoming/plan_data.csv")

    for file_meta in reader.list_files():
        df = reader.read_file(file_meta)
        print(df.head())
"""

from __future__ import annotations

import io
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Iterator

import boto3
import pandas as pd
from botocore.exceptions import ClientError, NoCredentialsError

from framework.common.logger import get_logger

log = get_logger(__name__)

# ──────────────────────────────────────────────────────────────
# Supported formats
# ──────────────────────────────────────────────────────────────
_EXTENSION_MAP: dict[str, str] = {
    ".csv":     "csv",
    ".tsv":     "csv",
    ".txt":     "csv",
    ".json":    "json",
    ".jsonl":   "json",
    ".ndjson":  "json",
    ".parquet": "parquet",
    ".snappy":  "parquet",
}


# ──────────────────────────────────────────────────────────────
# Data classes
# ──────────────────────────────────────────────────────────────

@dataclass
class FileMetadata:
    """Metadata for a single S3 file."""
    s3_path:       str               # Full s3://bucket/key URI
    bucket:        str
    key:           str
    file_name:     str               # basename
    file_format:   str               # csv | json | parquet | unknown
    size_bytes:    int = 0
    last_modified: datetime | None = None
    extra:         dict = field(default_factory=dict)


# ──────────────────────────────────────────────────────────────
# S3Reader
# ──────────────────────────────────────────────────────────────

class S3ReaderError(Exception):
    """Raised when S3 read operations fail."""


class S3Reader:
    """
    Reads one file or all files under a prefix from S3.

    Args:
        s3_uri: Full S3 URI — either a single file
                (s3://bucket/path/file.csv) or a prefix
                (s3://bucket/path/prefix/) to iterate over.
    """

    def __init__(self, s3_uri: str) -> None:
        self._uri    = s3_uri.rstrip("/")
        self._bucket, self._prefix = self._parse_uri(s3_uri)
        self._client = self._build_client()

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def list_files(self) -> Iterator[FileMetadata]:
        """
        Yield FileMetadata for each matching S3 object.

        If the URI points to a single file, yields exactly one item.
        If the URI points to a prefix (ends with /), yields all
        objects under that prefix.
        """
        is_prefix = self._uri.endswith("/") or not self._looks_like_file(self._prefix)

        if is_prefix:
            yield from self._list_prefix()
        else:
            yield from self._list_single_file()

    def read_file(self, file_meta: FileMetadata) -> pd.DataFrame | None:
        """
        Download and parse a single S3 file into a DataFrame.

        Args:
            file_meta: FileMetadata returned by list_files().

        Returns:
            A pandas DataFrame, or None if the file is empty.

        Raises:
            S3ReaderError: On download or parse failure.
        """
        log.info(
            "Downloading s3://{bucket}/{key}  ({size} bytes)",
            bucket=file_meta.bucket,
            key=file_meta.key,
            size=file_meta.size_bytes,
        )
        raw_bytes = self._download(file_meta.bucket, file_meta.key)

        if not raw_bytes:
            log.warning("Empty file: {key}", key=file_meta.key)
            return None

        fmt = file_meta.file_format
        if fmt == "unknown":
            fmt = self._sniff_format(raw_bytes)

        return self._parse(raw_bytes, fmt, file_meta.file_name)

    # ──────────────────────────────────────────────────────────
    # Internal helpers
    # ──────────────────────────────────────────────────────────

    @staticmethod
    def _parse_uri(uri: str) -> tuple[str, str]:
        """Split s3://bucket/key into (bucket, key)."""
        if not uri.startswith("s3://"):
            raise S3ReaderError(f"Invalid S3 URI — must start with s3://: {uri}")
        without_scheme = uri[5:]
        parts          = without_scheme.split("/", 1)
        bucket         = parts[0]
        key            = parts[1] if len(parts) > 1 else ""
        return bucket, key

    @staticmethod
    def _build_client():
        """Build a boto3 S3 client from environment variables."""
        try:
            return boto3.client(
                "s3",
                aws_access_key_id     = os.getenv("AWS_ACCESS_KEY_ID"),
                aws_secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY"),
                region_name           = os.getenv("AWS_REGION", "us-east-1"),
            )
        except NoCredentialsError as exc:
            raise S3ReaderError(
                "AWS credentials not found. Set AWS_ACCESS_KEY_ID and "
                "AWS_SECRET_ACCESS_KEY environment variables."
            ) from exc

    @staticmethod
    def _looks_like_file(key: str) -> bool:
        """Return True if the key has a known file extension."""
        return PurePosixPath(key).suffix.lower() in _EXTENSION_MAP

    def _list_prefix(self) -> Iterator[FileMetadata]:
        """List all supported files under the S3 prefix."""
        log.info("Listing S3 prefix: s3://{bucket}/{prefix}",
                 bucket=self._bucket, prefix=self._prefix)
        paginator = self._client.get_paginator("list_objects_v2")
        pages     = paginator.paginate(Bucket=self._bucket, Prefix=self._prefix)

        count = 0
        for page in pages:
            for obj in page.get("Contents", []):
                key  = obj["Key"]
                ext  = PurePosixPath(key).suffix.lower()
                fmt  = _EXTENSION_MAP.get(ext, "unknown")
                if fmt == "unknown":
                    log.debug("Skipping unsupported file type: {key}", key=key)
                    continue
                yield FileMetadata(
                    s3_path       = f"s3://{self._bucket}/{key}",
                    bucket        = self._bucket,
                    key           = key,
                    file_name     = PurePosixPath(key).name,
                    file_format   = fmt,
                    size_bytes    = obj.get("Size", 0),
                    last_modified = obj.get("LastModified"),
                )
                count += 1

        log.info("Found {n} supported file(s) under prefix.", n=count)

    def _list_single_file(self) -> Iterator[FileMetadata]:
        """Yield metadata for a single S3 file."""
        try:
            resp = self._client.head_object(Bucket=self._bucket, Key=self._prefix)
        except ClientError as exc:
            raise S3ReaderError(
                f"Cannot access s3://{self._bucket}/{self._prefix}: {exc}"
            ) from exc

        ext  = PurePosixPath(self._prefix).suffix.lower()
        fmt  = _EXTENSION_MAP.get(ext, "unknown")
        yield FileMetadata(
            s3_path       = f"s3://{self._bucket}/{self._prefix}",
            bucket        = self._bucket,
            key           = self._prefix,
            file_name     = PurePosixPath(self._prefix).name,
            file_format   = fmt,
            size_bytes    = resp.get("ContentLength", 0),
            last_modified = resp.get("LastModified"),
        )

    def _download(self, bucket: str, key: str) -> bytes:
        """Download an S3 object and return its raw bytes."""
        try:
            buf  = io.BytesIO()
            self._client.download_fileobj(bucket, key, buf)
            return buf.getvalue()
        except ClientError as exc:
            raise S3ReaderError(
                f"Failed to download s3://{bucket}/{key}: {exc}"
            ) from exc

    def _parse(self, raw: bytes, fmt: str, file_name: str) -> pd.DataFrame:
        """Parse raw bytes into a DataFrame based on format."""
        try:
            if fmt == "csv":
                return self._parse_csv(raw)
            elif fmt == "json":
                return self._parse_json(raw)
            elif fmt == "parquet":
                return self._parse_parquet(raw)
            else:
                raise S3ReaderError(f"Unsupported file format '{fmt}' for file: {file_name}")
        except Exception as exc:
            raise S3ReaderError(
                f"Failed to parse {file_name} as {fmt}: {exc}"
            ) from exc

    @staticmethod
    def _parse_csv(raw: bytes) -> pd.DataFrame:
        """Parse CSV/TSV bytes. Handles BOM, mixed delimiters."""
        # Use pandas sniffer to detect delimiter
        sample = raw[:4096].decode("utf-8-sig", errors="replace")
        sep    = ","
        if "\t" in sample and "," not in sample:
            sep = "\t"
        elif "|" in sample and "," not in sample:
            sep = "|"

        return pd.read_csv(
            io.BytesIO(raw),
            sep             = sep,
            encoding        = "utf-8-sig",
            dtype           = str,          # keep everything as string in Bronze
            keep_default_na = False,        # preserve literal "NA", "NULL" strings
            na_values       = [],           # no automatic NA inference
        )

    @staticmethod
    def _parse_json(raw: bytes) -> pd.DataFrame:
        """Parse JSON (array of objects) or JSONL (newline-delimited)."""
        text = raw.decode("utf-8-sig", errors="replace").strip()

        # JSONL / newline-delimited JSON
        if text.startswith("{"):
            return pd.read_json(
                io.StringIO(text),
                lines  = True,
                dtype  = str,
            )
        # JSON array
        return pd.read_json(
            io.StringIO(text),
            dtype = str,
        )

    @staticmethod
    def _parse_parquet(raw: bytes) -> pd.DataFrame:
        """Parse Parquet bytes. Converts all columns to string for Bronze."""
        df = pd.read_parquet(io.BytesIO(raw))
        # Convert all columns to string — Bronze is schema-on-read
        return df.astype(str)

    @staticmethod
    def _sniff_format(raw: bytes) -> str:
        """Attempt to detect format from file content."""
        sample = raw[:256].lstrip()
        if sample.startswith(b"{") or sample.startswith(b"["):
            return "json"
        if sample[:4] == b"PAR1":          # Parquet magic bytes
            return "parquet"
        return "csv"                        # default assumption
