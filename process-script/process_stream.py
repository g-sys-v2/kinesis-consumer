"""
Metaflow consumer for article publisher Kinesis stream.

Creates one task per stream and immediately begins consuming from it, stopping when the stream has been emptied and
stays idle.

Outputs enriched records as small Parquet files to S3 bucker. Records partitioned by ingest date and shard id. Average
wordcount is not stored but is logged as a Metaflow artifact.
"""

import io
import json
import os
import time
import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timezone
from metaflow import FlowSpec, Parameter, current, retry, step

TEXT_FIELDS = ("text", "message", "content", "body", "sentence")

def _client(service):
    return boto3.client(
        service,
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localstack:4566"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )

def extract_text(raw: str) -> str:
    """Return the text to count words in. Handles plain text and JSON payloads."""
    try:
        obj = json.loads(raw)
    except ValueError:
        return raw
    if isinstance(obj, dict):
        for key in TEXT_FIELDS:
            if isinstance(obj.get(key), str):
                return obj[key]
        return " ".join(v for v in obj.values() if isinstance(v, str))
    if isinstance(obj, str):
        return obj
    return raw

class ArticleFlow(FlowSpec):
    stream_name = Parameter("stream-name", default="MyStream")
    bucket = Parameter("bucket", default="my-bucket")
    prefix = Parameter("prefix", default="enriched")
    batch_size = Parameter(
        "batch-size", default=100, type=int,
        help="Records per Parquet file.",
    )
    idle_timeout = Parameter(
        "idle-timeout", default=10, type=int,
        help="Seconds a fully caught-up shard may stay empty before it is considered done.",
    )
    startup_timeout = Parameter(
        "startup-timeout", default=300, type=int,
        help="Seconds to wait for the stream and bucket to be created.",
    )

    @step
    def start(self):
        """Wait for the producer to create the stream/bucket, then distribute to shards."""
        kinesis, s3 = _client("kinesis"), _client("s3")
        deadline = time.time() + self.startup_timeout
        while True:
            try:
                desc = kinesis.describe_stream(StreamName=self.stream_name)
                if desc["StreamDescription"]["StreamStatus"] == "ACTIVE":
                    s3.head_bucket(Bucket=self.bucket)
                    break
            except Exception as exc:  # stream/bucket not there yet or endpoint warming up
                print(f"waiting for stream/bucket: {type(exc).__name__}")
            if time.time() > deadline:
                raise RuntimeError("stream or bucket did not become available in time")
            time.sleep(2)
        shards, token = [], None
        while True:
            kw = {"StreamName": self.stream_name}
            if token:
                kw["NextToken"] = token
            else:
                pass
            resp = kinesis.list_shards(**kw)
            shards += [s["ShardId"] for s in resp["Shards"]]
            token = resp.get("NextToken")
            if not token:
                break
        self.shard_ids = shards
        self.ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        print(f"distributing to {len(shards)} shard(s): {shards}")
        self.next(self.process_shard, foreach="shard_ids")

    @retry(times=2)
    @step
    def process_shard(self):
        self.shard_id = self.input
        kinesis, s3 = _client("kinesis"), _client("s3")
        schema = pa.schema([
            ("sequence_number", pa.string()),
            ("partition_key", pa.string()),
            ("arrival_ts", pa.timestamp("ms", tz="UTC")),
            ("text", pa.string()),
            ("word_count", pa.int32()),
            ("raw", pa.string()),
        ])
        buf, self.count, self.total_words, self.files = [], 0, 0, []

        def flush():
            if not buf:
                return
            cols = {name: [r[name] for r in buf] for name in schema.names}
            table = pa.Table.from_pydict(cols, schema=schema)
            sink = io.BytesIO()
            pq.write_table(table, sink, compression="zstd")
            # Deterministic key (Note: ensures retried task overwrites instead of writing duplicate)
            key = (
                f"{self.prefix}/ingest_date={self.ingest_date}/shard={self.shard_id}/"
                f"part-{buf[0]['sequence_number']}-{buf[-1]['sequence_number']}.parquet"
            )
            s3.put_object(Bucket=self.bucket, Key=key, Body=sink.getvalue())
            self.files.append(key)
            buf.clear()

        def new_iterator(last_seq):
            kw = {"StreamName": self.stream_name, "ShardId": self.shard_id}
            if last_seq:
                kw.update(
                    ShardIteratorType="AFTER_SEQUENCE_NUMBER",
                    StartingSequenceNumber=last_seq
                )
            else:
                kw["ShardIteratorType"] = "TRIM_HORIZON"
            return kinesis.get_shard_iterator(**kw)["ShardIterator"]

        last_seq, it, idle_since = None, new_iterator(None), time.time()
        while it:
            try:
                resp = kinesis.get_records(ShardIterator=it, Limit=500)
            except kinesis.exceptions.ExpiredIteratorException:
                it = new_iterator(last_seq)
                continue
            for rec in resp["Records"]:
                raw = rec["Data"].decode("utf-8", errors="replace")
                text = extract_text(raw)
                wc = len(text.split())
                buf.append({
                    "sequence_number": rec["SequenceNumber"],
                    "partition_key": rec["PartitionKey"],
                    "arrival_ts": rec["ApproximateArrivalTimestamp"],
                    "text": text,
                    "word_count": wc,
                    "raw": raw,
                })
                last_seq = rec["SequenceNumber"]
                self.count += 1
                self.total_words += wc
                if len(buf) >= self.batch_size:
                    flush()

            it = resp.get("NextShardIterator")  # If None, fully read
            if resp["Records"]:
                idle_since = time.time()
            elif resp.get("MillisBehindLatest", 0) == 0:
                if time.time() - idle_since >= self.idle_timeout:
                    print(f"{self.shard_id}: idle for {self.idle_timeout}s, finishing")
                    break
                time.sleep(1)
            else:
                idle_since = time.time()  # still catching up
        flush()
        print(f"{self.shard_id}: {self.count} records, {len(self.files)} file(s)")
        self.next(self.join)

    @step
    def join(self, inputs):
        self.total_records = sum(i.count for i in inputs)
        total_words = sum(i.total_words for i in inputs)
        self.average_word_count = total_words / self.total_records if self.total_records else 0.0
        self.files = [f for i in inputs for f in i.files]
        self.next(self.end)

    @step
    def end(self):
        print(f"records processed : {self.total_records}")
        print(f"parquet files     : {len(self.files)}")
        print(f"average word_count: {self.average_word_count:.3f}")


if __name__ == "__main__":
    ArticleFlow()
