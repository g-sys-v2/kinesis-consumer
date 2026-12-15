"""
Reads output of Kinesis stream stored in S3 bucket and prints top n records.
"""

import os
import pandas as pd

storage_options = {
    "key": os.environ.get("AWS_ACCESS_KEY_ID", "test"),
    "secret": os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    "client_kwargs": {"endpoint_url": os.environ.get("AWS_ENDPOINT_URL", "http://localstack:4566")},
}
df = pd.read_parquet("s3://my-bucket/enriched/", storage_options=storage_options)
pd.set_option('display.max_columns', None)
pd.set_option('display.max_colwidth', None)
print(df.head(int(os.environ.get("SAMPLE_SIZE", 50))))
