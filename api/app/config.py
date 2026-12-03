import os


HBASE_THRIFT_HOST = os.getenv("HBASE_THRIFT_HOST", "localhost")
HBASE_THRIFT_PORT = int(os.getenv("HBASE_THRIFT_PORT", "9090"))
HBASE_META_TABLE = os.getenv("HBASE_META_TABLE", "shopstream_meta")
HBASE_TIMEOUT_MS = int(os.getenv("HBASE_TIMEOUT_MS", "5000"))
