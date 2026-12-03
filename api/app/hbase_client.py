from dataclasses import dataclass
from typing import Dict, List, Optional
import happybase

from app.config import (
    HBASE_META_TABLE,
    HBASE_THRIFT_HOST,
    HBASE_THRIFT_PORT,
    HBASE_TIMEOUT_MS,
)


class ServiceNotReadyError(Exception):
    """Raised when HBase is unreachable or no active generation is published."""


@dataclass(frozen=True)
class ActiveGeneration:
    generation: str
    daily_sales_table: str
    customer_summary_table: str
    monthly_category_table: str


def decode_row(raw_row: Dict[bytes, bytes]) -> Dict[str, str]:
    """Decode HBase byte column keys/values into UTF-8 strings."""
    return {k.decode("utf-8"): v.decode("utf-8") for k, v in raw_row.items()}


def customer_row_key(customer_id: str) -> bytes:
    """Compute salted HBase row key (<id % 4>|<customer_id>) for customer_summary."""
    bucket = int(customer_id[1:]) % 4
    return f"{bucket}|{customer_id}".encode("utf-8")


class HBaseStore:
    """Thin HappyBase reader that resolves the active generation per request."""

    def __init__(
        self,
        host: str = HBASE_THRIFT_HOST,
        port: int = HBASE_THRIFT_PORT,
        meta_table: str = HBASE_META_TABLE,
        timeout_ms: int = HBASE_TIMEOUT_MS,
    ) -> None:
        self.host = host
        self.port = port
        self.meta_table = meta_table
        self.timeout_ms = timeout_ms

    def _connect(self) -> happybase.Connection:
        try:
            return happybase.Connection(
                host=self.host,
                port=self.port,
                transport="buffered",
                protocol="binary",
                timeout=self.timeout_ms,
            )
        except Exception as exc:
            raise ServiceNotReadyError(f"Unable to connect to HBase Thrift: {exc}") from exc

    def _read_active_generation(self, conn: happybase.Connection) -> ActiveGeneration:
        try:
            meta = conn.table(self.meta_table)
            raw = meta.row(b"active")
        except Exception as exc:
            raise ServiceNotReadyError(f"Failed reading {self.meta_table}: {exc}") from exc

        if not raw:
            raise ServiceNotReadyError("No active data generation has been published")

        decoded = decode_row(raw)
        required = (
            "m:generation",
            "m:daily_sales_table",
            "m:customer_summary_table",
            "m:monthly_category_table",
        )
        if any(not decoded.get(col) for col in required):
            raise ServiceNotReadyError("Incomplete active generation pointer in metadata")

        return ActiveGeneration(
            generation=decoded["m:generation"],
            daily_sales_table=decoded["m:daily_sales_table"],
            customer_summary_table=decoded["m:customer_summary_table"],
            monthly_category_table=decoded["m:monthly_category_table"],
        )

    def get_health(self) -> str:
        conn = self._connect()
        try:
            active = self._read_active_generation(conn)
            return active.generation
        finally:
            conn.close()

    def get_daily_sales(self, sale_date: str) -> Optional[dict]:
        conn = self._connect()
        try:
            active = self._read_active_generation(conn)
            raw = conn.table(active.daily_sales_table).row(sale_date.encode("utf-8"))
            if not raw:
                return None
            row = decode_row(raw)
            return {
                "date": sale_date,
                "orders_count": int(row["m:orders_count"]),
                "units_sold": int(row["m:units_sold"]),
                "net_revenue": row["m:net_revenue"],
            }
        finally:
            conn.close()

    def get_customer_summary(self, customer_id: str) -> Optional[dict]:
        conn = self._connect()
        try:
            active = self._read_active_generation(conn)
            raw = conn.table(active.customer_summary_table).row(customer_row_key(customer_id))
            if not raw:
                return None
            row = decode_row(raw)
            return {
                "customer_id": customer_id,
                "customer_name": row["m:customer_name"],
                "orders_count": int(row["m:orders_count"]),
                "units_purchased": int(row["m:units_purchased"]),
                "lifetime_value": row["m:lifetime_value"],
            }
        finally:
            conn.close()

    def get_monthly_categories(self, month: str) -> List[dict]:
        conn = self._connect()
        try:
            active = self._read_active_generation(conn)
            prefix = f"{month}#".encode("utf-8")
            categories: List[dict] = []
            for rk, raw in conn.table(active.monthly_category_table).scan(row_prefix=prefix):
                row_key = rk.decode("utf-8")
                _, category = row_key.split("#", 1)
                row = decode_row(raw)
                categories.append(
                    {
                        "category": category,
                        "orders_count": int(row["m:orders_count"]),
                        "units_sold": int(row["m:units_sold"]),
                        "net_revenue": row["m:net_revenue"],
                    }
                )
            categories.sort(key=lambda item: item["category"])
            return categories
        finally:
            conn.close()
