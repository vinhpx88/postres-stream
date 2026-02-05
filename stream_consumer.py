"""
PostgreSQL Logical Replication Stream Consumer.

This script connects to PostgreSQL using the replication protocol and
consumes changes from a logical replication slot in real-time.

The consumer uses the 'pgoutput' plugin (built into PostgreSQL 10+) to
decode WAL changes into a structured format.
"""

import os
import sys
import signal
import struct
from datetime import datetime, timezone
from typing import Optional, Callable, Any

import psycopg2
from psycopg2.extras import LogicalReplicationConnection
from dotenv import load_dotenv

load_dotenv()

# Database connection settings
DB_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": os.getenv("PG_PORT", "5432"),
    "dbname": os.getenv("PG_DATABASE", "postgres"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "postgres"),
}

REPLICATION_SLOT_NAME = os.getenv("PG_REPLICATION_SLOT", "python_stream_slot")
PUBLICATION_NAME = os.getenv("PG_PUBLICATION", "python_stream_pub")


class PgOutputMessageParser:
    """
    Parser for pgoutput protocol messages.

    pgoutput is PostgreSQL's native logical replication output plugin.
    It produces binary messages that describe database changes.

    Message types:
    - 'B' (66): Begin transaction
    - 'C' (67): Commit transaction
    - 'O' (79): Origin
    - 'R' (82): Relation (table metadata)
    - 'I' (73): Insert
    - 'U' (85): Update
    - 'D' (68): Delete
    - 'T' (84): Truncate
    """

    def __init__(self):
        self.relations = {}  # Cache for relation metadata

    def parse(self, data: bytes) -> Optional[dict]:
        """Parse a pgoutput message and return a structured dict."""
        if not data:
            return None

        msg_type = chr(data[0])
        payload = data[1:]

        parsers = {
            'B': self._parse_begin,
            'C': self._parse_commit,
            'R': self._parse_relation,
            'I': self._parse_insert,
            'U': self._parse_update,
            'D': self._parse_delete,
            'T': self._parse_truncate,
        }

        parser = parsers.get(msg_type)
        if parser:
            return parser(payload)

        return {"type": "unknown", "msg_type": msg_type}

    def _read_string(self, data: bytes, offset: int) -> tuple[str, int]:
        """Read a null-terminated string from data."""
        end = data.index(b'\x00', offset)
        return data[offset:end].decode('utf-8'), end + 1

    def _read_int32(self, data: bytes, offset: int) -> tuple[int, int]:
        """Read a 32-bit big-endian integer."""
        return struct.unpack('>i', data[offset:offset+4])[0], offset + 4

    def _read_int64(self, data: bytes, offset: int) -> tuple[int, int]:
        """Read a 64-bit big-endian integer."""
        return struct.unpack('>q', data[offset:offset+8])[0], offset + 8

    def _read_int16(self, data: bytes, offset: int) -> tuple[int, int]:
        """Read a 16-bit big-endian integer."""
        return struct.unpack('>h', data[offset:offset+2])[0], offset + 2

    def _parse_begin(self, data: bytes) -> dict:
        """Parse BEGIN message."""
        lsn, offset = self._read_int64(data, 0)
        timestamp, offset = self._read_int64(data, offset)
        xid, _ = self._read_int32(data, offset)

        return {
            "type": "begin",
            "lsn": lsn,
            "timestamp": self._pg_timestamp_to_datetime(timestamp),
            "xid": xid,
        }

    def _parse_commit(self, data: bytes) -> dict:
        """Parse COMMIT message."""
        flags = data[0]
        offset = 1
        commit_lsn, offset = self._read_int64(data, offset)
        end_lsn, offset = self._read_int64(data, offset)
        timestamp, _ = self._read_int64(data, offset)

        return {
            "type": "commit",
            "flags": flags,
            "commit_lsn": commit_lsn,
            "end_lsn": end_lsn,
            "timestamp": self._pg_timestamp_to_datetime(timestamp),
        }

    def _parse_relation(self, data: bytes) -> dict:
        """Parse RELATION message (table metadata)."""
        offset = 0
        rel_id, offset = self._read_int32(data, offset)
        namespace, offset = self._read_string(data, offset)
        relname, offset = self._read_string(data, offset)
        replica_identity = chr(data[offset])
        offset += 1
        num_columns, offset = self._read_int16(data, offset)

        columns = []
        for _ in range(num_columns):
            flags = data[offset]
            offset += 1
            col_name, offset = self._read_string(data, offset)
            type_id, offset = self._read_int32(data, offset)
            type_modifier, offset = self._read_int32(data, offset)
            columns.append({
                "name": col_name,
                "type_id": type_id,
                "flags": flags,
            })

        # Cache the relation for later use
        self.relations[rel_id] = {
            "namespace": namespace,
            "name": relname,
            "columns": columns,
        }

        return {
            "type": "relation",
            "id": rel_id,
            "namespace": namespace,
            "name": relname,
            "replica_identity": replica_identity,
            "columns": columns,
        }

    def _parse_tuple_data(self, data: bytes, offset: int, num_columns: int) -> tuple[list, int]:
        """Parse tuple data (column values)."""
        values = []
        for _ in range(num_columns):
            col_type = chr(data[offset])
            offset += 1

            if col_type == 'n':  # NULL
                values.append(None)
            elif col_type == 'u':  # Unchanged (for updates)
                values.append("<unchanged>")
            elif col_type == 't':  # Text value
                length, offset = self._read_int32(data, offset)
                value = data[offset:offset+length].decode('utf-8')
                offset += length
                values.append(value)
            else:
                values.append(f"<unknown:{col_type}>")

        return values, offset

    def _parse_insert(self, data: bytes) -> dict:
        """Parse INSERT message."""
        offset = 0
        rel_id, offset = self._read_int32(data, offset)

        # 'N' indicates new tuple follows
        new_tuple_flag = chr(data[offset])
        offset += 1

        relation = self.relations.get(rel_id, {})
        num_columns = len(relation.get("columns", []))

        values, _ = self._parse_tuple_data(data, offset, num_columns)

        # Map values to column names
        row = {}
        for i, col in enumerate(relation.get("columns", [])):
            if i < len(values):
                row[col["name"]] = values[i]

        return {
            "type": "insert",
            "relation_id": rel_id,
            "table": f"{relation.get('namespace', '')}.{relation.get('name', '')}",
            "new": row,
        }

    def _parse_update(self, data: bytes) -> dict:
        """Parse UPDATE message."""
        offset = 0
        rel_id, offset = self._read_int32(data, offset)

        relation = self.relations.get(rel_id, {})
        num_columns = len(relation.get("columns", []))

        old_row = None
        key_tuple = chr(data[offset])
        offset += 1

        # Check for old tuple data (K = key, O = old tuple)
        if key_tuple in ('K', 'O'):
            old_values, offset = self._parse_tuple_data(data, offset, num_columns)
            old_row = {}
            for i, col in enumerate(relation.get("columns", [])):
                if i < len(old_values):
                    old_row[col["name"]] = old_values[i]
            # Skip 'N' marker for new tuple
            offset += 1

        # New tuple values
        new_values, _ = self._parse_tuple_data(data, offset, num_columns)
        new_row = {}
        for i, col in enumerate(relation.get("columns", [])):
            if i < len(new_values):
                new_row[col["name"]] = new_values[i]

        return {
            "type": "update",
            "relation_id": rel_id,
            "table": f"{relation.get('namespace', '')}.{relation.get('name', '')}",
            "old": old_row,
            "new": new_row,
        }

    def _parse_delete(self, data: bytes) -> dict:
        """Parse DELETE message."""
        offset = 0
        rel_id, offset = self._read_int32(data, offset)

        relation = self.relations.get(rel_id, {})
        num_columns = len(relation.get("columns", []))

        # Skip key/old tuple indicator
        offset += 1

        values, _ = self._parse_tuple_data(data, offset, num_columns)

        row = {}
        for i, col in enumerate(relation.get("columns", [])):
            if i < len(values):
                row[col["name"]] = values[i]

        return {
            "type": "delete",
            "relation_id": rel_id,
            "table": f"{relation.get('namespace', '')}.{relation.get('name', '')}",
            "old": row,
        }

    def _parse_truncate(self, data: bytes) -> dict:
        """Parse TRUNCATE message."""
        offset = 0
        num_relations, offset = self._read_int32(data, offset)
        options = data[offset]
        offset += 1

        relation_ids = []
        for _ in range(num_relations):
            rel_id, offset = self._read_int32(data, offset)
            relation_ids.append(rel_id)

        tables = []
        for rel_id in relation_ids:
            relation = self.relations.get(rel_id, {})
            tables.append(f"{relation.get('namespace', '')}.{relation.get('name', '')}")

        return {
            "type": "truncate",
            "tables": tables,
            "cascade": bool(options & 1),
            "restart_identity": bool(options & 2),
        }

    def _pg_timestamp_to_datetime(self, pg_timestamp: int) -> datetime:
        """Convert PostgreSQL timestamp to Python datetime."""
        # PostgreSQL epoch is 2000-01-01, Unix epoch is 1970-01-01
        pg_epoch = datetime(2000, 1, 1, tzinfo=timezone.utc)
        return pg_epoch.timestamp() + (pg_timestamp / 1_000_000)


class StreamConsumer:
    """
    PostgreSQL logical replication stream consumer.

    Connects to PostgreSQL and consumes changes in real-time using
    the logical replication protocol.
    """

    def __init__(
        self,
        slot_name: str = REPLICATION_SLOT_NAME,
        publication_name: str = PUBLICATION_NAME,
        message_handler: Optional[Callable[[dict], None]] = None,
    ):
        self.slot_name = slot_name
        self.publication_name = publication_name
        self.message_handler = message_handler or self._default_handler
        self.parser = PgOutputMessageParser()
        self.conn = None
        self.cur = None
        self._running = False

    def _default_handler(self, message: dict) -> None:
        """Default message handler - prints to stdout."""
        timestamp = datetime.now().isoformat()
        print(f"[{timestamp}] {message}")

    def connect(self) -> None:
        """Establish replication connection."""
        self.conn = psycopg2.connect(
            **DB_CONFIG,
            connection_factory=LogicalReplicationConnection
        )
        self.cur = self.conn.cursor()
        print(f"Connected to PostgreSQL (replication mode)")

    def start_streaming(self) -> None:
        """Start consuming the replication stream."""
        if not self.conn:
            self.connect()

        print(f"Starting stream from slot '{self.slot_name}'...")
        print(f"Publication: '{self.publication_name}'")
        print("-" * 50)
        print("Waiting for changes... (Ctrl+C to stop)")
        print()

        # Start replication with pgoutput plugin
        self.cur.start_replication(
            slot_name=self.slot_name,
            decode=False,  # We'll decode manually
            options={
                'proto_version': '1',
                'publication_names': self.publication_name,
            }
        )

        self._running = True

        try:
            self.cur.consume_stream(self._process_message)
        except KeyboardInterrupt:
            print("\nStopping stream consumer...")
        finally:
            self._running = False

    def _process_message(self, msg) -> None:
        """Process a replication message."""
        # Parse the pgoutput message
        parsed = self.parser.parse(msg.payload)

        if parsed:
            # Call the message handler
            self.message_handler(parsed)

        # Send feedback to PostgreSQL
        msg.cursor.send_feedback(flush_lsn=msg.data_start)

    def stop(self) -> None:
        """Stop the consumer gracefully."""
        self._running = False
        if self.cur:
            self.cur.close()
        if self.conn:
            self.conn.close()
        print("Stream consumer stopped.")


def example_handler(message: dict) -> None:
    """
    Example message handler that filters and formats messages.

    You can customize this to:
    - Send to a message queue (Kafka, RabbitMQ, etc.)
    - Write to a file
    - Trigger webhooks
    - Update a cache
    - etc.
    """
    msg_type = message.get("type")

    # Only process data changes (not metadata)
    if msg_type in ("insert", "update", "delete"):
        print(f"{'=' * 50}")
        print(f"Operation: {msg_type.upper()}")
        print(f"Table: {message.get('table')}")

        if msg_type == "insert":
            print(f"New row: {message.get('new')}")
        elif msg_type == "update":
            print(f"Old values: {message.get('old')}")
            print(f"New values: {message.get('new')}")
        elif msg_type == "delete":
            print(f"Deleted row: {message.get('old')}")

        print()

    elif msg_type == "begin":
        print(f"--- Transaction started (xid: {message.get('xid')}) ---")

    elif msg_type == "commit":
        print(f"--- Transaction committed ---\n")


def main():
    print("=" * 50)
    print("PostgreSQL Streaming POC - Stream Consumer")
    print("=" * 50)
    print()

    consumer = StreamConsumer(message_handler=example_handler)

    # Handle Ctrl+C gracefully
    def signal_handler(sig, frame):
        print("\nReceived interrupt signal...")
        consumer.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        consumer.connect()
        consumer.start_streaming()
    except psycopg2.Error as e:
        print(f"Database error: {e}")
        print("\nMake sure you have run setup_db.py first!")
        sys.exit(1)


if __name__ == "__main__":
    main()
