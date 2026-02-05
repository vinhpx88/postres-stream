"""
Database setup script for PostgreSQL logical replication streaming.

This script:
1. Creates a sample table for demonstration
2. Creates a publication for logical replication
3. Creates a replication slot

Prerequisites:
- PostgreSQL must be configured with wal_level = logical
- User must have REPLICATION privilege
"""

import os
import psycopg2
from psycopg2 import sql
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


def check_wal_level(conn):
    """Check if PostgreSQL is configured for logical replication."""
    with conn.cursor() as cur:
        cur.execute("SHOW wal_level;")
        wal_level = cur.fetchone()[0]
        if wal_level != "logical":
            print(f"WARNING: wal_level is '{wal_level}', should be 'logical'")
            print("Add 'wal_level = logical' to postgresql.conf and restart PostgreSQL")
            return False
        print(f"✓ wal_level is correctly set to '{wal_level}'")
        return True


def create_sample_table(conn):
    """Create a sample table for demonstration."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS events (
                id SERIAL PRIMARY KEY,
                event_type VARCHAR(50) NOT NULL,
                payload JSONB,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        conn.commit()
        print("✓ Sample table 'events' created (or already exists)")


def create_publication(conn):
    """Create a publication for the events table."""
    with conn.cursor() as cur:
        # Check if publication exists
        cur.execute(
            "SELECT 1 FROM pg_publication WHERE pubname = %s;",
            (PUBLICATION_NAME,)
        )
        if cur.fetchone():
            print(f"✓ Publication '{PUBLICATION_NAME}' already exists")
            return

        # Create publication for the events table
        cur.execute(
            sql.SQL("CREATE PUBLICATION {} FOR TABLE events;").format(
                sql.Identifier(PUBLICATION_NAME)
            )
        )
        conn.commit()
        print(f"✓ Publication '{PUBLICATION_NAME}' created")


def create_replication_slot(conn):
    """Create a logical replication slot."""
    with conn.cursor() as cur:
        # Check if slot exists
        cur.execute(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name = %s;",
            (REPLICATION_SLOT_NAME,)
        )
        if cur.fetchone():
            print(f"✓ Replication slot '{REPLICATION_SLOT_NAME}' already exists")
            return

        # Create replication slot with pgoutput plugin
        cur.execute(
            "SELECT pg_create_logical_replication_slot(%s, 'pgoutput');",
            (REPLICATION_SLOT_NAME,)
        )
        conn.commit()
        print(f"✓ Replication slot '{REPLICATION_SLOT_NAME}' created")


def drop_replication_slot(conn):
    """Drop the replication slot (useful for cleanup)."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT pg_drop_replication_slot(%s);",
            (REPLICATION_SLOT_NAME,)
        )
        conn.commit()
        print(f"✓ Replication slot '{REPLICATION_SLOT_NAME}' dropped")


def main():
    print("=" * 50)
    print("PostgreSQL Streaming POC - Database Setup")
    print("=" * 50)
    print()

    try:
        conn = psycopg2.connect(**DB_CONFIG)
        print(f"✓ Connected to PostgreSQL at {DB_CONFIG['host']}:{DB_CONFIG['port']}")
        print()

        # Check prerequisites
        if not check_wal_level(conn):
            print("\nSetup incomplete. Please configure wal_level and restart PostgreSQL.")
            return

        print()

        # Setup database objects
        create_sample_table(conn)
        create_publication(conn)
        create_replication_slot(conn)

        print()
        print("=" * 50)
        print("Setup complete! You can now run:")
        print("  - stream_consumer.py to start consuming changes")
        print("  - producer.py to insert sample data")
        print("=" * 50)

    except psycopg2.Error as e:
        print(f"Database error: {e}")
        raise
    finally:
        if conn:
            conn.close()


if __name__ == "__main__":
    main()
