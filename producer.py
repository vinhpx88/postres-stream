"""
Sample data producer for PostgreSQL streaming POC.

This script simulates a producer that inserts, updates, and deletes
data in the events table. Use this in a separate terminal while
running stream_consumer.py to see real-time CDC in action.
"""

import os
import time
import json
import random
from datetime import datetime

import psycopg2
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

# Sample event types
EVENT_TYPES = [
    "user.created",
    "user.updated",
    "user.deleted",
    "order.placed",
    "order.shipped",
    "order.delivered",
    "payment.received",
    "payment.refunded",
]


def insert_event(conn) -> int:
    """Insert a random event and return its ID."""
    event_type = random.choice(EVENT_TYPES)
    payload = {
        "timestamp": datetime.now().isoformat(),
        "source": "producer.py",
        "data": {
            "user_id": random.randint(1, 1000),
            "amount": round(random.uniform(10, 500), 2),
        }
    }

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO events (event_type, payload)
            VALUES (%s, %s)
            RETURNING id;
            """,
            (event_type, json.dumps(payload))
        )
        event_id = cur.fetchone()[0]
        conn.commit()

    print(f"  ✓ Inserted event {event_id}: {event_type}")
    return event_id


def update_event(conn, event_id: int) -> None:
    """Update an existing event."""
    new_payload = {
        "timestamp": datetime.now().isoformat(),
        "source": "producer.py",
        "updated": True,
        "data": {
            "user_id": random.randint(1, 1000),
            "amount": round(random.uniform(10, 500), 2),
        }
    }

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE events
            SET payload = %s, event_type = %s
            WHERE id = %s;
            """,
            (json.dumps(new_payload), "event.updated", event_id)
        )
        conn.commit()

    print(f"  ✓ Updated event {event_id}")


def delete_event(conn, event_id: int) -> None:
    """Delete an event."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM events WHERE id = %s;", (event_id,))
        conn.commit()

    print(f"  ✓ Deleted event {event_id}")


def run_demo_sequence(conn) -> None:
    """Run a demonstration sequence of operations."""
    print("\n--- Demo: Full CRUD sequence ---")

    # Insert
    print("\n1. Inserting a new event...")
    event_id = insert_event(conn)
    time.sleep(1)

    # Update
    print(f"\n2. Updating event {event_id}...")
    update_event(conn, event_id)
    time.sleep(1)

    # Delete
    print(f"\n3. Deleting event {event_id}...")
    delete_event(conn, event_id)

    print("\n--- Demo sequence complete ---")


def run_batch_inserts(conn, count: int = 5) -> list:
    """Insert multiple events in a batch."""
    print(f"\n--- Inserting {count} events ---")
    ids = []
    for i in range(count):
        event_id = insert_event(conn)
        ids.append(event_id)
        time.sleep(0.5)
    return ids


def run_continuous_mode(conn, interval: float = 2.0) -> None:
    """Continuously generate random operations."""
    print(f"\nContinuous mode: generating events every {interval}s")
    print("Press Ctrl+C to stop\n")

    event_ids = []

    try:
        while True:
            # Randomly choose an operation
            if not event_ids or random.random() < 0.6:
                # 60% chance to insert (or always if no events)
                event_id = insert_event(conn)
                event_ids.append(event_id)
            elif random.random() < 0.5:
                # 20% chance to update
                event_id = random.choice(event_ids)
                update_event(conn, event_id)
            else:
                # 20% chance to delete
                event_id = random.choice(event_ids)
                delete_event(conn, event_id)
                event_ids.remove(event_id)

            time.sleep(interval)

    except KeyboardInterrupt:
        print("\nStopping continuous mode...")


def print_menu() -> str:
    """Print menu and get user choice."""
    print("\n" + "=" * 50)
    print("PostgreSQL Streaming POC - Data Producer")
    print("=" * 50)
    print("\nChoose an option:")
    print("  1. Run demo sequence (insert, update, delete)")
    print("  2. Insert batch of events")
    print("  3. Continuous mode (random operations)")
    print("  4. Single insert")
    print("  5. Exit")
    print()

    return input("Enter choice (1-5): ").strip()


def main():
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        print(f"✓ Connected to PostgreSQL at {DB_CONFIG['host']}:{DB_CONFIG['port']}")
    except psycopg2.Error as e:
        print(f"Failed to connect: {e}")
        print("\nMake sure PostgreSQL is running and credentials are correct.")
        return

    try:
        while True:
            choice = print_menu()

            if choice == "1":
                run_demo_sequence(conn)
            elif choice == "2":
                count = input("How many events? (default: 5): ").strip()
                count = int(count) if count.isdigit() else 5
                run_batch_inserts(conn, count)
            elif choice == "3":
                interval = input("Interval in seconds? (default: 2): ").strip()
                try:
                    interval = float(interval) if interval else 2.0
                except ValueError:
                    interval = 2.0
                run_continuous_mode(conn, interval)
            elif choice == "4":
                insert_event(conn)
            elif choice == "5":
                print("Goodbye!")
                break
            else:
                print("Invalid choice. Please enter 1-5.")

    except KeyboardInterrupt:
        print("\nExiting...")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
