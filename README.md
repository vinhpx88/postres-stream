# PostgreSQL Streaming POC

A proof-of-concept demonstrating PostgreSQL logical replication streaming with Python. This project shows how to implement real-time Change Data Capture (CDC) using PostgreSQL's built-in logical replication feature.

## Overview

This POC demonstrates:
- **Logical Replication**: Using PostgreSQL's WAL (Write-Ahead Log) for streaming changes
- **pgoutput Protocol**: Parsing PostgreSQL's native replication output format
- **Real-time CDC**: Capturing INSERT, UPDATE, DELETE operations as they happen

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────────┐
│  Producer   │────▶│  PostgreSQL │────▶│  Stream Consumer│
│ (producer.py)     │   (WAL)     │     │ (stream_consumer)
└─────────────┘     └─────────────┘     └─────────────────┘
                           │
                    Logical Replication
                      (pgoutput)
```

## Prerequisites

### PostgreSQL Configuration

PostgreSQL must be configured for logical replication. Add/modify these settings in `postgresql.conf`:

```conf
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
```

After modifying, restart PostgreSQL:

```bash
# Linux
sudo systemctl restart postgresql

# macOS (Homebrew)
brew services restart postgresql

# Docker
docker restart <container_name>
```

### User Permissions

The PostgreSQL user needs replication privileges:

```sql
ALTER USER postgres WITH REPLICATION;
```

## Installation

1. Clone this repository:
```bash
git clone <repository-url>
cd postres-stream
```

2. Create a virtual environment and install dependencies:
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

3. Configure environment variables:
```bash
cp .env.example .env
# Edit .env with your PostgreSQL credentials
```

## Usage

### Step 1: Setup Database

Run the setup script to create the sample table, publication, and replication slot:

```bash
python setup_db.py
```

Expected output:
```
==================================================
PostgreSQL Streaming POC - Database Setup
==================================================

✓ Connected to PostgreSQL at localhost:5432
✓ wal_level is correctly set to 'logical'

✓ Sample table 'events' created (or already exists)
✓ Publication 'python_stream_pub' created
✓ Replication slot 'python_stream_slot' created

==================================================
Setup complete! You can now run:
  - stream_consumer.py to start consuming changes
  - producer.py to insert sample data
==================================================
```

### Step 2: Start the Stream Consumer

In one terminal, start the stream consumer:

```bash
python stream_consumer.py
```

The consumer will connect and wait for changes:
```
==================================================
PostgreSQL Streaming POC - Stream Consumer
==================================================

Connected to PostgreSQL (replication mode)
Starting stream from slot 'python_stream_slot'...
Publication: 'python_stream_pub'
--------------------------------------------------
Waiting for changes... (Ctrl+C to stop)
```

### Step 3: Generate Events

In another terminal, run the producer to generate events:

```bash
python producer.py
```

Choose from the menu:
- **Option 1**: Run a demo sequence (INSERT → UPDATE → DELETE)
- **Option 2**: Insert a batch of events
- **Option 3**: Continuous mode (random operations)
- **Option 4**: Single insert

### Step 4: Watch the Magic

As you produce events, the consumer will display them in real-time:

```
--- Transaction started (xid: 1234) ---
==================================================
Operation: INSERT
Table: public.events
New row: {'id': '1', 'event_type': 'user.created', 'payload': '{"timestamp": "2024-01-15T10:30:00", ...}', 'created_at': '2024-01-15 10:30:00'}

--- Transaction committed ---
```

## Project Structure

```
postres-stream/
├── requirements.txt       # Python dependencies
├── .env.example          # Environment variables template
├── setup_db.py           # Database setup script
├── stream_consumer.py    # CDC stream consumer
├── producer.py           # Sample data producer
└── README.md            # This file
```

## How It Works

### Logical Replication

PostgreSQL's logical replication works by:
1. Recording changes to the WAL (Write-Ahead Log)
2. Using a **replication slot** to track consumed positions
3. Using a **publication** to define which tables to replicate
4. Streaming changes using the **pgoutput** protocol

### pgoutput Protocol

The `pgoutput` plugin (built into PostgreSQL 10+) produces binary messages:
- `B` (Begin): Transaction start
- `R` (Relation): Table metadata
- `I` (Insert): New row data
- `U` (Update): Old and new row data
- `D` (Delete): Deleted row data
- `C` (Commit): Transaction end

### Stream Consumer

The consumer:
1. Connects using `LogicalReplicationConnection`
2. Starts streaming from the replication slot
3. Parses pgoutput messages
4. Calls a handler function for each change
5. Sends feedback to PostgreSQL to advance the slot

## Customization

### Custom Message Handler

Modify `stream_consumer.py` to process changes your way:

```python
def my_handler(message: dict) -> None:
    if message["type"] == "insert":
        # Send to Kafka
        kafka_producer.send("events", message)

        # Or trigger a webhook
        requests.post("https://api.example.com/webhook", json=message)

        # Or update a cache
        redis_client.set(f"event:{message['new']['id']}", json.dumps(message))

consumer = StreamConsumer(message_handler=my_handler)
```

## Cleanup

To remove the replication slot (e.g., for testing):

```sql
SELECT pg_drop_replication_slot('python_stream_slot');
```

To remove the publication:

```sql
DROP PUBLICATION python_stream_pub;
```

## Troubleshooting

### "replication slot already exists"
The slot was created previously. Either use it or drop it:
```sql
SELECT pg_drop_replication_slot('python_stream_slot');
```

### "wal_level is not set to logical"
Edit `postgresql.conf`, set `wal_level = logical`, and restart PostgreSQL.

### "permission denied for replication"
Grant replication privilege:
```sql
ALTER USER your_user WITH REPLICATION;
```

### Consumer not receiving changes
1. Ensure the table is in the publication
2. Check that the replication slot exists
3. Verify wal_level is set to logical

## Use Cases

This pattern is useful for:
- **Event Sourcing**: Capture all changes as events
- **Cache Invalidation**: Sync database changes to Redis/Memcached
- **Search Indexing**: Keep Elasticsearch in sync
- **Microservices**: Propagate changes across services
- **Audit Logging**: Track all data modifications
- **Real-time Analytics**: Stream data to analytics platforms

## License

MIT
