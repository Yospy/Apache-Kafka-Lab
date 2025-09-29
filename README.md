Kafka Hands-on Mini Lab

Overview
- Goal: Learn Kafka fundamentals with a tiny, end-to-end setup.
- Stack: One Kafka broker (KRaft mode) + Kafka UI via Docker; Python producer, consumer, and a simple stream processor.
- Topics: my-events (3 partitions), my-aggregates (3 partitions).

Prerequisites
- Docker Desktop (or Docker Engine) running.
- Python 3.10+.
- Open ports: 8080 (Kafka UI), 29092 (Kafka broker for host clients).

Quick Start
1) Start infrastructure
   - docker compose up -d
   - Open Kafka UI: http://localhost:8080 (cluster name: local). You’ll use this to browse topics, partitions, messages, consumer groups, and lag.

2) Create topics (3 partitions each)
   - Option A: Use UI → Topics → Create: my-events (3 partitions), my-aggregates (3 partitions).
   - Option B: Use script:
     - bash scripts/create_topics.sh

3) Install Python deps
   - python3 -m venv .venv && source .venv/bin/activate
   - pip install -r requirements.txt

4) Produce sample events (keyed by user_id)
   - python app/python/producer.py --bootstrap localhost:29092 --topic my-events --rate 5 --max-users 20
   - What happens: emits JSON like {"event_type":"page_view","user_id":"user-7","ts":...,"page":"/home"}.
   - Why keys: user_id is the key → all events for that user go to the same partition → per-user order preserved.

5) Consume with manual commits
   - Terminal A: python app/python/consumer.py --group lab-consumers --commit-every 10 --from-beginning
   - Watch it print: topic[partition]@offset key=... value=...
   - It commits every 10 messages (or after 5s if idle). Stop and restart → resumes from the last commit.

6) Scale consumers (group behavior)
   - Terminal B: python app/python/consumer.py --group lab-consumers
   - Kafka rebalances: each partition is consumed by exactly one group member. Check Kafka UI → Consumer Groups: see assignments and lag.
   - Kill one instance → observe reassignment and continued processing on the other.

7) Stream processing (stateful counts per user)
   - python app/python/stream_processor.py --input-topic my-events --output-topic my-aggregates --group lab-processor
   - Reads my-events, keeps in-memory counts per user_id (total/page_view/add_to_cart/purchase), writes updates to my-aggregates (key=user_id).
   - In Kafka UI → Topics → my-aggregates → Messages: see per-user counts update over time.

How To Interpret What You See
- Partitions & keys
  - A topic is split into partitions (independent append-only logs). Kafka guarantees ordering within a partition.
  - A message key (user_id) deterministically routes events to one partition → per-user ordering is maintained.
- Consumer groups
  - All consumers in the same group share the work: each partition is assigned to exactly one member. Adding/removing members triggers rebalances.
  - UI shows assignments and lag (how far a group is behind the head of the log).
- Offsets & commits
  - The consumer tracks offsets per partition. With manual commit, you control the “processed” position.
  - Stop before a commit → on restart, it replays from last commit (at-least-once). Stop after commit → resumes after the last processed offset.
- Stream processing
  - Pattern: Read → transform/aggregate → write to a new topic.
  - Our processor keeps per-user counts in memory and publishes updated aggregates keyed by user_id.

Optional Experiments
- Replay from start: run consumer with --from-beginning and clear committed offsets (use a new group id or delete group via UI) to rebuild state.
- Log compaction demo: create a compacted topic (e.g., user-profiles) and send upserts/tombstones to watch compaction behavior.
- Failure/duplicates: crash the processor before commit to see at-least-once semantics; ensure your aggregation logic is safe for replays.

CLI Helper (inside container)
- Quick peek at a topic:
  - scripts/console_consumer.sh my-events --from-beginning

Troubleshooting
- UI can’t connect: ensure Kafka is healthy in docker compose ps and refresh the UI.
- Python can’t connect: verify bootstrap localhost:29092 matches docker-compose advertised listeners.
- No messages: confirm topics exist and producer is running; check UI → Topics → my-events → Messages.

# Apache-Kafka-Lab
