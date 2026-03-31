"""
Generates streaming events for the windowed analytics lab.
Run this in Terminal 1 while running analytics in Terminal 2.
"""
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Producer
import json
import time
import random
import uuid
from datetime import datetime

# --- Create topics ---
admin = AdminClient({'bootstrap.servers': 'localhost:9092'})
DAY_MS = 24 * 60 * 60 * 1000

topics = [
    NewTopic('streaming.user.interactions', num_partitions=6,
             replication_factor=1,
             config={'retention.ms': str(30 * DAY_MS)}),
    NewTopic('streaming.user.dead-letter', num_partitions=1,
             replication_factor=1,
             config={'retention.ms': str(30 * DAY_MS)}),
]
futures = admin.create_topics(topics)
for topic, future in futures.items():
    try:
        future.result()
        print(f'Created topic: {topic}')
    except Exception as e:
        print(f'Topic {topic}: {e}')

# --- Generate events ---
producer = Producer({'bootstrap.servers': 'localhost:9092', 'acks': 'all'})

USERS = [f'user-{str(i).zfill(4)}' for i in range(1, 51)]
ACTIONS = ['play', 'pause', 'complete', 'skip', 'like', 'share']
SHOWS = ['show-alpha', 'show-beta', 'show-gamma', 'show-delta', 'show-epsilon']
EPISODES = {show: [f'{show}-ep-{i}' for i in range(1, 13)] for show in SHOWS}
DEVICES = ['web', 'mobile-ios', 'mobile-android', 'smart-tv', 'tablet']
COUNTRIES = ['US', 'GB', 'DE', 'FR', 'JP', 'BR', 'IN', 'CA', 'AU', 'MX']

delivered = 0
def on_delivery(err, msg):
    global delivered
    if not err:
        delivered += 1

print('\nGenerating events... (will run for 10 minutes)')
print('Start your analytics scripts in another terminal.\n')

start = time.time()
seq = 0
DURATION = 600  # 10 minutes

while time.time() - start < DURATION:
    batch_start = time.time()

    for _ in range(30):  # 30 events/second
        user = random.choice(USERS)
        show = random.choice(SHOWS)

        event = {
            'event_id': str(uuid.uuid4()),
            'user_id': user,
            'action': random.choices(ACTIONS, weights=[40, 15, 20, 10, 10, 5])[0],
            'content_id': random.choice(EPISODES[show]),
            'show_id': show,
            'device': random.choice(DEVICES),
            'country': random.choice(COUNTRIES),
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'duration_seconds': random.randint(0, 3600) if random.random() > 0.3 else 0,
            'session_id': f'session-{user}-{random.randint(1, 5)}',
        }

        producer.produce(
            'streaming.user.interactions',
            key=user,
            value=json.dumps(event),
            callback=on_delivery,
        )
        seq += 1
        producer.poll(0)

    elapsed = time.time() - batch_start
    if elapsed < 1.0:
        time.sleep(1.0 - elapsed)

    elapsed_total = int(time.time() - start)
    if elapsed_total % 10 == 0 and seq % 30 == 0:
        print(f'  [{elapsed_total}s] Generated: {seq}, Delivered: {delivered}')

producer.flush()
print(f'\nDone! Generated {seq} events.')