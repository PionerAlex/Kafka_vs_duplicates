from kafka import KafkaConsumer
from clickhouse_driver import Client
import json

consumer = KafkaConsumer(
    'user_events',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='clickhouse_group',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

clickhouse = Client(
    host='localhost',
    port=9000,
    user='user',
    password='pass'
)

clickhouse.execute("DROP TABLE IF EXISTS user_logins_mirror")
clickhouse.execute("""
    CREATE TABLE IF NOT EXISTS user_logins_mirror (
        id UInt32,
        user_id UInt32,
        event_type String
    ) ENGINE = MergeTree()
    ORDER BY id
""")

print("Kafka Consumer запущен")

saved = set()

for message in consumer:
    event = message.value
    key = (event['user_id'], event['event_type'])

    if key in saved:
        print(f"ДУБЛИКАТ: user={event['user_id']}, type={event['event_type']}, id={event['id']} - НЕ СОХРАНЕН")
    else:
        clickhouse.execute(
            "INSERT INTO user_logins_mirror (id, user_id, event_type) VALUES",
            [(event['id'], event['user_id'], event['event_type'])]
        )
        saved.add(key)
        print(f"СОХРАНЕН: user={event['user_id']}, type={event['event_type']}, id={event['id']}")
