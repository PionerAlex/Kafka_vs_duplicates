import psycopg2
from kafka import KafkaProducer
import json
import time
import random

PG_CONN = psycopg2.connect(
    host="localhost",
    database="db_PG",
    user="user",
    password="pass"
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC = "user_events"
EVENT_TYPES = ['login', 'logout', 'purchase', 'registration', 'view_page', 'click_button']

last_user = None
last_event_type = None


print("Kafka Producer запущен")


while True:
    try:
        
        if last_user and last_event_type and random.random() < 0.7:
            
            user_id = last_user
            event_type = last_event_type
            print(f"ДУБЛИКАТ: user_id={user_id}, event_type={event_type}")
        else:
            
            user_id = random.randint(1, 20)
            event_type = random.choice(EVENT_TYPES)
            print(f"НОВОЕ: user_id={user_id}, event_type={event_type}")
            
            last_user = user_id
            last_event_type = event_type

        
        with PG_CONN.cursor() as cur:
            cur.execute("""
                INSERT INTO user_logins (user_id, event_type, sent_to_kafka)
                VALUES (%s, %s, FALSE)
            """, (user_id, event_type))
            PG_CONN.commit()


        
        with PG_CONN.cursor() as cur:
            cur.execute("""
                SELECT id, user_id, event_type
                FROM user_logins
                WHERE sent_to_kafka = FALSE
            """)

            rows = cur.fetchall()

            if rows:
                for row in rows:
                    event = {
                        "id": row[0],
                        "user_id": row[1],
                        "event_type": row[2]
                    }
                    producer.send(TOPIC, value=event)

                producer.flush()

                ids = [row[0] for row in rows]
                cur.execute(
                    "UPDATE user_logins SET sent_to_kafka = TRUE WHERE id = ANY(%s)",
                    (ids,)
                )
                PG_CONN.commit()

                print(f"Отправлено {len(rows)} событий в Kafka")

        
        time.sleep(2)

    except KeyboardInterrupt:
        print("\nProducer остановлен")
        break
    except Exception as e:
        print(f"Ошибка: {e}")
        PG_CONN.rollback()
        time.sleep(5)
