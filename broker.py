import os

import dramatiq
from dramatiq.brokers.redis import RedisBroker
from dotenv import load_dotenv

load_dotenv()

redis_broker = RedisBroker(
    host=os.getenv("REDIS_HOST", "localhost"),
    port=int(os.getenv("REDIS_PORT", 6379)),
    db=int(os.getenv("REDIS_DB", 0)),
    password=os.getenv("REDIS_PASSWORD") or None,
)

dramatiq.set_broker(redis_broker)
