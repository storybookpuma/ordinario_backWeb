import logging

try:
    import redis
    from rq import Queue
    from rq.job import Job
except ImportError:  # pragma: no cover - optional production dependency
    redis = None
    Queue = None
    Job = None

logger = logging.getLogger(__name__)


def create_redis_connection(redis_url):
    if not redis_url or redis is None:
        return None
    try:
        connection = redis.Redis.from_url(redis_url, socket_timeout=2, socket_connect_timeout=2)
        connection.ping()
        return connection
    except Exception:
        logger.exception("Redis job connection unavailable")
        return None


def create_queue(redis_url, name="default"):
    connection = create_redis_connection(redis_url)
    if not connection or Queue is None:
        return None
    return Queue(name, connection=connection)


def fetch_job(redis_url, job_id):
    connection = create_redis_connection(redis_url)
    if not connection or Job is None:
        return None
    try:
        return Job.fetch(job_id, connection=connection)
    except Exception:
        return None
