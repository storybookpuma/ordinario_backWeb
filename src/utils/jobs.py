import hashlib
import logging
import re

try:
    import redis
    from rq import Queue
    from rq.job import Job
    from rq import Retry
except ImportError:  # pragma: no cover - optional production dependency
    redis = None
    Queue = None
    Job = None
    Retry = None

logger = logging.getLogger(__name__)

SPOTIFY_SHORT_QUEUE = "spotify"
SPOTIFY_IMPORT_QUEUE = "spotify-imports"


def stable_job_id(namespace, subject):
    """Build a deterministic, RQ-safe id without putting arbitrary input in keys."""
    if not re.fullmatch(r"[a-z][a-z0-9-]*", namespace):
        raise ValueError("Invalid job ID namespace")
    digest = hashlib.sha256(str(subject).encode("utf-8")).hexdigest()
    return f"songbox-{namespace}-{digest}"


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


def enqueue_job(queue, job_func, *args, job_id=None, ttl=3600, result_ttl=3600, failure_ttl=86400, retry_intervals=None, **kwargs):
    if not queue:
        return None
    retry = Retry(max=len(retry_intervals or []), interval=retry_intervals) if Retry and retry_intervals else None
    return queue.enqueue(
        job_func,
        *args,
        job_id=job_id,
        ttl=ttl,
        result_ttl=result_ttl,
        failure_ttl=failure_ttl,
        retry=retry,
        **kwargs,
    )


def fetch_job(redis_url, job_id):
    connection = create_redis_connection(redis_url)
    if not connection or Job is None:
        return None
    try:
        return Job.fetch(job_id, connection=connection)
    except Exception:
        return None
