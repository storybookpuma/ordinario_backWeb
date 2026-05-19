web: gunicorn src.app:app --bind 0.0.0.0:$PORT
worker: rq worker --url $REDIS_URL spotify
