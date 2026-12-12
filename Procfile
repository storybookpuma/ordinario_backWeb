web: gunicorn src.app:app --bind 0.0.0.0:$PORT
worker: rq worker --with-scheduler --url $REDIS_URL account-mail spotify
imports: rq worker --with-scheduler --url $REDIS_URL spotify-imports
