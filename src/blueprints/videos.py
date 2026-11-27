import logging
import os

import requests
from flask import Blueprint, current_app, jsonify
from flask_jwt_extended import jwt_required

from ..utils.api import rate_limit

bp = Blueprint("videos", __name__)
logger = logging.getLogger(__name__)


@bp.route('/videos', methods=['GET'])
@jwt_required()
@rate_limit(60)
def get_videos():
    cache_key = "videos:music"
    cached = current_app.extensions["cache"].get(cache_key)
    if cached is not None:
        return jsonify({"videos": cached}), 200

    api_key = os.getenv("YOUTUBE_API_KEY")
    if not api_key:
        return jsonify({"videos": []}), 200

    youtube_url = "https://www.googleapis.com/youtube/v3/search"
    params = {
        "part": "snippet",
        "q": "music",
        "type": "video",
        "videoCategoryId": "10",
        "regionCode": "US",
        "maxResults": 10,
        "key": api_key
    }

    try:
        response = requests.get(youtube_url, params=params, timeout=15)
        response.raise_for_status()

        videos = response.json().get("items", [])
        formatted_videos = []
        for video in videos:
            snippet = video.get("snippet") or {}
            video_id = (video.get("id") or {}).get("videoId")
            if not video_id:
                continue
            thumbnails = snippet.get("thumbnails") or {}
            thumbnail = (thumbnails.get("high") or thumbnails.get("medium") or thumbnails.get("default") or {}).get("url")
            formatted_videos.append({
                "title": snippet.get("title"),
                "artist": snippet.get("channelTitle"),
                "channel": snippet.get("channelTitle"),
                "thumbnail": thumbnail,
                "image": thumbnail,
                "videoId": video_id,
                "url": f"https://www.youtube.com/watch?v={video_id}",
                "source": "youtube",
            })
        current_app.extensions["cache"].set(cache_key, formatted_videos, ttl=600)
        return jsonify({"videos": formatted_videos}), 200

    except requests.exceptions.HTTPError as errh:
        logger.error("HTTP Error al obtener videos: %s", errh)
        logger.error("YouTube response content: %s", response.text)
        return jsonify({"error": "Error al obtener los videos", "details": response.text}), response.status_code
    except requests.exceptions.RequestException as err:
        logger.error("Error al obtener videos: %s", err)
        return jsonify({"error": "Error al obtener los videos"}), 500
