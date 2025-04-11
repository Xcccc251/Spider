import json

import redis
import yaml

CONFIG_FILE = "config.yaml"
def load_config():
    """
    从YAML配置文件加载配置

    Returns:
        dict: 配置字典
    """
    try:
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
        return config
    except Exception as e:
        import sys
        sys.exit(1)

config = load_config()

redis_client = redis.Redis(
    host=config["redis"]["host"],
    port=config["redis"]["port"],
    password=config["redis"]["password"],
    db=config["redis"]["db"],
    decode_responses=True,
)

def get_redis():
    return redis_client

def set_proxies(proxies):
    for proxy in proxies:
        redis_client.sadd('bilibili_scrawler:proxies', json.dumps(proxy))
    redis_client.expire('bilibili_scrawler:proxies', 270)

def get_proxies():
    proxies = []
    for item in redis_client.smembers('bilibili_scrawler:proxies'):
        proxies.append(json.loads(item))
    return proxies