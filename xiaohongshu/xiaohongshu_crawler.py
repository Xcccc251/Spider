import sys
import os

# 获取当前文件所在目录的父目录（即项目根目录）
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.append(project_root)
import requests
import yaml
from common.start import get_random_proxy, logger
from xiaohongshu.xhs_utils.xhs_util import generate_request_params, generate_x_b3_traceid
# def get_user_info():


with open(f"./xiaohongshu/xiaohongshu_config.yaml", "r", encoding="utf-8") as f:
    config_xiaohongshu = yaml.safe_load(f)


def search_top100_nodes(keyword):
    retries = 0 
    page = 1
    while retries < 3:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            url = "https://edith.xiaohongshu.com/api/sns/web/v1/search/notes"
            api = "/api/sns/web/v1/search/notes"

            data = {
                "keyword": keyword,
                "page": page,
                "page_size": 20,
                "search_id": generate_x_b3_traceid(21),
                "sort": "popularity_descending",
                "note_type": 0,
                "ext_flags": [],
                "image_formats": [
                    "jpg",
                    "webp",
                    "avif"
                ]
            }
            cookies_str = config_xiaohongshu['COOKIES']
            headers, cookies, data = generate_request_params(cookies_str, api, data)
            response = requests.post(url,headers=headers,data=data.encode('utf-8'),cookies=cookies,proxies=proxies)
            print(response.json())
        except Exception as e:
            print(e)
            retries += 1

if __name__ == "__main__":
    search_top100_nodes("英雄联盟")