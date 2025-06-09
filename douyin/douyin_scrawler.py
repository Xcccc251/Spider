import json
import sys
import os

# 获取当前文件所在目录的父目录（即项目根目录）
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.append(project_root)

import re
import threading
import time
from concurrent.futures.thread import ThreadPoolExecutor
from datetime import datetime, timedelta
import requests
import yaml
from requests.exceptions import ProxyError, Timeout, SSLError

from common import feishu_api
from common.oss import OSSManager, get_token
from common.start import INSERT_TRINO_LOCK, get_random_proxy, douyin_logger, add_proxy_to_blacklist, config, THIS_UPDATE_TIME

from common.trino_client import  get_creators_by_dt_media, get_previous_day_update_creators_by_media, get_tags_by_id_and_media, insert_douyin_user_detail, insert_douyin_video_details, insert_success_log_by_media, update_tags_by_id_and_media
from douyin.utils import BogusManager

DEFAULT_PARAMS = {
    'device_platform': "webapp",
    'aid': '6383',
    'channel': 'channel_pc_web',
    "pc_client_type": 1,
    "version_code": "290100",
    "version_name": "29.1.0",
    "cookie_enabled": "true",
    "screen_width": 1920,
    "screen_height": 1080,
    "browser_language": "zh-CN",
    "browser_platform": "Win32",
    "browser_name": "Chrome",
    "browser_version":  "130.0.0.0",
    "browser_online": "true",
    "engine_name": "Blink",
    "engine_version": "130.0.0.0",
    "os_name": "Windows",
    "os_version": "10",
    "cpu_core_num": 12,
    "device_memory":  8,
    "platform": "PC",
    "downlink": "10",
    "effective_type": "4g",
    "from_user_page": "1",
    "locate_query": "false",
    "need_time_list": "1",
    "pc_libra_divert": "Windows",
    "publish_video_strategy_type": "2",
    "round_trip_time": "0",
    "show_live_replay_strategy": "1",
    "time_list_query": "0",
    "whale_cut_token": "",
    "update_version_code":  "170400",
}

with open(f"./douyin/douyin_config.yaml", "r", encoding="utf-8") as f:
    config_douyin = yaml.safe_load(f)


def get_douyin_headers():
    douyin_config = config_douyin["TokenManager"]["douyin"]
    kwargs = {
        "headers": {
            "Accept-Language": douyin_config["headers"]["Accept-Language"],
            "User-Agent": douyin_config["headers"]["User-Agent"],
            "Referer": douyin_config["headers"]["Referer"],
            "Cookie": douyin_config["headers"]["Cookie"],
        },
        "proxies": {"http://": douyin_config["proxies"]["http"], "https://": douyin_config["proxies"]["https"]},
    }
    return kwargs

def get_search_id(keyword):
    max_retries = 3
    retries = 0
    while retries < max_retries:
        proxy = get_random_proxy()
        douyin_logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            kwargs = get_douyin_headers()
            headers = kwargs["headers"]
            url = "https://www.douyin.com/aweme/v1/web/search/item/"
            params = {
                'aid': '6383',
                'channel': 'channel_pc_web',
                'search_channel': 'aweme_video_web',
                'enable_history': '1',
                'keyword': keyword,
                'search_source': 'normal_search',
                'query_correct_type': '1',
                'is_filter_search': '0',
                'from_group_id': '',
                'offset': 0,
                'count': 10,
                'need_filter_settings': '1',
                'list_type': 'multi',
                # 'search_id': '20250417110024B4284B3E2992B165E1E8',
                'update_version_code': '170400',
                'pc_client_type': '1',
                'version_code': '190600',
                'version_name': '19.6.0',
                'cookie_enabled': 'true',
                'screen_width': '1536',
                'screen_height': '864',
                'browser_language': 'zh-CN',
                'browser_platform': 'Win32',
                'browser_name': 'Edge',
                'browser_version': '124.0.0.0',
                'browser_online': 'true',
                'engine_name': 'Blink',
                'engine_version': '124.0.0.0',
                'os_name': 'Windows',
                'os_version': '10',
                'cpu_core_num': '8',
                'device_memory': '8',
                'platform': 'PC',
                'downlink': '10',
                'effective_type': '4g',
                'round_trip_time': '50',
                'webid': '7372443638851700278',
                'msToken': 'gPazFU7zvRy2fx5JYWnXaR3yCzwi2iXSbUJHiGGkyXoW8NIJ06cGTwyQsEzkVpmfr9uZfsNhhctq_k_byR87aMpd9yNkSI0diSAw6Nfm62H0PWjRKevlqjenVI7K7w==',
                'a_bogus': 'mXmZMdzgdDfiDDWX5VcLfY3q6WB3Y/R30CPYMD2f7dVrng39HMOH9exoM3zvDpRjLG/lIeujy4hbO3KprQVHMZwf9W0L/252sESkKl5Q5xSSs1X9eghgJ0hwmkt5SMx2RvB-rOXgqwlHFmym09oHmhK4bIOwu3GMEE==',
            }
            headers["Cookie"] = ""
            response = requests.get(url, headers=headers, params=params, proxies=proxies)
            # print(response.json())
            douyin_logger.info(f"Response status code: {response.status_code}")
            if response.json()["status_code"] == 2484:
                douyin_logger.error(f"status_code = {2484}")
            douyin_logger.info(f"获取search_id成功:{response.json().get('log_pb').get('impr_id')}")
            return response.json().get("log_pb").get("impr_id")
        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            douyin_logger.warning(f"Proxy connection failed ({type(e).__name__})")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1
            time.sleep(1)  # 失败后等待1秒再重试
        except Exception as e:
            douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            retries += 1
            


def get_play_count_by_aweme_id(aweme_id):
    max_retries = 3
    retries = 0
    while retries < max_retries:
        proxy = get_random_proxy()
        douyin_logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            kwargs = get_douyin_headers()
            headers = kwargs["headers"]
            url = "https://www-hj.douyin.com/aweme/v1/web/mix/aweme/"
            params = {
                'aid': '6383',
                'channel': 'channel_pc_web',
                'mix_id': '7481241263842854950',
                'cursor': '11',
                'count': '6',
                # 'search_id': '20250417110024B4284B3E2992B165E1E8',
                'update_version_code': '170400',
                'pc_client_type': '1',
                'version_code': '190600',
                'version_name': '19.6.0',
                'cookie_enabled': 'true',
                'screen_width': '1536',
                'screen_height': '864',
                'browser_language': 'zh-CN',
                'browser_platform': 'Win32',
                'browser_name': 'Edge',
                'browser_version': '124.0.0.0',
                'browser_online': 'true',
                'engine_name': 'Blink',
                'engine_version': '124.0.0.0',
                'os_name': 'Windows',
                'os_version': '10',
                'cpu_core_num': '8',
                'device_memory': '8',
                'platform': 'PC',
                'downlink': '10',
                'effective_type': '4g',
                'round_trip_time': '50',
                'webid': '7372443638851700278',
                'msToken': 'gPazFU7zvRy2fx5JYWnXaR3yCzwi2iXSbUJHiGGkyXoW8NIJ06cGTwyQsEzkVpmfr9uZfsNhhctq_k_byR87aMpd9yNkSI0diSAw6Nfm62H0PWjRKevlqjenVI7K7w==',
                'a_bogus': 'mXmZMdzgdDfiDDWX5VcLfY3q6WB3Y/R30CPYMD2f7dVrng39HMOH9exoM3zvDpRjLG/lIeujy4hbO3KprQVHMZwf9W0L/252sESkKl5Q5xSSs1X9eghgJ0hwmkt5SMx2RvB-rOXgqwlHFmym09oHmhK4bIOwu3GMEE==',
            }
            headers["Cookie"] = ""
            response = requests.get(url, headers=headers, params=params, proxies=proxies)
            print(response.json())
            douyin_logger.info(f"Response status code: {response.status_code}")
            if response.json()["status_code"] == 2484:
                douyin_logger.error(f"status_code = {2484}")
            douyin_logger.info(f"获取search_id成功:{response.json().get('log_pb').get('impr_id')}")
            return response.json().get("log_pb").get("impr_id")
        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            douyin_logger.warning(f"Proxy connection failed ({type(e).__name__})")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1
            time.sleep(1)  # 失败后等待1秒再重试
        except Exception as e:
            douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            retries += 1


def get_top100_posts_by_keyword_normal(keyword):
    post_list = []
    page = 0
    max_retries = 6
    number = 0
    p = 0
    has_more = True
    while len(post_list) < 100 and has_more:
        print(f"page:{page}")
        retries = 0
        while retries < max_retries:
            proxy = get_random_proxy()
            douyin_logger.info(f"Using proxy: {proxy}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                kwargs = get_douyin_headers()
                headers = kwargs["headers"]
                url = "https://www.douyin.com/aweme/v1/web/search/item/"
                params = {
                    'aid': '6383',
                    'channel': 'channel_pc_web',
                    'search_channel': 'aweme_video_web',
                    'enable_history': '1',
                    'keyword': keyword,
                    'search_source': 'normal_search',
                    'query_correct_type': '1',
                    'is_filter_search': '0',
                    'from_group_id': '',
                    'offset': 10 + page * 10,
                    'count': 10,
                    'need_filter_settings': '1',
                    'list_type': 'multi',
                    # 'search_id': search_id,
                    'update_version_code': '170400',
                    'pc_client_type': '1',
                    'version_code': '190600',
                    'version_name': '19.6.0',
                    'cookie_enabled': 'true',
                    'screen_width': '1536',
                    'screen_height': '864',
                    'browser_language': 'zh-CN',
                    'browser_platform': 'Win32',
                    'browser_name': 'Edge',
                    'browser_version': '124.0.0.0',
                    'browser_online': 'true',
                    'engine_name': 'Blink',
                    'engine_version': '124.0.0.0',
                    'os_name': 'Windows',
                    'os_version': '10',
                    'cpu_core_num': '8',
                    'device_memory': '8',
                    'platform': 'PC',
                    'downlink': '10',
                    'effective_type': '4g',
                    'round_trip_time': '50',
                    'webid': '7372443638851700278',
                    'msToken': 'gPazFU7zvRy2fx5JYWnXaR3yCzwi2iXSbUJHiGGkyXoW8NIJ06cGTwyQsEzkVpmfr9uZfsNhhctq_k_byR87aMpd9yNkSI0diSAw6Nfm62H0PWjRKevlqjenVI7K7w==',
                    'a_bogus': 'mXmZMdzgdDfiDDWX5VcLfY3q6WB3Y/R30CPYMD2f7dVrng39HMOH9exoM3zvDpRjLG/lIeujy4hbO3KprQVHMZwf9W0L/252sESkKl5Q5xSSs1X9eghgJ0hwmkt5SMx2RvB-rOXgqwlHFmym09oHmhK4bIOwu3GMEE==',
                }
                a_bogus = BogusManager.ab_model_2_endpoint(params, kwargs["headers"]["User-Agent"])
                params["a_bogus"] = a_bogus
                headers["Cookie"] = ""
                print("------------------------------------")
                print(f"offset:{params['offset']}")
                # print(f"search_id:{params['search_id']}")
                response = requests.get(url, headers=headers, params=params, proxies=proxies,timeout=4)
                print(response.json())
                douyin_logger.info(f"Response status code: {response.status_code}")
                if response.json()["has_more"] == 0 and number != 0:
                    has_more = False
                    douyin_logger.info("没有更多数据了，结束请求")
                    break
                if len(response.json()["data"]) == 0:
                    douyin_logger.info("Search id 失效，重新获取......")
                    # search_id = get_search_id(keyword)
                    retries += 1
                    continue
                for post in response.json()["data"]:
                    cur = {
                        "desc": post["aweme_info"]["desc"],
                        "aweme_type": post["aweme_info"]["aweme_type"],
                        "nickname": post["aweme_info"]["author"]["nickname"],
                        "sec_uid": post["aweme_info"]["author"]["sec_uid"],
                        "statistics": post["aweme_info"]["statistics"],
                    }
                    post_list.append(cur)
                number = 1
                print(len(post_list))
                print("------------------------------------")
                break
            except (ProxyError, ConnectionError, Timeout, SSLError) as e:
                douyin_logger.warning(f"Proxy connection failed ({type(e).__name__})")
                add_proxy_to_blacklist(proxy["ip"])
                retries += 1
                time.sleep(1)  # 失败后等待1秒再重试
            except Exception as e:
                douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
                retries += 1
                break
        p += 1
        page += 1
        if not has_more or p > 15:
            return post_list
    print(len(post_list))
    return post_list[:100]

def get_top100_posts_by_keyword(keyword):
    post_list = []
    page = 1
    max_retries = 6
    number = 0
    p = 0
    has_more = True
    search_id = get_search_id(keyword)
    while len(post_list) < 100 and has_more:
        print(f"page:{page}")
        retries = 0
        while retries < max_retries:
            proxy = get_random_proxy()
            douyin_logger.info(f"Using proxy: {proxy}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                kwargs = get_douyin_headers()
                headers = kwargs["headers"]
                url = "https://www.douyin.com/aweme/v1/web/search/item/"
                params = {
                    'aid': '6383',
                    'channel': 'channel_pc_web',
                    'search_channel': 'aweme_video_web',
                    'enable_history': '1',
                    'keyword': keyword,
                    'sort_type': '1',
                    'publish_time': '0',
                    'search_source': 'tab_search',
                    'query_correct_type': '1',
                    'is_filter_search': '1',
                    'from_group_id': '',
                    'offset': 0 + page * 10,
                    'count': 10,
                    'need_filter_settings': '1',
                    'list_type': 'multi',
                    'search_id': search_id,
                    'update_version_code': '170400',
                    'pc_client_type': '1',
                    'version_code': '190600',
                    'version_name': '19.6.0',
                    'cookie_enabled': 'true',
                    'screen_width': '1536',
                    'screen_height': '864',
                    'browser_language': 'zh-CN',
                    'browser_platform': 'Win32',
                    'browser_name': 'Edge',
                    'browser_version': '124.0.0.0',
                    'browser_online': 'true',
                    'engine_name': 'Blink',
                    'engine_version': '124.0.0.0',
                    'os_name': 'Windows',
                    'os_version': '10',
                    'cpu_core_num': '8',
                    'device_memory': '8',
                    'platform': 'PC',
                    'downlink': '10',
                    'effective_type': '4g',
                    'round_trip_time': '50',
                    'webid': '7372443638851700278',
                }
                a_bogus = BogusManager.ab_model_2_endpoint(params, kwargs["headers"]["User-Agent"])
                params["a_bogus"] = a_bogus
                headers["Cookie"] = ""
                print("------------------------------------")
                print(f"offset:{params['offset']}")
                print(f"search_id:{params['search_id']}")
                response = requests.get(url, headers=headers, params=params, proxies=proxies,timeout=4)
                # print(response.json())
                douyin_logger.info(f"Response status code: {response.status_code}")
                if response.json()["has_more"] == 0 and number != 0:
                    has_more = False
                    douyin_logger.info("没有更多数据了，结束请求")
                    break
                if len(response.json()["data"]) == 0:
                    douyin_logger.info("Search id 失效，重新获取......")
                    search_id = get_search_id(keyword)
                    retries += 1
                    continue
                for post in response.json()["data"]:
                    cur = {
                        "desc": post["aweme_info"]["desc"],
                        "aweme_type": post["aweme_info"]["aweme_type"],
                        "nickname": post["aweme_info"]["author"]["nickname"],
                        "sec_uid": post["aweme_info"]["author"]["sec_uid"],
                        "statistics": post["aweme_info"]["statistics"],
                    }
                    post_list.append(cur)
                number = 1
                search_id = response.json().get("log_pb").get("impr_id")
                print(len(post_list))
                print("------------------------------------")
                break
            except (ProxyError, ConnectionError, Timeout, SSLError) as e:
                douyin_logger.warning(f"Proxy connection failed ({type(e).__name__})")
                add_proxy_to_blacklist(proxy["ip"])
                retries += 1
                time.sleep(1)  # 失败后等待1秒再重试
            except Exception as e:
                douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
                retries += 1

        p += 1
        page += 1
        if not has_more or p > 15:
            return post_list
    print(len(post_list))
    return post_list[:100]


def get_top100_authors_by_keyword(keyword):
    posts_list = get_top100_posts_by_keyword(keyword)
    authors_dict = {}
    for post in posts_list:
        sec_uid = post.get("sec_uid")
        authors_dict[sec_uid] = {
            'sec_uid' : sec_uid,
            "nickname" : post.get("nickname"),
        }

    print(authors_dict.values())
    return list(authors_dict.values())

def get_top100_authors_by_keyword_normal(keyword):
    posts_list = get_top100_posts_by_keyword_normal(keyword)
    authors_dict = {}
    for post in posts_list:
        sec_uid = post.get("sec_uid")
        authors_dict[sec_uid] = {
            'sec_uid' : sec_uid,
            "nickname" : post.get("nickname"),
        }
    print(authors_dict.values())
    return list(authors_dict.values())

COOKIES = ""
COOKIES_LOCK = threading.Lock()
UPDATE_COOKIES_TIME = 60


TTWID = ""
TTWID_LOCK = threading.Lock()

def gen_ttwid() -> str:
    global TTWID
    douyin_logger.info("更新ttwid中 ......")
    retries = 0
    max_retries = 3
    while retries < 3:
        proxy = get_random_proxy()
        douyin_logger.info(f"Attempt {retries + 1}/{max_retries} with proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            headers = {
                "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
            }
            url = config_douyin["TokenManager"]["douyin"]["ttwid"]["url"]
            data = config_douyin["TokenManager"]["douyin"]["ttwid"]["data"]
            response = requests.post(url, headers=headers, data=data, proxies=proxies)
            douyin_logger.info(f"Response status code: {response.status_code}")
            with TTWID_LOCK:
                TTWID = response.cookies["ttwid"]
            douyin_logger.info(f"获取ttwid成功: {TTWID}")
            return TTWID

        except Exception as e:
            douyin_logger.error(f"获取ttwid时出错: {e}")
            retries += 1
            time.sleep(5)
            continue

def get_douyin_user_info_v2(sec_uid):
    retries = 0
    max_retries = 3
    while retries < max_retries:
        proxy = get_random_proxy()
        douyin_logger.info(f"Attempt {retries + 1}/{max_retries} with proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            kwargs = get_douyin_headers()
            headers = kwargs["headers"]
            headers["User-Agent"] = "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36"

            search_url = "https://www.douyin.com/aweme/v1/web/user/profile/other/"
            params = {
                "aid": "6383",
                "channel": "channel_pc_web",
                "sec_user_id": sec_uid,
                "search_channel": "user",
                "offset": "0",
                "count": "10",
                "publish_video_strategy_type": "2",
                "version_code": "170400",
                "version_name": "17.4.0"
            }
            headers["Cookie"] = COOKIES
            response = requests.get(search_url, headers=headers, params=params, proxies=proxies,timeout=4)
            douyin_logger.info(f"Response status code: {response.status_code}")
            response.raise_for_status()
            data = response.json()
            user_info = {
                "sec_uid": sec_uid,
                "aweme_count": data["user"]["aweme_count"],
                "nickname": data["user"]["nickname"],
                "origin_id": data["user"]["unique_id"],
                "gender": 0,
                "ip_location": "",
                "follower_count": data["user"]["mplatform_followers_count"],
                "register_time": get_register_time_by_sec_uid(sec_uid),
                "avatar_url": data["user"]["avatar_300x300"]["url_list"][0],
                "signature": data["user"]["signature"],
                "home_page_url": f"https://www.douyin.com/user/{sec_uid}",
                "seasons_series": str(get_series_by_sec_uid(sec_uid)),
            }

            if "ip_location" in data["user"]:
                user_info["ip_location"] = parse_ip_location(data["user"]["ip_location"])

            print(user_info)
            return user_info
        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            douyin_logger.warning(f"Proxy connection failed ({type(e).__name__})")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1

        except Exception as e:
            douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            retries += 1
            break
    return {}

def get_register_time_by_sec_uid(sec_uid):
    max_retries = 3
    retries = 0
    while retries < max_retries:
        proxy = get_random_proxy()
        douyin_logger.info(f"Attempt {retries + 1}/{max_retries} with proxy: {proxy}")
        try:
            kwargs = get_douyin_headers()
            headers = kwargs["headers"]
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            headers = {
                "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
            }
            url = "https://www.douyin.com/aweme/v1/web/aweme/post"
            now_timestamp = str(int(datetime.now().timestamp() * 1000))
            params = {
                "max_cursor": 0,
                "aid": "6383",
                "sec_user_id": sec_uid,
                "count": 30,
                "forward_anchor_cursor": '1362275200000',
                "forward_end_cursor": now_timestamp,
                "publish_video_strategy_type": "2",
            }


            a_bogus = BogusManager.ab_model_2_endpoint(params, kwargs["headers"]["User-Agent"])
            params["a_bogus"] = a_bogus
            headers["Cookie"] = COOKIES


            response = requests.get(url, headers=headers, params=params, proxies=proxies,timeout=4)
            douyin_logger.info(f"Response status code: {response.status_code}")
            if len(response.json()["aweme_list"]) > 0:
                for item in reversed(response.json()["aweme_list"]):
                    if item["create_time"]:
                        return time_stamp_to_datetime(item["create_time"])
            return ""
        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            douyin_logger.warning(f"Proxy connection failed ({type(e).__name__})")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1

        except Exception as e:
            douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            retries += 1
    return ""


def time_stamp_to_datetime(time_stamp):
    """
    将时间戳转换为日期时间
    """
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time_stamp))



def parse_ip_location(input_str):
    if not input_str:
        return None
    # 匹配 "IP属地：" 或 "IP属地:" 后的内容，兼容中英文冒号和空格
    match = re.search(r'IP属地[：:]\s*(.*)', input_str)
    return match.group(1).strip() if match else None



def get_video_link(sec_uid,aweme_id):
    return f"https://www.douyin.com/user/{sec_uid}?modal_id={aweme_id}"


def hashtags_to_array(tag_string) -> list:

    return [tag.strip('#').strip() for tag in tag_string.split() if tag.startswith('#')]

def get_posts_by_sec_uid(sec_uid):
    video_list = []
    max_cursor = 0
    has_more = 1
    max_retries = 3
    retries = 0
    p = 0
    while has_more == 1 and len(video_list) < 500:
        p += 1
        if p > 25:
            return video_list
        while retries < max_retries:
            proxy = get_random_proxy()
            douyin_logger.info(f"Using proxy: {proxy}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                kwargs = get_douyin_headers()
                headers = kwargs["headers"]
                url = "https://www.douyin.com/aweme/v1/web/aweme/post"
                params = DEFAULT_PARAMS
                params["sec_user_id"] = sec_uid
                params["max_cursor"] = max_cursor
                params["count"] = 30
                # params["msToken"] = '_Pi5TfZSDCvnFo-buA34qoP5JqaR6zAm-K9HRh52GmTASgLMegWAFzOFQy9hg5bldgdfelxcyE0uH1MbjQ-_RzCUKLU6JGtmGkirGy2T1Z73pFlaEKKrqIc6KpD99WZzR0k_B0Q-QwcX-8O-8FHR1pNumB-7razfU59FqeLwJJXWi4_k0rUkn_g='
                a_bogus = BogusManager.ab_model_2_endpoint(params, kwargs["headers"]["User-Agent"])
                params["a_bogus"] = a_bogus
                headers["Cookie"] = COOKIES

                response = requests.get(url, headers=headers, params=params, proxies=proxies,timeout=4)
                douyin_logger.info(f"Response status code: {response.status_code}")

                result = response.json()
                max_cursor = result["max_cursor"]
                has_more = result["has_more"]
                print(has_more)
                length = len(result["aweme_list"])
                print(f"{length} videos found")
                for video in result["aweme_list"]:
                    aweme_id = video["aweme_id"]
                    title = video["desc"]
                    like = video["statistics"]["digg_count"]
                    collect = video["statistics"]["collect_count"]
                    share = video["statistics"]["share_count"]
                    comment = video["statistics"]["comment_count"]
                    play_count = video["statistics"]["play_count"]
                    duration = video["duration"]
                    caption = video["caption"]
                    create_time = time_stamp_to_datetime(video["create_time"])
                    cur_post = {
                        "sec_uid": sec_uid,
                        "aweme_id": aweme_id,
                        "title": title,
                        "like": like,
                        "collect": collect,
                        "share": share,
                        "comment": comment,
                        "play_count": play_count,
                        "video_link": get_video_link(sec_uid, aweme_id),
                        "create_time": create_time,
                        "duration": duration//1000,
                        "tags": str(hashtags_to_array(caption))
                    }
                    video_list.append(cur_post)
                break
            except (ProxyError, ConnectionError, Timeout, SSLError) as e:
                douyin_logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
                add_proxy_to_blacklist(proxy["ip"])
                retries += 1
                continue
            except Exception as e:
                douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
                retries  += 1
                continue

    return video_list


def get_first_post_by_sec_uid(sec_uid):
    video_list = []
    max_cursor = 0
    has_more = 1
    max_retries = 3
    retries = 0
    while has_more == 1:
        while retries < max_retries:
            proxy = get_random_proxy()
            douyin_logger.info(f"Using proxy: {proxy}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                kwargs = get_douyin_headers()
                headers = kwargs["headers"]
                url = "https://www.douyin.com/aweme/v1/web/aweme/post"
                params = DEFAULT_PARAMS
                params["sec_user_id"] = sec_uid
                params["max_cursor"] = max_cursor
                params["count"] = 20
                # params["msToken"] = '_Pi5TfZSDCvnFo-buA34qoP5JqaR6zAm-K9HRh52GmTASgLMegWAFzOFQy9hg5bldgdfelxcyE0uH1MbjQ-_RzCUKLU6JGtmGkirGy2T1Z73pFlaEKKrqIc6KpD99WZzR0k_B0Q-QwcX-8O-8FHR1pNumB-7razfU59FqeLwJJXWi4_k0rUkn_g='
                a_bogus = BogusManager.ab_model_2_endpoint(params, kwargs["headers"]["User-Agent"])
                params["a_bogus"] = a_bogus
                # url = "https://www.douyin.com/aweme/v1/web/aweme/post/?device_platform=webapp&aid=6383&channel=channel_pc_web&sec_user_id=MS4wLjABAAAAFtX8dU3X3geAXNu-soxYq-2x8SWyfQMjsh7g7QmXBLofW51RBygWTsCcWUJZG8ki&max_cursor=0&locate_query=false&show_live_replay_strategy=1&need_time_list=1&time_list_query=0&whale_cut_token=&cut_version=1&count=18&publish_video_strategy_type=2&from_user_page=1&update_version_code=170400&pc_client_type=1&pc_libra_divert=Mac&support_h265=1&support_dash=1&cpu_core_num=8&version_code=290100&version_name=29.1.0&cookie_enabled=true&screen_width=1024&screen_height=1366&browser_language=zh-CN&browser_platform=MacIntel&browser_name=Edge&browser_version=136.0.0.0&browser_online=true&engine_name=WebKit&engine_version=605.1.15&os_name=Mac+OS&os_version=10.15.7&device_memory=8&platform=PC&downlink=10&effective_type=4g&round_trip_time=50&webid=7490895624801863220&uifid=1092a36a2acc3ae8398deab3fd09104051338a3ad6cb249c7479b2d1664bb2d4631aba278b1aaac3eba7d154f7db37febbd800a49273577b17063855bba3750b564b0b819ea112ecf6028e3484811ab33984626fec9977801e70864b41455ae3353f450a5f9729325f210ebaec6c0713dfe8ff7d2dd4b3d5151c444e04b8e5d6e1722e5b84e7c7da57df080d91ef189350cc0e2ea5620259b279d9eddfa058cf&verifyFp=verify_mbopilj3_ljS9tOsm_k54h_49cL_9HWf_ujM3Uomfpxz4&fp=verify_mbopilj3_ljS9tOsm_k54h_49cL_9HWf_ujM3Uomfpxz4&msToken=cF_Cv5xEng2EeeS4JO8cQg1C37YHILkrfu1eBnHHRB2TwcD0wFc_GFg5Zp8nGwjvXl1zyRyvutfsblUsr4om_TDkn1-OX1MXe72d294Lpo_C6ZTv9B8t5avElLYnEu8FOdmyaTfuAnU2ZD1NjY7MucBk1WBi8xqfJD7zU4sn5iW59L7rSXpHZTY%3D&a_bogus=Q6-VkHyidp8RFV%2Fb8ccPtJll1eyANBuygPixRtBTtPT-T10cYSNI2PtkbxKBsgSU%2FRpkiK17eVUAbDVcKTX0ZF9kwmkkS0hSmsAAVysL2qqfGMJMErfxCwfwCJJaU5XNmKKtr1Uf2UJoIEVALrQu%2FQIJyKnF5bYpMpn6kZzaEIJdZKuIx3Z0iMmg7fnoQs2DFWUieE%3D%3D"
                headers["Cookie"] = COOKIES
                response = requests.get(url, headers=headers, params=params, proxies=proxies,timeout=4)
                douyin_logger.info(f"Response status code: {response.status_code}")

                result = response.json()
                max_cursor = result["max_cursor"]
                has_more = result["has_more"]
                print(has_more)
                length = len(result["aweme_list"])
                print(f"{length} videos found")
                for video in result["aweme_list"]:
                    aweme_id = video["aweme_id"]
                    title = video["desc"]
                    like = video["statistics"]["digg_count"]
                    collect = video["statistics"]["collect_count"]
                    share = video["statistics"]["share_count"]
                    comment = video["statistics"]["comment_count"]
                    play_count = video["statistics"]["play_count"]
                    create_time = time_stamp_to_datetime(video["create_time"])
                    cur_post = {
                        "sec_uid": sec_uid,
                        "aweme_id": aweme_id,
                        "title": title,
                        "like": like,
                        "collect": collect,
                        "share": share,
                        "comment": comment,
                        "play_count": play_count,
                        "video_link": get_video_link(sec_uid, aweme_id),
                        "create_time": create_time
                    }
                    video_list.append(cur_post)
                return video_list
            except (ProxyError, ConnectionError, Timeout, SSLError) as e:
                douyin_logger.warning(f"Proxy connection failed ({type(e).__name__})")
                add_proxy_to_blacklist(proxy["ip"])
                retries += 1
            except Exception as e:
                douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
                time.sleep(5)
                retries  += 1
        return []
    return []

THIS_UPDATE_CREATORS_DY = []
THIS_UPDATE_KEYWORD_NUM_DY = 0
THIS_UPDATE_CREATOR_NUM_DY = 0
THIS_UPDATE_VIDEO_NUM_DY = 0
THIS_UPDATE_KEYWORDS = []
DETAIL_DATA = []
DATA_LOCK = threading.Lock()
INSERT_LOCK = threading.Lock()
def thread_insert_to_trino():
    while not STOP_THREAD:
        with DATA_LOCK:
            detail = DETAIL_DATA.copy()
            DETAIL_DATA.clear()
        with INSERT_LOCK:
            for item in detail:
                try:
                    with INSERT_TRINO_LOCK:
                        douyin_logger.info(f"第{item['index']}个作者 正在上传数据库......")
                        user_detail = item["user_detail"]
                        video_details = item["video_details"]

                        if user_detail == {}:
                            continue
                        douyin_logger.info(f"第{item['index']}个作者 正在上传用户详细......")
                        insert_douyin_user_detail(user_detail)

                        if video_details == []:
                            continue
                        douyin_logger.info(f"第{item['index']}个作者 正在上传视频详细......")
                        insert_douyin_video_details(video_details, user_detail)
                        douyin_logger.info(f"第{item['index']}个作者 上传完成")
                except  Exception as e:
                    douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
                    continue



def get_authors_douyin(authors):
    need_author_list = []
    not_need_author_list = []
    creator_id_list = get_creators_by_dt_media("douyin")
    for author in authors:
        if str(author["sec_uid"]) in creator_id_list:
            not_need_author_list.append(author)
            continue
        need_author_list.append(author)
    return need_author_list,not_need_author_list

def task_keyword_list_douyin_full_update():
    global THIS_UPDATE_KEYWORD_NUM_DY
    global THIS_UPDATE_KEYWORDS
    start = 2
    end = 100
    keyword_list = feishu_api.get_keyword_list_by_range_douyin(access_token, app_token, sheet_keyword_list_douyin, start, end)
    if len(keyword_list) == 0:
        douyin_logger.info("没有需要查询的关键词")
        return
    while len(keyword_list) > 0:
        print(keyword_list)
        for row in keyword_list:
            keyword = row["keyword"]
            THIS_UPDATE_KEYWORD_NUM_DY += 1
            THIS_UPDATE_KEYWORDS.append(keyword)
            douyin_logger.info(f"正在查询: {keyword}")
            author_list = get_top100_authors_by_keyword(keyword)
            douyin_logger.info(f"查询到 {len(author_list)} 个作者")
            need_author_list,not_need_author_list = get_authors_douyin(author_list)
            douyin_logger.info(f"需要查询 {len(need_author_list)} 个作者")
            print(f"Need:{need_author_list}")
            print(f"Not Need:{not_need_author_list}")
            index = 1
            for author in not_need_author_list:
                sec_uid = author["sec_uid"]
                douyin_logger.info(f"正在更新作者标签{index}/{len(not_need_author_list)}，sec_uid:{sec_uid}")
                index += 1
                tags = get_tags_by_id_and_media(sec_uid, "douyin")
                if keyword in tags:
                    continue
                tags.append(keyword)
                update_tags_by_id_and_media(tags,sec_uid,"douyin")

            index = 1
            for author in need_author_list:
                author['index'] = index
                index = index + 1

            with ThreadPoolExecutor(max_workers=8) as executor:
                futures = [executor.submit(task_author, author,len(need_author_list),keyword) for author in need_author_list]

            start_time = time.time()
            timeout = 20 * 60

            while DETAIL_DATA != [] or INSERT_LOCK.locked():
                current_time = time.time()
                elapsed_time = current_time - start_time
                
                # 检查是否超时
                if elapsed_time > timeout:
                    douyin_logger.warning(f"等待数据库上传超过20分钟，强制结束等待")
                    break
                douyin_logger.info(f"关键词'{keyword}'的{len(need_author_list)}个作者查询完毕，正在上传数据库......")
                time.sleep(5)
            
            DETAIL_DATA.clear()
            if INSERT_LOCK.locked():
                INSERT_LOCK.release()


            douyin_logger.info(f"Keyword : {keyword} Done.")
            feishu_api.update_time_by_rowId(access_token, app_token, sheet_keyword_list_douyin, row["row_id"], THIS_UPDATE_TIME)
        start = end + 1
        end = end + 100
        keyword_list = feishu_api.get_key_list_by_range(access_token, app_token, sheet_keyword_list_douyin, start, end)

def task_author(author : dict,sum,keyword):
    global THIS_UPDATE_KEYWORD_NUM_DY
    global THIS_UPDATE_CREATOR_NUM_DY
    global THIS_UPDATE_VIDEO_NUM_DY
    global THIS_UPDATE_CREATORS_DY
    global DETAIL_DATA
    sec_uid = author["sec_uid"]
    douyin_logger.info(f"正在查询第{author['index']}个作者...... {author['index']}/{sum}")

    if not is_valid_user(sec_uid):
        return {},[]
    THIS_UPDATE_CREATOR_NUM_DY += 1
    THIS_UPDATE_CREATORS_DY.append(sec_uid)

    douyin_logger.info(f"Starting to get user detail,sec_uid:{sec_uid}")
    user_detail = get_douyin_user_info_v2(sec_uid)
    user_detail["tags"] = str([keyword])
    if user_detail == {}:
        douyin_logger.info(f"用户信息查询失败，sec_uid:{sec_uid}")
        return {},[]
    douyin_logger.info(f"用户信息查询完毕，sec_uid:{sec_uid}")

    video_details = get_posts_by_sec_uid(sec_uid)
    if video_details == []:
        douyin_logger.info(f"没有视频，sec_uid:{sec_uid}")
        return {},[]
    douyin_logger.info(f"视频列表查询完毕，sec_uid:{sec_uid}")
    THIS_UPDATE_VIDEO_NUM_DY += len(video_details)

    with DATA_LOCK:
        data_detail = {
            "index" : author['index'],
            "user_detail": user_detail,
            "video_details": video_details
        }
        DETAIL_DATA.append(data_detail)


def get_series_by_sec_uid(sec_uid):
    series = []
    cursor = 0
    max_retries = 3
    p = 0
    while p < 25:
        retries = 0
        while retries < max_retries:
            proxy = get_random_proxy()
            douyin_logger.info(f"Using proxy: {proxy}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                kwargs = get_douyin_headers()
                headers = kwargs["headers"]
                url = "https://www.douyin.com/aweme/v1/web/mix/list"
                params = DEFAULT_PARAMS
                params["sec_user_id"] = sec_uid
                params["cursor"] = cursor
                params["count"] = 6
                a_bogus = BogusManager.ab_model_2_endpoint(params, kwargs["headers"]["User-Agent"])
                params["a_bogus"] = a_bogus
                headers["Cookie"] = COOKIES

                response = requests.get(url, headers=headers, params=params, timeout=4)
                douyin_logger.info(f"Response status code: {response.status_code}")
                result = response.json()
                cursor = result["cursor"]

                if result["mix_infos"] is None:
                    douyin_logger.info("没有合集")
                    return series

                length = len(result["mix_infos"])
                print(f"{length} series found")

                for item in result["mix_infos"]:
                    series.append(item["mix_name"])

                if result["has_more"] == 1:
                    douyin_logger.info("还有更多合集")
                    break
                else:
                    douyin_logger.info("没有更多合集了")
                    return series
            except (ProxyError, ConnectionError, Timeout, SSLError) as e:
                douyin_logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
                add_proxy_to_blacklist(proxy["ip"])
                retries += 1
                continue
            except Exception as e:
                douyin_logger.error(f"Unexpected error: {str(e)}", exc_info=True)
                retries  += 1
                continue
    return series



sheet_keyword_list_bilibili = config.get("bilibili_sheet_keyword_list")
sheet_keyword_list_douyin = config.get("douyin_sheet_keyword_list")
node_token = config.get("node_token")
app_id = config.get("app_id")
app_serect = config.get("app_serect")
access_token = feishu_api.get_aenant_access_token(app_id,app_serect)
app_token = feishu_api.get_app_token(access_token, node_token)
FEISHU_UPDATE_INTERVAL = 5 * 60
FEISHU_LOCK = threading.Lock()

def update_feishu_token():
    douyin_logger.info("Douyin爬虫飞书Token后台更新线程启动")
    global access_token
    global app_token
    while not STOP_THREAD:
        try:
            with FEISHU_LOCK:
                access_token = feishu_api.get_aenant_access_token(app_id, app_serect)
                app_token = feishu_api.get_app_token(access_token, node_token)
            douyin_logger.info("Feishu Token updated")
            time.sleep(FEISHU_UPDATE_INTERVAL)
        except Exception as e:
            douyin_logger.error(f"更新Feishu token时出错: {e}")




oss_manager = OSSManager(get_token())
oss_lock = threading.Lock()
OSS_MANAGER_UPDATE_INTERVAL = 5*60

def update_oss_manager():
    douyin_logger.info("Douyin爬虫Oss后台更新线程启动")
    global oss_manager
    while not STOP_THREAD:
        time.sleep(OSS_MANAGER_UPDATE_INTERVAL)
        if STOP_THREAD:
            break
        try:
            with oss_lock:
                token = get_token()
                oss_manager = OSSManager(token)
            douyin_logger.info("OSS manager updated")
        except Exception as e:
            douyin_logger.error(f"更新OSS manager时出错: {e}")
    douyin_logger.info("OSS manager update thread stopped")


# def update_cookies():
#     global COOKIES
#     while not STOP_THREAD:
#         douyin_logger.info("Update Cookies ...")
#         global COOKIES
#         options = ChromiumOptions()
#         options.headless()
#         options.set_argument('--no-sandbox')
#         options.set_argument('--disable-blink-features=AutomationControlled')
#         dp = ChromiumPage(addr_or_opts=options)
#         dp.get("https://www.douyin.com")
#         runCookies = ""
#         for data in dp.cookies():
#             # if data['name'] == 'verify_fp':
#             #     runCookies += "verify_fp=" + 'verify_maeraygu_TY1R2zpb_g7DC_4hEJ_AgAm_jW6UBP2HTM0G' + "; "
#             #     continue
#             if data['name'] == "ttwid":
#                 ttwid = gen_ttwid()
#                 runCookies += "ttwid=" + ttwid + "; "
#                 continue
#             runCookies += data['name'] + "=" + data['value'] + "; "
#         with COOKIES_LOCK:
#             COOKIES = runCookies
#             print(COOKIES)
#         print(f"Update Cookies Success:{runCookies}")
#         time.sleep(UPDATE_COOKIES_TIME)
#     douyin_logger.info("Update Douyin Cookies Thread Stop")


def update_cookies_v2():
    global COOKIES
    while not STOP_THREAD:
        douyin_logger.info("Update Cookies ...")
        global COOKIES
        runCookies = config_douyin["TokenManager"]["douyin"]["headers"]["Cookie"]
        ttwid = gen_ttwid()
        runCookies += " ttwid=" + ttwid + "; "
        with COOKIES_LOCK:
            COOKIES = runCookies
        print(f"Update Cookies Success:{runCookies}")
        time.sleep(UPDATE_COOKIES_TIME)
    douyin_logger.info("Update Douyin Cookies Thread Stop")

STOP_THREAD = False

def thread_update():
    global access_token
    global app_token
    access_token = feishu_api.get_aenant_access_token(app_id,app_serect)
    app_token = feishu_api.get_app_token(access_token, node_token)
    update_douyin_cookies_thread = threading.Thread(target=update_cookies_v2,daemon=True)
    update_douyin_cookies_thread.start()

    oss_manager_update_thread = threading.Thread(target=update_oss_manager, daemon=True)
    oss_manager_update_thread.start()

    feishu_token_update_thread = threading.Thread(target=update_feishu_token, daemon=True)
    feishu_token_update_thread.start()

    thread_insert_to_trino_thread = threading.Thread(target=thread_insert_to_trino, daemon=True)
    thread_insert_to_trino_thread.start()






def is_more_than_180_days(time_str, time_format="%Y-%m-%d %H:%M:%S"):
    """
    判断给定时间字符串与当前时间的间隔是否大于180天
    """
    try:
        # 将字符串转换为datetime对象
        given_time = datetime.strptime(time_str, time_format)

        # 获取当前时间
        current_time = datetime.now()

        # 计算时间差
        time_difference = current_time - given_time

        # 判断是否大于180天
        return time_difference > timedelta(days=180)
    except ValueError as e:
        print(f"时间字符串格式错误: {e}")
        return False

def is_valid_user(sec_uid):
    post_list = get_first_post_by_sec_uid(sec_uid)
    if post_list == []:
        return False

    for post in post_list:
        create_time = post["create_time"]
        if not is_more_than_180_days(create_time):
            return True

    douyin_logger.info(f"User {sec_uid} is more than 180 days, skipping...")
    return False

def task_douyin(now):
    global STOP_THREAD
    try:
        STOP_THREAD = False
        thread_update()
        task_keyword_list_douyin_full_update()
        insert_success_log_by_media("douyin")
        message = f"✅ DouYin脚本执行完成\n开始时间：{THIS_UPDATE_TIME}\n当前时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n本次执行更新了{THIS_UPDATE_KEYWORD_NUM_DY}个关键词:{THIS_UPDATE_KEYWORDS}\n本次执行更新了{THIS_UPDATE_CREATOR_NUM_DY}个作者，{THIS_UPDATE_VIDEO_NUM_DY}个作品\n耗时：{time.perf_counter() - now}秒"
        print(message)
        feishu_api.sendToFeishu(message)
    finally:
        STOP_THREAD = True


def get_video_detail():
    retries = 0
    while retries < 3:
        proxy = get_random_proxy()
        douyin_logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            api = "/aweme/v1/play/?aweme_id=7505719464839662907& HTTP/2"
            url = "https://api-hl.amemv.com"
            headers = {

                "X-Tt-Dt": "AAATKP4WRZUKJVEZIAVQIIMXMUC63GWMAP5KVOFAK4OY5DFF5HFVXI33GJP27QTTXGYEBMTSREIYUIHFODGU4X7N5T3ITAEEGL6RUG5VNHKQENA5WBFBR3YBZLLVE",
                "X-Common-Params-V2" : "ac=wifi&aid=1128&appTheme=light&app_name=aweme&app_type=normal&cdid=84b4bc17-c80e-409d-9a5b-d8e1548a805b&channel=ali_1128_64&cpu_support64=true&device_brand=samsung&device_id=529294601252441&device_platform=android&device_type=SM-G9910&dpi=480&host_abi=arm64-v8a&iid=2569988447928768&is_android_pad=0&is_guest_mode=0&language=zh&manifest_version_code=270801&minor_status=0&os=android&os_api=32&os_version=12&resolution=1440*2560&ssmix=a&update_version_code=27809900&version_code=270800&version_name=27.8.0",
                "X-Medusa": "zjhBaPpU1AT5ShvzKOxcDQSAOE5jUHZ1H5zSldqsNOURCFX2f93m0sH3A33bJkhq2QLFjGzvhQX/bEwj+WyPjt7RWWm7m8s/dYwbK4yJ+oD6KPaVwK58KRWvRXvDsG9KAa6vnFS28ytCgQUozrEbz54ypvGP4O0TeFO0OQI+Pl96TKaiSe7ix9GLoJseiilG2SWBryAdMYmrV8kGAIOe2Jy/WVvtea/MC8mrsTSrxtq/TvjxmjKDYfdn0iBLt61Cvi7RseUIAKpjW/Hm+nbaAP4EdzXYTtcMkfDWSh+mMLu1pSJhbNhmf1BS4X8PWoXZiqQhtLSHmMN6ETM+E9DbEUkJDfuXwRSDggyqpHs2noE7chYhXNV+X0YQ1GNiPuQgJHnsW/42NBYnDEsbuodgKEmEZavmBzftqUosmCy7txZFSO+z0WD1Jqm9lhlQ1p40rBMv+48wdM5m/BE09wUR97RCwIHeGS4n6PwZpz5Ldzy4FnWwJA24n3EhnibTr6uvZ+xRRXXGpFTkK00r+Qps431U7VdFDI5V4+OWQMZKBSiAJYDClItVPgzRu0gP8r29RBOuuG0XVVAmWL3pQffgY54W2bIhY3f8ny7yuMBcEmKSIgXGp+92aPxRIgp/vzI4+ZBkWYfxAwPKypOaW6shimyMsSpbvG47sHZejMgppKtVmSlMr14cyywiLLvALhBxD22kcpjcvpqppTqB97YOXF7+KTjOwFp0YJNHwDJkp/1dPL8UNOOojZCE2FCnWx2BvwQkR2NfN7ywJnDLjy9pijceZTEqhzyEN7V99ii2JgJiqCZzWE2892wLIixtZZAt+ILM47W4qAt40jfLbAV8b14hdFSdzn+3c3Rrycx7xCskFdhCJCCi7xFSNtLp+EjJfYamyu1hr6nFbxvE7K/gTwyUq9r7V0rP6Sc5+iai5Q9VlDlUczX2LSo92Vzgcf0znCTTk3qkkm/NT55HPYUJy/wU2uQSJVmZ9x+39nRvFXIIRClQ1+w=",
                "User-Agent": "com.ss.android.ugc.aweme/270801 (Linux; U; Android 12; zh_CN; SM-G9910; Build/W528JS; Cronet/TTNetVersion:eb99db8f 2023-11-08 QuicVersion:43f5661a 2023-09-26)",
                "Cookie" : "passport_csrf_token=a2f549ee4f01aa3f955c9f55c3c7204d; passport_csrf_token_default=a2f549ee4f01aa3f955c9f55c3c7204d; store-region=cn-sh; store-region-src=did; install_id=2569988447928768; ttreq=1$55bebb9a0d25b7bac251c6a066c0ef07f103c569; odin_tt=4b4c67834e3ab4f9039ddaaa8cf79aae506bdbbb5ee109b8955514276e8305095e6eec168ee6c32924a98e81089a4ba013d6608bcbba0d9d1a8323acc19763ddd66ae97ea04fe38671e4e6d159759408"
            }
            response = requests.get(url + api, headers=headers, proxies=proxies, timeout=10)
            print(response.text)
            print(response.status_code)
            print(response.json())
            return 
        except Exception as e:
            douyin_logger.error(f"Error occurred: {e}")
            retries += 1
            
if __name__ == "__main__":
    # get_video_detail()
    # thread_update()
    # time.sleep(2)
    # get_first_post_by_sec_uid("MS4wLjABAAAAtWWWQaTVVEs7pqf-CRozCwm0nzUDeGnMsn6y17M2mBs1ZrMc5IH3AU7nEaURIJtm")
    # get_first_post_by_sec_uid("MS4wLjABAAAAFtX8dU3X3geAXNu-soxYq-2x8SWyfQMjsh7g7QmXBLofW51RBygWTsCcWUJZG8ki")
    task_douyin(time.perf_counter())


