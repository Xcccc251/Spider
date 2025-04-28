import asyncio
import concurrent.futures
import hashlib
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, APIRouter, Depends
import re

from requests import delete

from base.cache import get_redis, RedisLock
from base.decorator import lock_fn
import uuid
from tqdm import tqdm
import os
import queue
import random
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import feishu_api
import yaml
import urllib
from functools import reduce
from http.client import responses
from urllib.parse import urlencode
from openpyxl import Workbook
import requests
import json
import threading
from logging.handlers import TimedRotatingFileHandler
from openpyxl.reader.excel import load_workbook
from requests.exceptions import ProxyError, Timeout, SSLError,ConnectionError

from feishu_api import get_app_token, sendToFeishu, get_date
from oss import OSSManager,get_token
from redis_util import set_proxies, get_proxies, get_lock, release_lock, delete_lock, get_trino_lock
from trino_client import insert_bilibili_user_detail, insert_bilibili_video_details, insert_bilibili_video_details_v2, \
    insert_bilibili_user_detail_v2, is_added_by_mid, get_creators_by_dt

# 创建日志目录
LOG_DIR = "./data/bilibili-scrawler/logs"

os.makedirs(LOG_DIR, exist_ok=True)

# 全局变量存储代理IP列表
proxy_list = []
proxy_lock = threading.Lock()  # 用于线程安全

# 代理黑名单 - 存储最近失败的代理IP
proxy_blacklist = set()
blacklist_lock = threading.Lock()  # 用于线程安全访问黑名单
BLACKLIST_TIMEOUT = (1 * 60)  # 黑名单超时时间（秒）

# 代理API配置
PROXY_API_URL = "http://api.shenlongip.com/ip"
PROXY_API_PARAMS = {
    "key": "0k84pwav",
    "pattern": "json",
    "count": 15,
    "need": 1100,
    "mr": 1,
    "protocol": 1,
    "sign": "8c816d4b41a00af3450de7f30064ccad"
}
PROXY_UPDATE_INTERVAL = 5 * 60

VIDEO_RESPONSE_TIME_SUM = 0.0
TAG_RESPONSE_TIME_SUM = 0.0

# 配置日志
def setup_logging():
    """
    设置日志配置，包括控制台输出和按天轮转的文件日志
    """
    # 创建根日志记录器
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)

    # 标准格式化器（用于控制台输出）
    std_formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')

    # 控制台处理器
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(std_formatter)
    logger.addHandler(console_handler)

    # 创建专门用于评论数据的日志记录器
    comments_logger = logging.getLogger('comments')
    comments_logger.setLevel(logging.INFO)
    comments_logger.propagate = False  # 不向上传播日志

    # 评论数据格式化器（只输出消息内容，不包含时间戳和日志级别）
    comments_formatter = logging.Formatter('%(message)s')

    # 评论数据文件处理器 - 按天轮转，保留7天
    comments_log_file = os.path.join(LOG_DIR, "bilibili_scrawler.log")
    comments_file_handler = TimedRotatingFileHandler(
        comments_log_file,
        when="midnight",
        interval=1,
        backupCount=7,
        encoding="utf-8"
    )
    comments_file_handler.setFormatter(comments_formatter)
    comments_logger.addHandler(comments_file_handler)

    return logger, comments_logger


# 初始化日志
logger, comments_logger = setup_logging()

# 配置文件路径
CONFIG_FILE = "config.yaml"

# 评论文件名模板
COMMENTS_FILE_TEMPLATE = "videos_{}.json"



def load_config():
    """
    从YAML配置文件加载配置

    Returns:
        dict: 配置字典
    """
    try:
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
        logger.info(f"成功加载配置文件: {CONFIG_FILE}")
        return config
    except Exception as e:
        logger.error(f"加载配置文件失败: {e}")
        logger.error(f"请确保 {CONFIG_FILE} 文件存在且格式正确")
        # 直接退出程序
        import sys
        sys.exit(1)

config = load_config()

def get_videos_filename(mid):
    """
    获取指定up主的视频信息文件名

    Args:
         mid (str): up主uid

    Returns:
        str: 视频信息文件名
    """
    return COMMENTS_FILE_TEMPLATE.format(mid)

ALL_PROXY_IP = []


def fetch_proxy_list():
    """
    从API获取代理IP列表

    Returns:
        list: 代理IP列表，格式为 [{'ip': '1.2.3.4', 'port': 8080, 'expire': '2025-03-18 12:00:39'}, ...]
    """

    logger.info("正在获取IP代理锁...")
    ok,id = get_lock("bilibili_scrawler:proxy_list")

    if ok == False:
        logger.error("获取IP代理锁失败")
        time.sleep(5)
        return []

    logger.info("获取IP代理锁成功")

    try:
        logger.info("正在获取代理IP列表...")
        response = requests.get(PROXY_API_URL, params=PROXY_API_PARAMS)

        if response.status_code != 200:
            logger.error(f"获取代理IP失败，状态码: {response.status_code}")
            logger.error(f"响应内容: {response.text[:200]}")
            return []

        # API返回的content-type是text/plain，需要手动解析JSON
        try:
            data = json.loads(response.text)
            if data.get("code") == 200 and "data" in data:
                proxies = data["data"]
                ALL_PROXY_IP.append(proxies)
                logger.info(f"成功获取 {len(proxies)} 个代理IP")
                logger.info(f"代理IP列表: {proxies}")
                # 更新全局代理列表
                set_proxies(proxies)

                return proxies
            else:
                logger.error(f"代理API返回非成功状态: {data}")
                return []
        except json.JSONDecodeError:
            logger.error(f"解析代理API响应失败: {response.text[:200]}")
            return []
    except Exception as e:
        logger.error(f"获取代理IP时出错: {e}")
        return []
    # finally:
    #     release_lock("bilibili_scrawler:proxy_list",id)

STOP_EVENT = threading.Event()

def update_proxy_periodically():
    """
    定期更新代理IP列表的后台线程函数
    """
    while not STOP_EVENT.is_set():
        # 首次启动后，等待设定的间隔时间再更新
        time.sleep(PROXY_UPDATE_INTERVAL)
        if STOP_EVENT.is_set():
            break
        try:
            new_proxies =  fetch_proxy_list()
            logger.info(f"代理列表已更新，当前黑名单中有 {len(proxy_blacklist)} 个代理IP")
        except Exception as e:
            logger.error(f"更新代理列表时出错: {e}")
    logger.info("代理更新线程已停止")


def get_random_proxy():
    proxies = get_proxies()

    if not proxies:
        logger.info("缓存未找到IP池，尝试更新 ...")
        fetch_proxy_list()
        proxies = get_proxies()

    # 过滤掉黑名单中的代理
    available_proxies = [p for p in proxies if p['ip'] not in proxy_blacklist]

    if len(available_proxies) == 0:
        logger.info("IP池无可用IP，尝试更新 ...")
        fetch_proxy_list()
        proxies = get_proxies()
        return random.choice(proxies)

    return random.choice(available_proxies)




def add_proxy_to_blacklist(ip):
    """
    将代理IP添加到黑名单

    Args:
        ip (str): 代理服务器IP地址
    """
    with blacklist_lock:
        proxy_blacklist.add(ip)
    logger.warning(f"代理IP {ip} 添加到黑名单")

    # 创建定时任务，在一段时间后从黑名单中移除
    def remove_from_blacklist():
        time.sleep(BLACKLIST_TIMEOUT)
        with blacklist_lock:
            if ip in proxy_blacklist:
                proxy_blacklist.remove(ip)
                logger.info(f"代理IP {ip} 已从黑名单中移除")

    # 启动后台线程处理黑名单超时
    threading.Thread(target=remove_from_blacklist, daemon=True).start()

def get_bvid_list_by_mid(mid,ps:int,videos_count:int):
    """
    获取指定mid的B站视频id列表
    """
    bvid_list = []
    page = 1
    while True:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:

            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {
                'http': proxy_url,
                'https': proxy_url
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
                "Referer": f"https://space.bilibili.com/{mid}/video",
            }
            if len(bvid_list) == videos_count:
                break
            if len(bvid_list) + ps > videos_count:
                ps = videos_count - len(bvid_list)
            params = {
                'mid': mid,
                'ps': ps,
                'pn': page,
                "keywords": "",
            }
            response = requests.get("https://api.bilibili.com/x/series/recArchivesByKeywords", headers=headers,
                                    params=params, proxies=proxies)
            logger.info(f"Response status code: {response.status_code}")
            archives = response.json().get("data").get("archives", [])
            if not archives:
                logger.info("No more videos found.")
                break
            for archive in archives:
                bvid_list.append(archive.get("bvid"))
            page += 1
            time.sleep(1)
        except requests.exceptions.ProxyError:
            logger.error("Proxy error, retrying...")
            add_proxy_to_blacklist(proxy["ip"])

    return bvid_list

def get_all_bvid_list_by_mid(mid):
    """
    获取指定mid的B站视频id列表
    """
    retries = 0
    max_retries = 3
    page = 1
    bvid_list = []
    stop_event = threading.Event()
    while not stop_event.is_set():
        while retries < max_retries:
            proxy = get_random_proxy()
            logger.info(f"Using proxy: {proxy} for page {page}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                headers = {
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                    "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
                    "Referer": f"https://space.bilibili.com/{mid}/video",
                }
                params = {
                    'mid': mid,
                    'ps': 100,
                    'pn': page,
                    "keywords": "",
                }
                response = requests.get(
                    "https://api.bilibili.com/x/series/recArchivesByKeywords",
                    headers=headers,
                    params=params,
                    proxies=proxies,
                    timeout=3
                )
                logger.info(f"Response status code for page {page}: {response.status_code}")

                data = response.json().get("data", {})
                archives = data.get("archives", [])

                if not archives:
                    logger.info(f"Page {page} is empty, stopping.")
                    stop_event.set()
                    break

                # 提取bvid并添加到列表
                for archive in archives:
                    bvid_list.append(archive.get("bvid"))
                page = page + 1
                break

            except (ProxyError, ConnectionError, Timeout, SSLError) as e:
                logger.error(f"Proxy error on page {page}, retrying...")
                retries += 1
            except Exception as e:
                logger.error(f"Error processing page {page}: {str(e)}")
                retries += 1
        return bvid_list

def get_wx_from_text(text):
    wx_pattern = r'(?i)(?:wx|vx|v|微信|微)\s*[:：]\s*([a-zA-Z][a-zA-Z0-9_-]{5,19})'
    matches = re.findall(wx_pattern, text)
    if matches:
        return matches[0]
    else:
        return ""

def get_all_bvid_list_by_mid_v2(mid):
    bvid_list = []
    page_queue = queue.Queue()
    page_queue.put(1)
    lock = threading.Lock()
    stop_event = threading.Event()

    def worker():
        while not stop_event.is_set():
            try:
                page = page_queue.get_nowait()
            except queue.Empty:
                break  # 队列为空，退出循环

            proxy = get_random_proxy()
            logger.info(f"Using proxy: {proxy} for page {page}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                headers = {
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                    "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
                    "Referer": f"https://space.bilibili.com/{mid}/video",
                }
                params = {
                    'mid': mid,
                    'ps': 100,
                    'pn': page,
                    "keywords": "",
                }
                response = requests.get(
                    "https://api.bilibili.com/x/series/recArchivesByKeywords",
                    headers=headers,
                    params=params,
                    proxies=proxies,
                    timeout=3
                )
                logger.info(f"Response status code for page {page}: {response.status_code}")

                data = response.json().get("data", {})
                archives = data.get("archives", [])

                if not archives:
                    logger.info(f"Page {page} is empty, stopping.")
                    with lock:
                        stop_event.set()  # 触发停止事件
                    continue

                # 提取bvid并添加到列表
                with lock:
                    bvid_list.extend(archive.get("bvid") for archive in archives)

                # 将下一页加入队列
                next_page = page + 1
                page_queue.put(next_page)
                logger.debug(f"Added page {next_page} to queue")

            except (ProxyError, ConnectionError, Timeout, SSLError) as e:
                logger.error(f"Proxy error on page {page}, retrying...")
                add_proxy_to_blacklist(proxy["ip"])
                page_queue.put(page)  # 重新放入队列等待重试
            except Exception as e:
                logger.error(f"Error processing page {page}: {str(e)}")
            finally:
                page_queue.task_done()
                time.sleep(1)  # 保持原有请求间隔

    # 使用线程池并发处理
    with ThreadPoolExecutor(max_workers=10) as executor:  # 控制并发数
        for _ in range(5):  # 启动与工作线程数相同的任务
            executor.submit(worker)

        # 等待所有任务完成
        page_queue.join()

    return bvid_list

def get_videos_count_by_mid(mid):
    """
    获取指定mid的视频数量
    """
    retries = 0
    max_retries = 3
    while retries < max_retries:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {
                'http': proxy_url,
                'https': proxy_url
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
                "Referer": f"https://space.bilibili.com/{mid}/video",
            }
            params = {
                'mid': mid,
                'ps': 1,
                'pn': 1,
                "keywords": "",
            }
            response = requests.get("https://api.bilibili.com/x/series/recArchivesByKeywords", headers=headers,
                                    params=params, proxies=proxies)
            logger.info(f"Response status code: {response.status_code}")

            return response.json().get("data").get("page").get("total")

        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1
            time.sleep(1)  # 失败后等待1秒再重试

        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            break


def get_up_link_by_mid(mid):
    return f"https://space.bilibili.com/{mid}"

def get_register_timedate_by_mid(mid):
    """
    获取指定mid的注册日期
    """
    bvid = get_first_video_bvid_by_mid(mid)
    frist_video_detail = get_video_detail_by_bvid(bvid)
    if frist_video_detail == {}:
        return ""
    timedate = frist_video_detail.get("pubdate")
    return timedate


def get_register_timedate_by_mid_v2(mid):
    """
    获取指定mid的注册时间
    """
    count = get_videos_count_by_mid(mid)

    first_video_detail = {}
    retries = 0
    while first_video_detail == {}:
        logger.info(f"count:{count}")
        if count < 1:
            return ""
        bvid = get_video_bvid_by_number_and_mid(mid,count)
        if bvid == "":
            if retries > 10:
                count -= 10
            else:
                count -= 1
                retries += 1
            continue
        first_video_detail = get_video_detail_by_bvid(bvid)
        if first_video_detail == {}:
            count -= 1
        else:
            return first_video_detail.get("pubdate")

def get_register_time_stamp_by_mid(mid):
    """
    获取指定mid的注册时间戳
    """
    bvid = get_first_video_bvid_by_mid(mid)
    frist_video_detail = get_video_detail_by_bvid(bvid)
    time_stamp = frist_video_detail.get("pubdate")
    return time_stamp


def get_video_bvid_by_number_and_mid(mid,number):
    """
    获取指定mid的第number个视频的bvid
    """
    retries = 0
    max_retries = 3
    while retries < max_retries:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {
                'http': proxy_url,
                'https': proxy_url
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
                "Referer": f"https://space.bilibili.com/{mid}/video",
            }
            params = {
                'mid': mid,
                'ps': 1,
                'pn': number,
                "keywords": "",
            }
            response = requests.get("https://api.bilibili.com/x/series/recArchivesByKeywords", headers=headers,
                                    params=params, proxies=proxies)
            logger.info(f"Response status code: {response.status_code}")

            archives = response.json().get("data").get("archives", [])
            print(response.json())
            response.close()

            if len(archives) > 0:
                return archives[0].get("bvid")
            return ""

        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1
            time.sleep(1)  # 失败后等待1秒再重试

        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            break


def get_first_video_bvid_by_mid(mid):
    """
    获取指定mid的第一个B站视频id
    """
    retries = 0
    max_retries = 3
    while retries < max_retries:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {
                'http': proxy_url,
                'https': proxy_url
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
                "Referer": f"https://space.bilibili.com/{mid}/video",
            }
            params = {
                'mid': mid,
                'ps': 1,
                'pn': get_videos_count_by_mid(mid),
                "keywords": "",
                # "orderby": "senddate",
            }
            response = requests.get("https://api.bilibili.com/x/series/recArchivesByKeywords", headers=headers,
                                    params=params, proxies=proxies)
            logger.info(f"Response status code: {response.status_code}")

            archives = response.json().get("data").get("archives", [])

            return archives[0].get("bvid")
        except requests.exceptions.ProxyError:
            logger.error("Proxy error, retrying...")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1

order_by_views = 'click'
order_by_danmaku = 'dm'
def get_videos_by_keyword_page_order(keyword,page,order):
    retries = 0
    max_retries = 3
    while True:
        proxy = get_random_proxy()
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}

            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Safari/537.36",
                "Referer": "https://www.bilibili.com",
            }

            params = {'search_type': "video", 'keyword': keyword, 'page': page, 'order': order}
            img_key, sub_key = getWbiKeys()
            signed_params = encWbi(params, img_key, sub_key)

            with requests.Session() as session:
                session.get("https://bilibili.com", headers=headers, timeout=5)
                response = session.get(
                    "https://api.bilibili.com/x/web-interface/wbi/search/type",
                    headers=headers,
                    params=signed_params,
                    proxies=proxies,
                )

            logger.info(f"Response status code: {response.status_code}")

            # 处理响应数据异常
            if response.status_code == 200:
                data = response.json()
                if data.get("data") and data["data"].get("result"):
                    return data["data"]["result"]
                logger.warning("API response structure unexpected")
                return []

            logger.warning(f"Non-200 status code: {response.status_code}")
            retries += 1


        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1

        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            break

    logger.error(f"Failed after {max_retries} attempts")
    return []


def get_top1000_videos_by_keyword_order(keyword,order):
    videos = []
    for page in range(1,51):
        videos.extend(get_videos_by_keyword_page_order(keyword,page,order))
    return videos


def get_top1000_videos_by_keyword_order_v2(keyword, order):
    videos = []

    # 使用线程池来并发执行任务
    with ThreadPoolExecutor(max_workers=15) as executor:
        # 提交任务到线程池
        futures = [executor.submit(get_videos_by_keyword_page_order, keyword, page, order) for page in range(1, 51)]

        # 等待所有任务完成并收集结果
        for future in as_completed(futures):
            try:
                videos.extend(future.result())
            except Exception as e:
                print(f"An error occurred: {e}")

    return videos


def get_top100_videos_by_keyword_order(keyword,order):
    videos = []
    for page in range(1,6):
        videos.extend(get_videos_by_keyword_page_order(keyword,page,order))

    return videos

def get_top100_videos_owner_mid_by_keyword_order(keyword,order):
    videos = get_top100_videos_by_keyword_order(keyword,order)
    authors_dict = {}
    i = 1
    for video in videos:
        if video == {} or video == None:
            continue
        if video.get("mid") == None:
            continue
        if video.get("author") == None:
            continue
        mid = video.get("mid")
        authors_dict[mid] = {
            "index": i,
            "mid" : video.get("mid"),
            "name" : video.get("author"),
        }
        i += 1
    return list(authors_dict.values())

def get_top1000_videos_owner_mid_by_keyword_order(keyword,order):
    videos = get_top1000_videos_by_keyword_order_v2(keyword,order)
    authors_dict = {}
    for video in videos:
        mid = video.get("mid")
        authors_dict[mid] = {
            "mid" : video.get("mid"),
            "name" : video.get("author"),
        }
    authors = list(authors_dict.values())
    # save_authors_by_keyword_order(keyword,order,authors)
    return authors

def get_up_detail_by_mid(mid):
    request_id = uuid.uuid4()
    data = get_up_card_data_by_mid(mid,request_id)
    print(data.get("card"))
    up_detail = {
        "uid" : mid,
        "avatar" : data.get("card").get("face"),
        "sign" : data.get("card").get("sign"),
        "nick_name" : data.get("card").get("name"),
        "ip" : "",
        "sex" : data.get("card").get("sex"),
        "fans" : data.get("card").get("fans"),
        "mcn" : "",
        "email" : "",
        "register_date" : get_register_timedate_by_mid_v2(mid),
        "link" : get_up_link_by_mid(mid),
    }
    return up_detail


def get_up_card_data_by_mid(mid,request_id):
    """
    获取指定mid的B站用户名片详情
    """
    retires = 0
    while retires < 3:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            params = {
                'mid': mid,
            }
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {
                'http': proxy_url,
                'https': proxy_url
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
            }
            response = requests.get("https://api.bilibili.com/x/web-interface/card", headers=headers, params=params,
                                    proxies=proxies)
            logger.info(f"Response status code: {response.status_code}")
            res = {
                "code" : response.status_code,
                "router" : "https://api.bilibili.com/x/web-interface/card",
                "params" : params,
                "data" : response.json(),
                "created_at" : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
            save_up_response_to_oss(mid,res,request_id)
            return response.json().get("data")

        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
            add_proxy_to_blacklist(proxy["ip"])
            retires += 1
            time.sleep(1)  # 失败后等待1秒再重试

        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            break



def get_up_space_data_by_mid(mid):
    """
    获取指定mid的B站用户空间详情
    """
    params = {
        'mid' : mid,
    }
    img_key,sub_key =getWbiKeys()
    signed_params = encWbi(params, img_key, sub_key)
    print(signed_params)
    proxy = get_random_proxy()
    logger.info(f"Using proxy: {proxy}")
    proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
    proxies = {
        'http': proxy_url,
        'https': proxy_url
    }
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Safari/537.36",
    }
    session = requests.Session()
    session.cookies.set("buvid3","12345")
    response = session.get("https://api.bilibili.com/x/space/wbi/acc/info", headers=headers, params=signed_params,proxies=proxies)
    logger.info(f"Response status code: {response.status_code}")
    return response.json()

def get_video_details_by_bvid_list(bvid_list):
    """
    获取指定bvid_list的视频详情
    """
    video_details = []
    for bvid in bvid_list:
        video_details.append(get_video_detail_by_bvid(bvid))
    return video_details



def get_video_details_by_bvid_list_v2(bvid_list):
    """
    获取指定bvid_list的视频详情
    """
    with concurrent.futures.ThreadPoolExecutor(max_workers=75) as executor:
        video_details = [
            detail
            for detail in executor.map(get_video_detail_by_bvid, bvid_list)
            if detail != {}
        ]
    return video_details

def get_video_data_by_bvid(bvid):
    retries = 0
    max_retries = 3
    while retries < max_retries:
        proxy = get_random_proxy()
        logger.info(f"Attempt {retries + 1}/{max_retries} with proxy: {proxy}")

        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            headers = {
                'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
                'X-UA': 'V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC',
                'Referer': "https://www.bilibili.com",
                # 'Origin' : 'https://space.bilibili.com'
            }

            params = {
                "bvid": bvid,
            }

            response = requests.get("https://api.bilibili.com/x/web-interface/view", headers=headers, params=params,proxies=proxies, timeout=4)
            res = {}

            # 处理响应数据异常
            if response.status_code == 200:
                data = response.json()
                if data.get("data"):
                    res["code"] = response.status_code
                    res["router"] = "https://api.bilibili.com/x/web-interface/view"
                    res["params"] = params
                    res["data"] = response.json()
                    res["created_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    return data["data"],res
                logger.warning("API response structure unexpected")
                return {},{}

            logger.warning(f"Non-200 status code: {response.status_code}")
            return {},{}

        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
            add_proxy_to_blacklist(proxy["ip"])
            retries += 1
            time.sleep(1)  # 失败后等待1秒再重试

        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            break

    logger.error(f"Failed after {max_retries} attempts")
    return {},{}

def get_video_link_by_bvid(bvid):
    return f"https://www.bilibili.com/video/{bvid}"

def time_stamp_to_datetime(time_stamp):
    """
    将时间戳转换为日期时间
    """
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time_stamp))

def get_video_detail_by_bvid(bvid):
    request_id = uuid.uuid4()
    data,video_response = get_video_data_by_bvid(bvid)
    if data == {}:
        return {}
    if data is None:
        return {}
    if data.get("title") is None:
        return {}
    if data.get("stat") is None:
        return {}
    if data.get("pubdate") is None:
        return {}
    if data.get("duration") is None:
        return {}
    video_detail = {
        "bvid" : bvid,
        "title" : data.get("title"),
        "pubdate" : time_stamp_to_datetime(data.get("pubdate")),
        "duration" : data.get("duration"),
        "view" :  data.get("stat").get("view"),
        "like" : data.get("stat").get("like"),
        "danmaku" : data.get("stat").get("danmaku"),
        "reply" : data.get("stat").get("reply"),
        "favorite" : data.get("stat").get("favorite"),
        "coin" : data.get("stat").get("coin"),
        "share" : data.get("stat").get("share"),
        "good" : 0, # 无
        "dislike" : 0, # dislike恒为0
        "video_link" : get_video_link_by_bvid(bvid)
    }
    response = {
        "video_response" : video_response,
    }
    # save_video_response_to_oss(bvid,response,request_id)
    return video_detail

SESSDATA = "e47e5c5a%2C1758012514%2C226c4%2A32CjCgKpONGrwaR3G7XDPoRYhMKB2Jk6uMD-0y1rh50AP8D8y0vJmPGOyi9Gg_0Lt7nxoSVmhJN1RIUWlDS3lIZjVPQnVFNDFoZi1CRlRpU3ZEV01JSk1pZTVxY25DUzQzS3FjUzBlTDNKRm5IY2oxa09RM3l6cVUzY3lhdnhnc0JDSGdNWnQ3SVdnIIEC"
bili_jct = "6d7e78fd47604f1e9a00516db22acdc9"

mixinKeyEncTab = [
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35, 27, 43, 5, 49,
    33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13, 37, 48, 7, 16, 24, 55, 40,
    61, 26, 17, 0, 1, 60, 51, 30, 4, 22, 25, 54, 21, 56, 59, 6, 63, 57, 62, 11,
    36, 20, 34, 44, 52
]

def getMixinKey(orig: str):
    '对 imgKey 和 subKey 进行字符顺序打乱编码'
    return reduce(lambda s, i: s + orig[i], mixinKeyEncTab, '')[:32]

def encWbi(params: dict, img_key: str, sub_key: str):
    '为请求参数进行 wbi 签名'
    mixin_key = getMixinKey(img_key + sub_key)
    curr_time = round(time.time())
    params['wts'] = curr_time                                   # 添加 wts 字段
    params = dict(sorted(params.items()))                       # 按照 key 重排参数
    # 过滤 value 中的 "!'()*" 字符
    params = {
        k : ''.join(filter(lambda chr: chr not in "!'()*", str(v)))
        for k, v
        in params.items()
    }
    query = urllib.parse.urlencode(params)                      # 序列化参数
    wbi_sign = hashlib.md5((query + mixin_key).encode()).hexdigest()    # 计算 w_rid
    params['w_rid'] = wbi_sign
    return params

def get_wbi_keys(session):
    """获取WBI签名所需的img_key和sub_key"""
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.3',
        'Referer': 'https://www.bilibili.com/'
    }
    url = "https://api.bilibili.com/x/web-interface/nav"
    response = session.get(url, headers=headers)
    response.raise_for_status()
    json_content = response.json()
    img_url: str = json_content['data']['wbi_img']['img_url']
    sub_url: str = json_content['data']['wbi_img']['sub_url']
    img_key = img_url.rsplit('/', 1)[1].split('.')[0]
    sub_key = sub_url.rsplit('/', 1)[1].split('.')[0]
    return img_key, sub_key

def getWbiKeys() -> tuple[str, str]:
    '获取最新的 img_key 和 sub_key'
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.3',
        'Referer': 'https://www.bilibili.com/'
    }
    resp = requests.get('https://api.bilibili.com/x/web-interface/nav', headers=headers)
    resp.raise_for_status()
    json_content = resp.json()
    img_url: str = json_content['data']['wbi_img']['img_url']
    sub_url: str = json_content['data']['wbi_img']['sub_url']
    img_key = img_url.rsplit('/', 1)[1].split('.')[0]
    sub_key = sub_url.rsplit('/', 1)[1].split('.')[0]
    return img_key, sub_key

def generate_wbi_sign(params, img_key, sub_key):
    """生成WBI签名（w_rid和wts）"""
    mixin_key = img_key + sub_key
    params = dict(sorted(params.items()))  # 参数按字典序排序
    params_str = urlencode(params)         # 转换为URL查询字符串
    wts = str(int(time.time()))            # 当前时间戳
    params_str += f"&wts={wts}"
    w_rid = hashlib.md5((params_str + mixin_key).encode()).hexdigest()
    return w_rid, wts

def get_bvid_by_mid_wbi(mid):
    session = requests.Session()
    session.cookies.update({
        "SESSDATA": SESSDATA,
        "bili_jct": bili_jct,
    })
    img_key,sub_key = getWbiKeys()
    logger.info(f"img_key: {img_key}, sub_key: {sub_key}")
    params = {
        'mid' : mid,
        'ps' : 1,
        'pn' : 2,
    }
    signed_params = encWbi(params, img_key, sub_key)
    query = urllib.parse.urlencode(signed_params)
    logger.info(f"Signed params: {signed_params}")
    logger.info(f"Query: {query}")

    proxy = get_random_proxy()
    logger.info(f"Using proxy: {proxy}")
    proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
    proxies = {
        'http': proxy_url,
        'https': proxy_url
    }
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
        "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
        "Referer" : f"https://space.bilibili.com/{mid}/video",
        # 'Origin' : 'https://space.bilibili.com'
    }


    response = session.get("https://api.bilibili.com/x/space/wbi/arc/search", headers=headers, params=params,proxies=proxies)
    logger.info(f"Response status code: {response.status_code}")
    return response.json()

def save_videos(mid,video_details):
    json_str = json.dumps(video_details, indent=4, ensure_ascii=False)
    dir_name = "./data/videos" + "/" + str(datetime.now().date())
    if not os.path.exists(dir_name):
        os.makedirs(dir_name)
    file_name = dir_name + "/" + str(mid) + ".json"
    with open(file_name, "w", encoding="utf-8") as f:
        f.write(json_str)

def save_video_response(bvid,response):
    json_str = json.dumps(response, indent=4, ensure_ascii=False)
    dir_name = "./data/responses" + "/" + "videos" + "/" + str(datetime.now().date())
    if not os.path.exists(dir_name):
        os.makedirs(dir_name)
    file_name = dir_name + "/" + str(bvid) + ".json"
    with open(file_name, "w", encoding="utf-8") as f:
        f.write(json_str)

def save_video_response_to_oss(bvid,response,request_id):
    with oss_lock:
        oss_manager.upload_video_response(THIS_REQUEST_TIME,request_id,bvid,response)
    logger.info("文件保存到:"+f"bilibili/posts/{THIS_REQUEST_TIME}/{request_id}/{bvid}.json")


def save_up_response(mid,response):
    json_str = json.dumps(response, indent=4, ensure_ascii=False)
    dir_name = "./data/responses" + "/" + "ups" + "/" + str(datetime.now().date())
    if not os.path.exists(dir_name):
        os.makedirs(dir_name)
    file_name = dir_name + "/" + str(mid) + ".json"
    with open(file_name, "w", encoding="utf-8") as f:
        f.write(json_str)

def save_up_response_to_oss(mid,response,request_id):
    with oss_lock:
        oss_manager.upload_user_response(THIS_REQUEST_TIME,request_id,mid,response)
    logger.info("文件保存到:"+f"bilibili/users/{THIS_REQUEST_TIME}/{request_id}/{mid}.json")


def save_authors_by_keyword_order(keyword,order,authors):
    json_str = json.dumps(authors, indent=4, ensure_ascii=False)
    dir_name = "./data/keyword_authors" + "/" + str(datetime.now().date())
    if not os.path.exists(dir_name):
        os.makedirs(dir_name)
    file_name = dir_name + "/" + str(keyword) + "_" + str(order) + ".json"
    with open(file_name, "w", encoding="utf-8") as f:
        f.write(json_str)

def get_hot_videos_by_pn_ps(pn,ps):
    """
    :param pn: 页码
    :param ps: 每页项数
    """
    retries = 0
    while retries < 3:
        try:
            proxy = get_random_proxy()
            logger.info(f"Using proxy: {proxy}")
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {
                'http': proxy_url,
                'https': proxy_url
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
                "Referer": f"https://space.bilibili.com",
            }
            params = {
                "ps": ps,
                "pn": pn,
            }
            response = requests.get("https://api.bilibili.com/x/web-interface/popular", headers=headers,
                                    params=params, proxies=proxies)
            logger.info(f"Response status code: {response.status_code}")
            return response.json().get("data")
        except ProxyError as e:
            logger.error(f"Proxy error: {e}")
            retries += 1
            time.sleep(1)



def get_top100_videos():
    retries = 0
    max_retries = 3
    while retries < max_retries:
        try:
            proxy = get_random_proxy()
            logger.info(f"Using proxy: {proxy}")
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {
                'http': proxy_url,
                'https': proxy_url
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                "X-UA": "V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC",
                "Referer": f"https://space.bilibili.com",
            }

            response = requests.get("https://api.bilibili.com/x/web-interface/ranking/v2", headers=headers,
                                    proxies=proxies)
            logger.info(f"Response status code: {response.status_code}")
            return response.json().get("data").get("list")
        except ProxyError as e:
            retries += 1
            logger.error(f"Proxy error: {e}")


def get_cid_list_by_bvid(bvid):
    retries = 0
    max_retries = 3
    while retries < max_retries:
        proxy = get_random_proxy()
        logger.info(f"Attempt {retries + 1}/{max_retries} with proxy: {proxy}")

        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            headers = {
                'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
                'X-UA': 'V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC',
                'Referer': "https://www.bilibili.com",
            }

            params = {
                "bvid": bvid,
            }
            response = requests.get("https://api.bilibili.com/x/player/pagelist", headers=headers,
                                    params=params, proxies=proxies)

            logger.info(f"Response status code: {response.status_code}")

            # 处理响应数据异常
            if response.status_code == 200:
                data = response.json()
                if data.get("data"):
                    page_list = data.get("data")
                    cid_list = []
                    for page in page_list:
                        cid_list.append(page.get("cid"))
                    return cid_list
                logger.warning("API response structure unexpected")
                return []

            logger.warning(f"Non-200 status code: {response.status_code}")
            return []

        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
            retries += 1
            add_proxy_to_blacklist(proxy["ip"])
            time.sleep(1)  # 失败后等待1秒再重试

        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            break

    logger.error(f"Failed after {max_retries} attempts")
    return []

def download_video_by_url(url):
    try:
        # 设置请求头，模拟浏览器访问（可选）
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
            "referer": "https://www.bilibili.com",
        }

        # 发送GET请求，stream=True启用流式下载
        response = requests.get(url, headers=headers, stream=True)
        response.raise_for_status()  # 检查请求是否成功
        save_path = "download_video"
        if not os.path.exists(save_path):
            os.makedirs(save_path)
        filename = "test.mp4"
        save_path = os.path.join(save_path, filename)

        # # 分块写入文件
        # with open(save_path, 'wb') as f:
        #     for chunk in response.iter_content():
        #         if chunk:  # 过滤保持连接的空白块
        #             f.write(chunk)
        total_size = int(response.headers.get('content-length', 0))
        progress_bar = tqdm(total=total_size, unit='B', unit_scale=True)
        with open(save_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=1024):
                if chunk:
                    f.write(chunk)
                    progress_bar.update(len(chunk))
        progress_bar.close()

        print(f"视频已保存到: {save_path}")
        return save_path

    except Exception as e:
        print(f"下载失败: {e}")
        return None


def get_video_url_720p(bvid):
    cid_list = get_cid_list_by_bvid(bvid)
    retries = 0
    max_retries = 3
    while retries < max_retries:
        proxy = get_random_proxy()
        logger.info(f"Attempt {retries + 1}/{max_retries} with proxy: {proxy}")

        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            headers = {
                'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
                'X-UA': 'V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC',
                'Referer': "https://www.bilibili.com",
            }

            params = {
                "bvid": bvid,
                "cid" : cid_list[0],
                "qn" : 64,#720p
            }
            session = requests.Session()
            session.get("https://www.bilibili.com")
            response = session.get("https://api.bilibili.com/x/player/wbi/playurl", headers=headers,
                                    params=params, proxies=proxies)

            logger.info(f"Response status code: {response.status_code}")

            # 处理响应数据异常
            if response.status_code == 200:
                data = response.json()
                if data.get("data"):
                    print(data)
                    return data.get("data").get("durl")[0].get("url")
                logger.warning("API response structure unexpected")
                return ""

            logger.warning(f"Non-200 status code: {response.status_code}")
            return ""

        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
            retries += 1
            add_proxy_to_blacklist(proxy["ip"])
            time.sleep(1)  # 失败后等待1秒再重试

        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            break

    logger.error(f"Failed after {max_retries} attempts")
    return ""


def get_video_tag_names_by_bvid(bvid):
    retries = 0
    max_retries = 3
    while retries < max_retries:
        proxy = get_random_proxy()
        logger.info(f"Attempt {retries + 1}/{max_retries} with proxy: {proxy}")

        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            headers = {
                'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
                'X-UA': 'V=1&PN=WebApp&LANG=zh_CN&VN_CODE=102&LOC=CN&PLT=PC&DS=Android&UID=3a96137e-5959-4314-b75c-720b7a719718&OS=Mac+OS&OSV=10.15.7&DT=PC',
                'Referer': "https://www.bilibili.com",
            }
            params = {
                "bvid": bvid,
            }
            response = requests.get("https://api.bilibili.com/x/tag/archive/tags", headers=headers,
                                        params=params,proxies=proxies )

            # logger.info(f"Response status code: {response.status_code}")

            # 处理响应数据异常
            if response.status_code == 200:
                data = response.json()
                if data.get("data"):
                    tags = response.json().get("data")
                    tag_names = ""
                    res = {
                        "code": response.status_code,
                        "router": "https://api.bilibili.com/x/tag/archive/tags",
                        "params": params,
                        "data": response.json(),
                        "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    }
                    for tag in tags:
                        tag_names += tag.get("tag_name") + ","
                    tag_names = tag_names[:-1]
                    return tag_names, res
                logger.warning("API response structure unexpected")
                return {}

            logger.warning(f"Non-200 status code: {response.status_code}")
            return {}

        except (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__}): {str(e)}")
            retries += 1
            add_proxy_to_blacklist(proxy["ip"])
            time.sleep(1)  # 失败后等待1秒再重试

        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            break

    logger.error(f"Failed after {max_retries} attempts")
    return {}



def save_up_detail(mid,up_detail):
    json_str = json.dumps(up_detail, indent=4, ensure_ascii=False)
    dir_name = "./data/ups" + "/" + datetime.now().strftime("%Y-%m-%d")
    if not os.path.exists(dir_name):
        os.makedirs(dir_name)
    file_name = dir_name + "/" + str(mid) + ".json"
    with open(file_name, "w", encoding="utf-8") as f:
        f.write(json_str)

def get_all_videos_by_mid(mid):
    bvid_list = get_all_bvid_list_by_mid(mid)
    video_details = get_video_details_by_bvid_list(bvid_list)
    return video_details

def get_all_videos_by_mid_v2(mid):
    bvid_list = get_all_bvid_list_by_mid_v2(mid)
    video_details = get_video_details_by_bvid_list_v2(bvid_list)
    for video_detail in video_details:
        video_detail["uid"] = mid
    return video_details



def task_up_list():
    sheet_up_list = config.get("sheet_up_list")
    spreadsheet_token = config.get("spreadsheet_token")
    app_id = config.get("app_id")
    app_serect = config.get("app_serect")
    access_token = feishu_api.get_aenant_access_token(app_id,app_serect)
    start = 2
    end = 100
    up_list = feishu_api.get_up_list_by_range(access_token,spreadsheet_token,sheet_up_list,start,end)
    while len(up_list) > 0:
        print(up_list)
        for row in up_list:
            mid = row["mid"]
            if row["state"] == "ok":
                logger.info(f"Up {mid} has been scraped, skipping...")
                continue
            logger.info(f"Starting to get up detail,mid:{mid}")
            up_detail = get_up_detail_by_mid(mid)
            insert_bilibili_user_detail(up_detail)
            logger.info(f"Starting to get videos for up {mid}")
            video_details = get_all_videos_by_mid_v2(mid)
            insert_bilibili_video_details_v2(video_details,up_detail)
            feishu_api.update_state_by_rowId(access_token,spreadsheet_token,sheet_up_list,row["row_id"],THIS_REQUEST_TIME)
            time.sleep(3)
        start = end + 1
        end = end + 100
        up_list = feishu_api.get_up_list_by_range(access_token,spreadsheet_token,sheet_up_list,start, end)

sheet_keyword_list = config.get("sheet_keyword_list")
node_token = config.get("node_token")
app_id = config.get("app_id")
app_serect = config.get("app_serect")
access_token = feishu_api.get_aenant_access_token(app_id,app_serect)
app_token = get_app_token(access_token, node_token)
FEISHU_UPDATE_INTERVAL = 5 * 60
FEISHU_LOCK = threading.Lock()

def update_feishu_token():
    global access_token
    global app_token
    while True:
        time.sleep(FEISHU_UPDATE_INTERVAL)
        try:
            with FEISHU_LOCK:
                access_token = feishu_api.get_aenant_access_token(app_id, app_serect)
                app_token = get_app_token(access_token, node_token)
            logger.info("Feishu Token updated")
        except Exception as e:
            logger.error(f"更新Feishu token时出错: {e}")



THIS_UPDATE_KEYWORD_NUM = 0
THIS_UPDATE_CREATOR_NUM = 0
THIS_UPDATE_VIDEO_NUM = 0

def get_authors(authors):
    author_list = []
    creator_id_list = get_creators_by_dt()
    for author in authors:
        if str(author["mid"]) in creator_id_list:
            continue
        author_list.append(author)
    return author_list


def task_keyword_list_v2():
    global ALL_TRINO_TIME
    global THIS_UPDATE_KEYWORD_NUM
    global THIS_UPDATE_CREATOR_NUM
    global THIS_UPDATE_VIDEO_NUM
    start = 2
    end = 100
    keyword_list = feishu_api.get_keyword_list_by_range_v2(access_token, app_token, sheet_keyword_list, start, end)
    if len(keyword_list) == 0:
        logger.info("没有需要查询的关键词")
        return
    while len(keyword_list) > 0:
        THIS_UPDATE_KEYWORD_NUM += len(keyword_list)
        print(keyword_list)
        for row in keyword_list:
            keyword = row["keyword"]
            logger.info(f"正在查询: {keyword}")
            author_list = get_top100_videos_owner_mid_by_keyword_order(keyword, order_by_views)
            print(author_list)
            authors = get_authors(author_list)
            logger.info(f"需要查询 {len(authors)} 个作者")
            THIS_UPDATE_CREATOR_NUM  += len(authors)
            print(authors)
            index = 1
            for author in authors:
                mid = author["mid"]
                logger.info(f"正在查询第{index}个作者...... {index}/{len(authors)}")
                index = index + 1
                logger.info(f"Starting to get up detail,mid:{mid}")
                up_detail = get_up_detail_by_mid(mid)
                logger.info("用户信息查询完毕，上传数据库......")
                start = time.time()
                insert_bilibili_user_detail(up_detail)
                ALL_TRINO_TIME += time.time() - start
                logger.info(f"Starting to get videos for up {mid}")
                video_details = get_all_videos_by_mid_v2(mid)
                logger.info("视频列表查询完毕，上传数据库......")
                start = time.time()
                insert_bilibili_video_details_v2(video_details, up_detail)
                THIS_UPDATE_VIDEO_NUM  += len(video_details)
                ALL_TRINO_TIME += time.time() - start
            logger.info(f"Keyword : {keyword} Done.")
            feishu_api.update_time_by_rowId(access_token, app_token, sheet_keyword_list, row["row_id"],THIS_UPDATE_TIME)
        start = end + 1
        end = end + 100
        keyword_list = feishu_api.get_key_list_by_range(access_token, app_token, sheet_keyword_list, start, end)




oss_manager = OSSManager(get_token())
oss_lock = threading.Lock()
OSS_MANAGER_UPDATE_INTERVAL = 5 * 60

def update_oss_manager():
    global oss_manager
    while not STOP_EVENT.is_set():
        time.sleep(OSS_MANAGER_UPDATE_INTERVAL)
        if STOP_EVENT.is_set():
            break
        try:
            token = get_token()
            with oss_lock:
                oss_manager = OSSManager(token)
            logger.info("OSS manager updated")
        except Exception as e:
            logger.error(f"更新OSS manager时出错: {e}")
    logger.info("OSS manager update thread stopped")

THIS_REQUEST_TIME = str(datetime.now().date()) + "-" +str(int(time.time()))

THIS_UPDATE_TIME = str(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

ALL_TRINO_TIME = 0.0

def main():
    # 启动后台线程，定期更新oss
    oss_manager_update_thread = threading.Thread(target=update_oss_manager, daemon=True)
    oss_manager_update_thread.start()

    feishu_token_update_thread = threading.Thread(target=update_feishu_token, daemon=True)
    feishu_token_update_thread.start()

    task_keyword_list_v2()



ISOK = False
def critical_script():
    global ISOK
    ISOK = True
    print("🚀 脚本开始执行")
    time.sleep(60)
    print("✅ 脚本执行完成，准备退出进程")
    os._exit(0)  # 强制退出整个容器（包括 FastAPI）


def launch_script():
    thread = threading.Thread(target=critical_script)
    thread.daemon = True
    thread.start()

router = APIRouter()

LOCK = False

@router.post("/invoke")
async def invoke_api():
    global LOCK
    if LOCK:
        message = f"❌ 脚本执行失败\n开始时间：{THIS_UPDATE_TIME}\n当前时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n错误信息：脚本正在执行中，稍后再试"
        sendToFeishu(message)
        return {"message": "脚本正在执行中，请稍后再试"}

    now = time.perf_counter()
    print("🚀 脚本开始执行")
    LOCK  = True
    message = f"🚀 脚本开始执行\n当前时间：{THIS_UPDATE_TIME}"
    sendToFeishu(message)
    retries = 0
    error = ""
    while retries < 3:
        try:
            await asyncio.to_thread(main)
            message = f"✅ 脚本执行完成\n开始时间：{THIS_UPDATE_TIME}\n当前时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n本次执行更新了{THIS_UPDATE_CREATOR_NUM}个作者，{THIS_UPDATE_VIDEO_NUM}个作品\n耗时：{time.perf_counter() - now}秒,上传数据库总用时：{ALL_TRINO_TIME}秒"
            print(message)
            sendToFeishu(message)
            return
        except Exception as e:
            error = str(e)
            print(error)
            retries += 1
        finally:
            LOCK = False

    message = f"❌ 脚本执行失败\n开始时间：{THIS_UPDATE_TIME}\n当前时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n耗时：{time.perf_counter() - now}秒\n错误信息：{error}"
    print(message)
    sendToFeishu(message)


@router.get("/health")
def health():
    return {"status": "ok","ISOK" : THIS_REQUEST_TIME}

@asynccontextmanager
async def lifespan(app: FastAPI):
    delete_lock("lock:scrawler:bilibili_scrawler")
    print("Starting FastAPI application...")
    yield
    print("FastAPI application closed.")

app = FastAPI(lifespan=lifespan)
app.include_router(router,tags=["CG-F2503003-cron"])

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=80)

