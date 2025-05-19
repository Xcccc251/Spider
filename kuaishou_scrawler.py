import random
import threading
import time
from urllib.parse import urlparse, parse_qs

import requests
from DrissionPage._configs.chromium_options import ChromiumOptions
from DrissionPage._pages.chromium_page import ChromiumPage
from requests.exceptions import ProxyError, Timeout, SSLError

import feishu_api
from feishu_api import get_keyword_list_by_range_kuaishou
from start import get_random_proxy, logger, config, get_random_proxy_ks


def get_cookies():
    logger.info("Update Cookies ...")
    global COOKIES
    options = ChromiumOptions()
    options.headless()
    options.set_user_agent("Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36")
    options.set_argument('--disable-blink-features=AutomationControlled')

    dp = ChromiumPage(addr_or_opts=options)
    dp.clear_cache()
    # dp.get("https://www.kuaishou.com/")

    # dp.get("https://livev.m.chenzhongtech.com/fw/live/KPL704668133?fid=0&cc=share_wxms&followRefer=151&shareMethod=CARD&kpn=GAME_ZONE&subBiz=LIVE_STEARM_OUTSIDE&shareId=17006290026928&shareToken=X-5EcwumOXxng1uv&shareMode=APP&originShareId=17006290026928&shareObjectId=web_pc&shareUrlOpened=0&timestamp=1655866833281")
    dp.get("https://www.kuaishou.com/")
    time.sleep(3)
    # dp.get("https://www.kuaishou.com/")
    # dp.get("https://livev.m.chenzhongtech.com/fw/live/KPL704668133?fid=0&cc=share_wxms&followRefer=151&shareMethod=CARD&kpn=GAME_ZONE&subBiz=LIVE_STEARM_OUTSIDE&shareId=17006290026928&shareToken=X-5EcwumOXxng1uv&shareMode=APP&originShareId=17006290026928&shareObjectId=web_pc&shareUrlOpened=0&timestamp=1655866833281")

    runCookies = ""
    for data in dp.cookies():
        if data['name'] == 'did':
            print(f"did:{data['value']}")
        runCookies += data['name'] + "=" + data['value'] + "; "

    return runCookies


def get_posts_by_keyword(keyword):
    post_list = []
    cursor = 0
    while len(post_list) < 50:
        retries = 0
        while retries < 3:
            proxy = get_random_proxy()
            logger.info(f"Using proxy: {proxy}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                url = "https://www.kuaishou.com/graphql"
                json = {
                    "operationName": "visionSearchPhoto",
                    "query": "fragment photoContent on PhotoEntity {\n  __typename\n  id\n  duration\n  caption\n  originCaption\n  likeCount\n  viewCount\n  commentCount\n  realLikeCount\n  coverUrl\n  photoUrl\n  photoH265Url\n  manifest\n  manifestH265\n  videoResource\n  coverUrls {\n    url\n    __typename\n  }\n  timestamp\n  expTag\n  animatedCoverUrl\n  distance\n  videoRatio\n  liked\n  stereoType\n  profileUserTopPhoto\n  musicBlocked\n  riskTagContent\n  riskTagUrl\n}\n\nfragment recoPhotoFragment on recoPhotoEntity {\n  __typename\n  id\n  duration\n  caption\n  originCaption\n  likeCount\n  viewCount\n  commentCount\n  realLikeCount\n  coverUrl\n  photoUrl\n  photoH265Url\n  manifest\n  manifestH265\n  videoResource\n  coverUrls {\n    url\n    __typename\n  }\n  timestamp\n  expTag\n  animatedCoverUrl\n  distance\n  videoRatio\n  liked\n  stereoType\n  profileUserTopPhoto\n  musicBlocked\n  riskTagContent\n  riskTagUrl\n}\n\nfragment feedContent on Feed {\n  type\n  author {\n    id\n    name\n    headerUrl\n    following\n    headerUrls {\n      url\n      __typename\n    }\n    __typename\n  }\n  photo {\n    ...photoContent\n    ...recoPhotoFragment\n    __typename\n  }\n  canAddComment\n  llsid\n  status\n  currentPcursor\n  tags {\n    type\n    name\n    __typename\n  }\n  __typename\n}\n\nquery visionSearchPhoto($keyword: String, $pcursor: String, $searchSessionId: String, $page: String, $webPageArea: String) {\n  visionSearchPhoto(keyword: $keyword, pcursor: $pcursor, searchSessionId: $searchSessionId, page: $page, webPageArea: $webPageArea) {\n    result\n    llsid\n    webPageArea\n    feeds {\n      ...feedContent\n      __typename\n    }\n    searchSessionId\n    pcursor\n    aladdinBanner {\n      imgUrl\n      link\n      __typename\n    }\n    __typename\n  }\n}\n",
                    "variables": {
                        "keyword": keyword,
                        "page": "search",
                        "pcursor": f"{cursor}",
                    }
                }
                headers = {
                    "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
                }

                cookies = {
                    'kpf': 'PC_WEB',
                    'clientid': '3',
                    'kpn': 'KUAISHOU_VISION',
                }
                with DID_LOCK:
                    cookies['did'] = DID

                response = requests.post(url, json=json, proxies=proxies, cookies=cookies, headers=headers, timeout=4)
                logger.info(f"Response status code: {response.status_code}")
                for post in response.json()["data"]["visionSearchPhoto"]["feeds"]:
                    cur_post = {
                        "kuaishou_user_id": post["author"]["id"],
                        "kuaishou_user_name": post["author"]["name"],
                        "title": post["photo"]["caption"],
                    }
                    post_list.append(cur_post)
                print(len(post_list))
                break
            except  (ProxyError, ConnectionError, Timeout, SSLError) as e:
                logger.warning(f"Proxy connection failed ({type(e).__name__})")
                retries += 1
                time.sleep(1)  # 失败后等待1秒再重试
        cursor += 1

    return post_list


def get_posts_by_kuaishou_id(kuaishou_id):
    post_list = []
    while len(post_list) < 500:
        retries = 0
        while retries < 3:
            proxy = get_random_proxy()
            logger.info(f"Using proxy: {proxy}")
            try:
                proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
                proxies = {'http': proxy_url, 'https': proxy_url}
                url = "https://www.kuaishou.com/graphql"
                json = {
                    "operationName": "visionProfilePhotoList",
                    "query": "fragment photoContent on PhotoEntity {\n  __typename\n  id\n  duration\n  caption\n  originCaption\n  likeCount\n  viewCount\n  commentCount\n  realLikeCount\n  coverUrl\n  photoUrl\n  photoH265Url\n  manifest\n  manifestH265\n  videoResource\n  coverUrls {\n    url\n    __typename\n  }\n  timestamp\n  expTag\n  animatedCoverUrl\n  distance\n  videoRatio\n  liked\n  stereoType\n  profileUserTopPhoto\n  musicBlocked\n  riskTagContent\n  riskTagUrl\n}\n\nfragment recoPhotoFragment on recoPhotoEntity {\n  __typename\n  id\n  duration\n  caption\n  originCaption\n  likeCount\n  viewCount\n  commentCount\n  realLikeCount\n  coverUrl\n  photoUrl\n  photoH265Url\n  manifest\n  manifestH265\n  videoResource\n  coverUrls {\n    url\n    __typename\n  }\n  timestamp\n  expTag\n  animatedCoverUrl\n  distance\n  videoRatio\n  liked\n  stereoType\n  profileUserTopPhoto\n  musicBlocked\n  riskTagContent\n  riskTagUrl\n}\n\nfragment feedContentWithLiveInfo on Feed {\n  type\n  author {\n    id\n    name\n    headerUrl\n    following\n    livingInfo\n    headerUrls {\n      url\n      __typename\n    }\n    __typename\n  }\n  photo {\n    ...photoContent\n    ...recoPhotoFragment\n    __typename\n  }\n  canAddComment\n  llsid\n  status\n  currentPcursor\n  tags {\n    type\n    name\n    __typename\n  }\n  __typename\n}\n\nquery visionProfilePhotoList($pcursor: String, $userId: String, $page: String, $webPageArea: String) {\n  visionProfilePhotoList(pcursor: $pcursor, userId: $userId, page: $page, webPageArea: $webPageArea) {\n    result\n    llsid\n    webPageArea\n    feeds {\n      ...feedContentWithLiveInfo\n      __typename\n    }\n    hostName\n    pcursor\n    __typename\n  }\n}\n",
                    "variables": {
                        "userId": kuaishou_id,
                        "page": "profile",
                        "pcursor": "1.745999306596E12",
                    }
                }
                headers = {
                    "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
                    "Origin": "https://www.kuaishou.com",
                    "Referer": "https://www.kuaishou.com/profile/3xg4aiatqqyqyxa",
                }

                cookies = {
                    'kpf': 'PC_WEB',
                    'clientid': '3',
                    'kpn': 'KUAISHOU_VISION',
                }
                with DID_LOCK:
                    cookies['did'] = DID
                response = requests.post(url, json=json, proxies=proxies, cookies=cookies, headers=headers, timeout=4)
                print(response.json())
                logger.info(f"Response status code: {response.status_code}")
                for post in response.json()["data"]["visionProfilePhotoList"]["feeds"]:
                    cur_post = {
                        "kuaishou_user_id": post["author"]["id"],
                        "kuaishou_user_name": post["author"]["name"],
                        "title": post["photo"]["caption"],
                    }
                    post_list.append(cur_post)
                print(len(post_list))
                break
            except  (ProxyError, ConnectionError, Timeout, SSLError) as e:
                logger.warning(f"Proxy connection failed ({type(e).__name__})")
                retries += 1
                time.sleep(1)  # 失败后等待1秒再重试



def get_user_info_by_kuaishou_id(kuaishou_id):
    retries = 0
    while retries < 3:
        proxy = get_random_proxy_ks()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            url = "https://www.kuaishou.com/graphql"
            json = {
                "operationName": "visionProfile",
                "query": "query visionProfile($userId: String) {\n  visionProfile(userId: $userId) {\n    result\n    hostName\n    userProfile {\n      ownerCount {\n        fan\n        photo\n        follow\n        photo_public\n        __typename\n      }\n      profile {\n        gender\n        user_name\n        user_id\n        headurl\n        user_text\n        user_profile_bg_url\n        __typename\n      }\n      isFollowing\n      livingInfo\n      __typename\n    }\n    __typename\n  }\n}\n",
                "variables": {
                    "userId": kuaishou_id
                }
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
            }

            cookies = {
                'kpf': 'PC_WEB',
                'clientid': '3',
                'kpn': 'KUAISHOU_VISION',
            }
            with DID_LOCK:
                cookies['did'] = "web_2c899358e0ef99b8ce4dad6ab4449f23"

            response = requests.post(url, json=json, proxies=proxies, cookies=cookies, headers=headers, timeout=4)
            logger.info(f"Response status code: {response.status_code}")
            print(response.json())
            break
        except  (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__})")
            retries += 1
            time.sleep(1)  # 失败后等待1秒再重试
        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}", exc_info=True)
            retries += 1
            time.sleep(3)


sheet_keyword_list_kuaishou = "3c5lV4"
node_token = config.get("node_token")
app_id = config.get("app_id")
app_serect = config.get("app_serect")
access_token = feishu_api.get_aenant_access_token(app_id,app_serect)
app_token = feishu_api.get_app_token(access_token, node_token)
FEISHU_UPDATE_INTERVAL = 5 * 60
FEISHU_LOCK = threading.Lock()

STOP_THREAD = False
def update_feishu_token():
    logger.info("Kuaishou爬虫飞书Token后台更新线程启动")
    global access_token
    global app_token
    while not STOP_THREAD:
        try:
            with FEISHU_LOCK:
                access_token = feishu_api.get_aenant_access_token(app_id, app_serect)
                app_token = feishu_api.get_app_token(access_token, node_token)
            logger.info("Feishu Token updated")
            time.sleep(FEISHU_UPDATE_INTERVAL)
        except Exception as e:
            logger.error(f"更新Feishu token时出错: {e}")

DID = ""
DID_LOCK = threading.Lock()

def get_new_did():
    co = ChromiumOptions()
    co.headless()
    co.set_argument('--disable-gpu')
    co.set_argument("--disable-blink-features=AutomationControlled")
    co.set_user_agent(
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36')
    co.set_argument('--charset=UTF-8')  # 设置编码为 UTF-8
    co.incognito(True)
    page = ChromiumPage(addr_or_opts=co)
    page.clear_cache()

    page.get('https://www.kuaishou.com/?isHome=1')
    time.sleep(5)

    cookies = page.cookies()

    page.close()
    page.quit()

    for data in cookies:
        if data['name'] == 'did':
            print(f"did:{data['value']}")
            did = data['value']
            if is_valid_did(did):
                return did
            return ""

    print("did not found")
    return ""

UPDATE_DID_TIME = 90

def update_did():
    global DID
    logger.info("Kuaishou爬虫did更新线程启动")
    while not STOP_THREAD:
        time.sleep(UPDATE_DID_TIME)
        with DID_LOCK:
            logger.info("正在更新did......")
            DID = get_new_did()
            while DID == "":
                time.sleep(10)
                DID = get_new_did()
            logger.info("did更新成功")
    logger.info("DID update thread stopped")


def thread_update():
    global DID
    with DID_LOCK:
        logger.info("正在更新did......")
        DID = get_new_did()
        while DID == "":
            time.sleep(10)
            DID = get_new_did()
        logger.info("did更新成功")

    update_did_thread = threading.Thread(target=update_did,daemon=True)
    update_did_thread.start()




def is_valid_did(did):
    retries = 0
    while retries < 3:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            url = "https://www.kuaishou.com/graphql"
            json = {
                "operationName": "visionSearchPhoto",
                "query": "fragment photoContent on PhotoEntity {\n  __typename\n  id\n  duration\n  caption\n  originCaption\n  likeCount\n  viewCount\n  commentCount\n  realLikeCount\n  coverUrl\n  photoUrl\n  photoH265Url\n  manifest\n  manifestH265\n  videoResource\n  coverUrls {\n    url\n    __typename\n  }\n  timestamp\n  expTag\n  animatedCoverUrl\n  distance\n  videoRatio\n  liked\n  stereoType\n  profileUserTopPhoto\n  musicBlocked\n  riskTagContent\n  riskTagUrl\n}\n\nfragment recoPhotoFragment on recoPhotoEntity {\n  __typename\n  id\n  duration\n  caption\n  originCaption\n  likeCount\n  viewCount\n  commentCount\n  realLikeCount\n  coverUrl\n  photoUrl\n  photoH265Url\n  manifest\n  manifestH265\n  videoResource\n  coverUrls {\n    url\n    __typename\n  }\n  timestamp\n  expTag\n  animatedCoverUrl\n  distance\n  videoRatio\n  liked\n  stereoType\n  profileUserTopPhoto\n  musicBlocked\n  riskTagContent\n  riskTagUrl\n}\n\nfragment feedContent on Feed {\n  type\n  author {\n    id\n    name\n    headerUrl\n    following\n    headerUrls {\n      url\n      __typename\n    }\n    __typename\n  }\n  photo {\n    ...photoContent\n    ...recoPhotoFragment\n    __typename\n  }\n  canAddComment\n  llsid\n  status\n  currentPcursor\n  tags {\n    type\n    name\n    __typename\n  }\n  __typename\n}\n\nquery visionSearchPhoto($keyword: String, $pcursor: String, $searchSessionId: String, $page: String, $webPageArea: String) {\n  visionSearchPhoto(keyword: $keyword, pcursor: $pcursor, searchSessionId: $searchSessionId, page: $page, webPageArea: $webPageArea) {\n    result\n    llsid\n    webPageArea\n    feeds {\n      ...feedContent\n      __typename\n    }\n    searchSessionId\n    pcursor\n    aladdinBanner {\n      imgUrl\n      link\n      __typename\n    }\n    __typename\n  }\n}\n",
                "variables": {
                    "keyword": "无畏契约",
                    "page": "search",
                    "pcursor": "0",
                }
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
            }

            cookies = {
                'did': did,
                'kpf': 'PC_WEB',
                'clientid': '3',
                'kpn': 'KUAISHOU_VISION',
            }

            response = requests.post(url, json=json, proxies=proxies, cookies=cookies, headers=headers, timeout=4)
            logger.info(f"Response status code: {response.status_code}")
            if response.json()["data"]["visionSearchPhoto"]:
                logger.info(f"did:{did} 有效")
                return True

        except  (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__})")
            retries += 1
            time.sleep(1)  # 失败后等待1秒再重试
        except Exception as e:
            logger.error(f"Unexpected error: {type(e).__name__}", exc_info=True)
            logger.error(f"did测试失败，正在重试......")
            retries += 1
            time.sleep(1)
    logger.error(f"did:{did} 无效")
    return False



def get_captcha_url(did):
    retries = 0
    while retries < 3:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            url = "https://www.kuaishou.com/graphql"
            json = {
                "operationName": "visionSearchPhoto",
                "query": "fragment photoContent on PhotoEntity {\n  __typename\n  id\n  duration\n  caption\n  originCaption\n  likeCount\n  viewCount\n  commentCount\n  realLikeCount\n  coverUrl\n  photoUrl\n  photoH265Url\n  manifest\n  manifestH265\n  videoResource\n  coverUrls {\n    url\n    __typename\n  }\n  timestamp\n  expTag\n  animatedCoverUrl\n  distance\n  videoRatio\n  liked\n  stereoType\n  profileUserTopPhoto\n  musicBlocked\n  riskTagContent\n  riskTagUrl\n}\n\nfragment recoPhotoFragment on recoPhotoEntity {\n  __typename\n  id\n  duration\n  caption\n  originCaption\n  likeCount\n  viewCount\n  commentCount\n  realLikeCount\n  coverUrl\n  photoUrl\n  photoH265Url\n  manifest\n  manifestH265\n  videoResource\n  coverUrls {\n    url\n    __typename\n  }\n  timestamp\n  expTag\n  animatedCoverUrl\n  distance\n  videoRatio\n  liked\n  stereoType\n  profileUserTopPhoto\n  musicBlocked\n  riskTagContent\n  riskTagUrl\n}\n\nfragment feedContent on Feed {\n  type\n  author {\n    id\n    name\n    headerUrl\n    following\n    headerUrls {\n      url\n      __typename\n    }\n    __typename\n  }\n  photo {\n    ...photoContent\n    ...recoPhotoFragment\n    __typename\n  }\n  canAddComment\n  llsid\n  status\n  currentPcursor\n  tags {\n    type\n    name\n    __typename\n  }\n  __typename\n}\n\nquery visionSearchPhoto($keyword: String, $pcursor: String, $searchSessionId: String, $page: String, $webPageArea: String) {\n  visionSearchPhoto(keyword: $keyword, pcursor: $pcursor, searchSessionId: $searchSessionId, page: $page, webPageArea: $webPageArea) {\n    result\n    llsid\n    webPageArea\n    feeds {\n      ...feedContent\n      __typename\n    }\n    searchSessionId\n    pcursor\n    aladdinBanner {\n      imgUrl\n      link\n      __typename\n    }\n    __typename\n  }\n}\n",
                "variables": {
                    "keyword": "英雄联盟",
                    "page": "search",
                    "pcursor": "0",
                }
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
            }

            cookies = {
                'did': did,
                'kpf': 'PC_WEB',
                'clientid': '3',
                'kpn': 'KUAISHOU_VISION',
            }

            response = requests.post(url, json=json, proxies=proxies, cookies=cookies, headers=headers, timeout=4)
            print(response.json())
            return response.json()["data"]["url"]

        except  (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__})")
            retries += 1
            time.sleep(1)  # 失败后等待1秒再重试
    return ""


def extract_captcha_session(url):
    """
    从给定的URL中提取captchaSession参数

    参数:
        url (str): 包含captchaSession的URL字符串

    返回:
        str: 提取到的captchaSession值，如果未找到则返回None
    """
    try:
        # 解析URL
        parsed_url = urlparse(url)
        # 获取查询参数部分
        query_params = parse_qs(parsed_url.query)
        # 获取captchaSession参数
        captcha_session = query_params.get('captchaSession', [None])[0]
        return captcha_session
    except Exception as e:
        print(f"提取captchaSession时出错: {e}")
        return None


def get_captcha_config(did):
    captcha_url = get_captcha_url(did)
    print(captcha_url)
    captcha_session = extract_captcha_session(captcha_url)
    print(captcha_session)

    retries = 0
    while retries < 3:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            url = "https://captcha.zt.kuaishou.com/rest/zt/captcha/sliding/config"
            data = {
                "captchaSession": captcha_session,
            }
            headers = {
                "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
            }
            cookies = {
                'did': did,
                'kpf': 'PC_WEB',
                'clientid': '3',
                'kpn': 'KUAISHOU_VISION',
            }
            response = requests.post(url, data=data, proxies=proxies, cookies=cookies, headers=headers, timeout=4)
            print(response.json())
            return response.json()
        except  (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__})")
            retries += 1
            time.sleep(1)

def slide_did(verifyParam):
    retries = 0
    while retries < 3:
        proxy = get_random_proxy()
        logger.info(f"Using proxy: {proxy}")
        try:
            proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
            proxies = {'http': proxy_url, 'https': proxy_url}
            url = "https://captcha.zt.kuaishou.com/rest/zt/captcha/sliding/kSecretApiVerify"
            json = {"verifyParam":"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"}
            headers = {
                "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-G981B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Mobile Safari/537.36",
            }
            # cookies = {
            #     'did': did,
            #     'kpf': 'PC_WEB',
            #     'clientid': '3',
            #     'kpn': 'KUAISHOU_VISION',
            # }
            response = requests.post(url, json=json, proxies=proxies,  headers=headers, timeout=4)
            print(response.json())
            return response.json()
        except  (ProxyError, ConnectionError, Timeout, SSLError) as e:
            logger.warning(f"Proxy connection failed ({type(e).__name__})")
            retries += 1
            time.sleep(1)


def kuaishou_task():
    global STOP_THREAD
    thread_update()
    get_user_info_by_kuaishou_id("3x6s6niqx5xs3k4")
    # print(get_posts_by_keyword("三角洲"))

    STOP_THREAD = True


if __name__ == "__main__":
    get_user_info_by_kuaishou_id("3x6s6niqx5xs3k4")

