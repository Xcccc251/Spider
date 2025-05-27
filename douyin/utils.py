import sys
import os

# 获取当前文件所在目录的父目录（即项目根目录）
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.append(project_root)

import requests
import yaml
import time
import random
from douyin.abogus import ABogus as AB
from urllib.parse import urlencode, quote
from pydantic import BaseModel, Field


class BogusManager:
    @classmethod
    def ab_model_2_endpoint(cls, params: dict, user_agent: str) -> str:
        if not isinstance(params, dict):
            raise TypeError("参数必须是字典类型")

        try:
            ab_value = AB().get_value(params, )
        except Exception as e:
            raise RuntimeError("生成A-Bogus失败: {0})".format(e))

        return quote(ab_value, safe='')

class BaseRequestModel(BaseModel):
    aid: str = "6383"
    channel: str = "channel_pc_web"
    pc_client_type: int = 1
    version_code: str = "190500"
    version_name: str = "19.5.0"
    cookie_enabled: str = "true"
    screen_width: int = 1920
    screen_height: int = 1080
    browser_language: str = "zh-CN"
    browser_platform: str = "Win32"
    browser_name: str = "Chrome"
    browser_version: str = "130.0.0.0"
    browser_online: str = "true"
    engine_name: str = "Blink"
    engine_version: str = "130.0.0.0"
    os_name: str = "Windows"
    os_version: str = "10"
    cpu_core_num: int = 12
    device_memory: int = 8
    platform: str = "PC"
    downlink: str = "10"
    effective_type: str = "4g"
    from_user_page: str = "1"
    locate_query: str = "false"
    need_time_list: str = "1"
    pc_libra_divert: str = "Windows"
    publish_video_strategy_type: str = "2"
    round_trip_time: str = "0"
    show_live_replay_strategy: str = "1"
    time_list_query: str = "0"
    whale_cut_token: str = ""
    update_version_code: str = "170400"
    webid : str = "7490893657928926735"



class PostDetail(BaseRequestModel):
    aweme_id: str


def gen_verify_fp() -> str:
    """
    生成verifyFp 与 s_v_web_id (Generate verifyFp)
    """
    base_str = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    t = len(base_str)
    milliseconds = int(round(time.time() * 1000))
    base36 = ""
    while milliseconds > 0:
        remainder = milliseconds % 36
        if remainder < 10:
            base36 = str(remainder) + base36
        else:
            base36 = chr(ord("a") + remainder - 10) + base36
        milliseconds = int(milliseconds / 36)
    r = base36
    o = [""] * 36
    o[8] = o[13] = o[18] = o[23] = "_"
    o[14] = "4"

    for i in range(36):
        if not o[i]:
            n = 0 or int(random.random() * t)
            if i == 19:
                n = 3 & n | 8
            o[i] = base_str[n]

    return "verify_" + r + "_" + "".join(o)

def gen_s_v_web_id() -> str:
    return gen_verify_fp()











with open(f"./douyin/douyin_config.yaml", "r", encoding="utf-8") as f:
    config = yaml.safe_load(f)
# def main():
#     proxy = get_random_proxy()
#     proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
#     proxies = {'http': proxy_url, 'https': proxy_url}
#     logger.info(f"Using proxy: {proxy}")
#
#     aweme_id = '7494335111656115491'
#     params = PostDetail(aweme_id=aweme_id)
#     UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/90.0.4430.212 Safari/537.36"
#     kwargs = get_douyin_headers()
#     headers = kwargs["headers"]
#     params_dict = params.dict()
#     params_dict['msToken'] = ''
#     a_bogus = BogusManager.ab_model_2_endpoint(params_dict, UA)
#     url = f"https://www.douyin.com/aweme/v1/web/aweme/detail/?{urlencode(params_dict)}&a_bogus={a_bogus}"
#     update_cookies()
#     # headers["Cookie"] = COOKIES
#     response = requests.get(url,headers = headers,proxies=proxies)
#     print(url)
#     print(response.status_code)
#     print(response.json())

def get_douyin_headers():
    douyin_config = config["TokenManager"]["douyin"]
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


#
# if __name__ == '__main__':
#     main()