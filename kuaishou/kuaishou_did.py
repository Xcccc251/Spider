import sys
import os

# 获取当前文件所在目录的父目录（即项目根目录）
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.append(project_root)

from concurrent.futures import ThreadPoolExecutor
from queue import Queue
import threading
from DrissionPage import ChromiumPage, ChromiumOptions
import time,random
import numpy as np
from common.start import get_random_proxy_ks, logger
# def identify_gap(bg, cut,bg_disp_width):
#     bg_img = cv2.imread(bg)  # 背景图片
#     _, bg_actual_width, _ = bg_img.shape
#     cut_img = cv2.imread(cut)  # 缺口图片
#     # 识别图片边缘
#     bg_edge = cv2.Canny(bg_img, 100, 200)
#     cut_edge = cv2.Canny(cut_img, 100, 200)
#     # 转换图片格式
#     bg_pic = cv2.cvtColor(bg_edge, cv2.COLOR_GRAY2RGB)
#     cut_pic = cv2.cvtColor(cut_edge, cv2.COLOR_GRAY2RGB)
#     # 边缘匹配
#     matrix = cv2.matchTemplate(bg_pic, cut_pic, cv2.TM_CCOEFF_NORMED)
#     matrix_copy = matrix.copy()
#     # 从匹配度前三的点里随便选一个符合规范的
#     top_values = []
#     top_locs = []

#     for _ in range(3):  # 找到前三个最大值
#         (minVal, maxVal, minLoc, maxLoc) = cv2.minMaxLoc(matrix_copy)
#         top_values.append(maxVal)
#         top_locs.append(maxLoc)
#         matrix_copy[maxLoc[1], maxLoc[0]] = -999  # 假设不会出现
#     # min_val, max_val, min_loc, max_loc = cv2.minMaxLoc(matrix)  # 寻找最优匹配
#     for i in [coor[0]*bg_disp_width/bg_actual_width for coor in top_locs]:
#         if i >150:
#             return i
#     return None


def ease_out_quad(x):
    return 1 - (1 - x) * (1 - x)

def ease_out_quart(x):
    return 1 - pow(1 - x, 4)

def ease_out_expo(x):
    if x == 1:
        return 1
    else:
        return 1 - pow(2, -10 * x)

def get_tracks_2(distance, seconds=1, ease_func=ease_out_quart):
    tracks = [0]
    offsets = [0]
    for t in np.arange(0.0, seconds, 0.1):
        ease = ease_func
        offset = round(ease(t / seconds) * distance)
        tracks.append(offset - offsets[-1])
        offsets.append(offset)

    return tracks
# bg='bg-img.png'
# slider='slider-img.png'

# co = ChromiumOptions()
# co.headless()
# co.set_argument('--disable-gpu')
# co.set_argument("--disable-blink-features=AutomationControlled")
# co.set_user_agent(
#     'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36')
# co.set_argument('--charset=UTF-8')  # 设置编码为 UTF-8
# co.incognito(True)
# page = ChromiumPage(addr_or_opts=co)
# page.clear_cache()

# page.get('https://www.kuaishou.com/?isHome=1')
# print(page.cookies())
# time.sleep(5)
# if '<iframe' in page.html:
#     print('需要滑动验证码')
#     iframe = page.get_frame(1)
#     container=iframe('@class:image-container')
#     slider_btn = iframe('@class=slider-btn')
#     disp_width=float(container.style('width').replace('px','').strip())
#     iframe('@class=bg-img').save(name=bg,rename=False)
#     slider_ele=iframe('@class=slider-img')
#     slide_offset=float(slider_ele.style('left').replace('px','').strip())
#     slider_ele.save(name=slider,rename=False)
#     print(disp_width,slide_offset)
#     distance=round(identify_gap(bg, slider,disp_width) - slide_offset)
#     track=get_tracks_2(distance,1,ease_out_quad)
#     print(f'在页面上x轴实际要拖动：{distance}')
#     print('track',track)
#     page.actions.hold(slider_btn)
#     for t in track:
#         page.actions.move(t,random.randint(-5, 5))
#         time.sleep(0.01)
#     page.listen.start('kSecretApiVerify')
#     page.actions.release()
#     captcha_rsp = page.listen.wait()
#     captcha_res=captcha_rsp.response.body
#     if captcha_res['desc']=='ok':
#         #成功
#         pass
#     print(captcha_res)
#     page.listen.stop()
#     # 阻塞用
#     while True:
#         time.sleep(60)

# page.close()
# page.quit()
def init_browser():
    """初始化独立浏览器配置"""
    co = ChromiumOptions().auto_port()
    # co.headless()
    co.set_argument('--no-sandbox')  # 无沙盒模式
    co.set_argument('--disable-gpu')
    co.set_argument('--headless=new')  # 无界面系统添加
    co.set_argument("--disable-blink-features=AutomationControlled")
    co.set_user_agent(
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36')
    co.set_argument('--charset=UTF-8')  # 设置编码为 UTF-8
    co.incognito(True)
    return ChromiumPage(addr_or_opts=co)

def fetch_single_did(browser):
    """单个获取任务"""
    try:
        browser.clear_cache()
        browser.get("https://www.kuaishou.com/?isHome=1")
        time.sleep(5)
        cookies = browser.cookies()
        for data in cookies:
            if data['name'] == 'did':
                return data['value']
        return None
    finally:
        browser.close()  # 关闭当前实例
        # browser.quit()

def concurrent_get_dids():
    """并发获取多个did"""
    results = []
    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = []    

        for i in range(5):
            browser = init_browser()  # 每个任务独立实例
            futures.append(executor.submit(fetch_single_did, browser))
            # futures.append(executor.submit(get_new_did))
        
        
        for future in futures:
            if (did := future.result()):
                results.append(did)
    return results


did_cd_lock = threading.Lock()
DID_CD = 3
DIDS_IN_CD = []
def add_did_to_cd(did):
    """
    did冷却
    
    """
    with did_cd_lock:
        DIDS_IN_CD.append(did)
    logger.warning(f"did: {did} 进入冷却")

    # 创建定时任务，在一段时间后从cdlist中移除
    def remove_from_cdlist():
        time.sleep(DID_CD)
        with did_cd_lock:
            if did in DIDS_IN_CD:
                DIDS_IN_CD.remove(did)
                logger.info(f"did: {did} 冷却完毕")

    # 启动后台线程处理黑名单超时
    threading.Thread(target=remove_from_cdlist, daemon=True).start()


DID_LOCK = threading.Lock()
DIDS = []
def get_dids():
    global DIDS
    with DID_LOCK:
        logger.info("正在更新did......")
        DIDS = concurrent_get_dids()
        logger.info(f"did更新成功:{DIDS}")

def get_random_did():
    with DID_LOCK:
        available_dids = [did for did in DIDS if did not in DIDS_IN_CD]
        if len(available_dids) == 0:
            logger.info("DID池无可用DID...")
            did = random.choice(DIDS)
            return did
        did = random.choice(available_dids)
        return did



# proxy = get_random_proxy_ks()
# logger.info(f"Using proxy: {proxy}")
# proxy_url = f"http://{proxy['ip']}:{proxy['port']}"
COOKIES = 'kpf=PC_WEB; clientid=3; didv=1746698858104; kwpsecproductname=PCLive; kwfv1=PnGU+9+Y8008S+nH0U+0mjPf8fP08f+98f+nLlwnrIP9P9G98YPf8jPBQSweS0+nr9G0mD8B+fP/L98/qlPe4f8ecM8ecA+/pYPn+0G9Hl+9P7P/8jw/zDwBcEwnGMwePA8/SS8/8jw/ql+fLEPeGhw/r9+ApDP0SfPnHhGnbYPnG=; _bl_uid=8tm4OaUgu08wn5gaFkXtq3hlqbdn; userId=3707378086; kuaishou.server.webday7_st=ChprdWFpc2hvdS5zZXJ2ZXIud2ViZGF5Ny5zdBKwAYWmakoUtiSlBqIphWvcshKYL6zX9aEmSoAVGTI6aRasO-HAulX92Ttb8RLK2e2fbdYpmsbZr74QIo46f9jCN_7Roc-sXEZewDGpJwz5jJ3Ze5r4flI9IsxZ7_0Uscil_-NliniZ3sgShBJvbisMEMy1u2_w4RepGpqekOruEf2_844YPeDvATVStLPQtN-YsBJ1DP4KKkUrddVOhpCh5JwFBnoxBrvNHZg8HtZLXenNGhJMg8a21uCwhwxScQ4lMeUhFTYiIOH1Og-cdwQQUX-niTQWWmh8KYEd-hUqXpu_eOicNw8nKAUwAQ; kuaishou.server.webday7_ph=326f66847d37cec00a33a5eba0285899aee2; kpn=KUAISHOU_VISION; path=/; domain=.kuaishou.com;'
co = ChromiumOptions()
co.headless()
# co.set_proxy(proxy_url)
co.set_argument('--no-sandbox')  # 无沙盒模式
co.set_argument('--disable-gpu')
co.set_argument('--disable-dev-shm-usage')
co.set_argument('--headless=new')  # 无界面系统添加
co.set_argument("--disable-blink-features=AutomationControlled")
co.set_user_agent(
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36')
co.set_argument('--charset=UTF-8')  # 设置编码为 UTF-8
co.incognito(True)
page = ChromiumPage(addr_or_opts=co)
def get_new_did():
    retries = 0
    while retries < 3:
        try:

            # co = ChromiumOptions().auto_port()
            # # co.headless()
            # co.set_proxy(proxy_url)
            # co.set_argument('--no-sandbox')  # 无沙盒模式
            # co.set_argument('--disable-gpu')
            # co.set_argument('--headless=new')  # 无界面系统添加
            # co.set_argument("--disable-blink-features=AutomationControlled")
            # co.set_user_agent(
            #         'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36')
            # co.set_argument('--charset=UTF-8')  # 设置编码为 UTF-8
            # co.incognito(True)
            # page = ChromiumPage(addr_or_opts=co)
            # page.set.cookies(cookies)
                
            page.clear_cache()
            page.get("https://m.kuaishou.com/")
            time.sleep(5)
            page.get("https://m.kuaishou.com/")

            cookies = page.cookies()
            # page.close()
            # page.quit()

            for data in cookies:
                if data['name'] == 'did':
                    print(f"did : {data['value']}")
                    return data['value']
            return ""
        except  Exception as e:
            logger.error(f"Error: {e}")
            retries += 1
            time.sleep(1)



class FIFOProcessor:
    def __init__(self):
        self.did_queue = Queue()
        self.did_wait_queue = Queue()
    
    def add_did(self,did):
        logger.info(f"did: {did} 添加到队列,当前队列大小：{self.did_queue.qsize()}")
        self.did_queue.put(did)
    
    def pop_did(self):
        did = self.did_queue.get()
        logger.info(f"did: {did} 从队列中取出,当前队列大小：{self.did_queue.qsize()}")
        return did

    def add_did_ex(self,did_ex):
        self.did_wait_queue.put(did_ex)


    def pop_did_ex(self):
        did_ex = self.did_wait_queue.get()
        return did_ex
    