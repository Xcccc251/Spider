from DrissionPage import ChromiumPage, ChromiumOptions
import time,cv2,random
import numpy as np
def identify_gap(bg, cut,bg_disp_width):
    bg_img = cv2.imread(bg)  # 背景图片
    _, bg_actual_width, _ = bg_img.shape
    cut_img = cv2.imread(cut)  # 缺口图片
    # 识别图片边缘
    bg_edge = cv2.Canny(bg_img, 100, 200)
    cut_edge = cv2.Canny(cut_img, 100, 200)
    # 转换图片格式
    bg_pic = cv2.cvtColor(bg_edge, cv2.COLOR_GRAY2RGB)
    cut_pic = cv2.cvtColor(cut_edge, cv2.COLOR_GRAY2RGB)
    # 边缘匹配
    matrix = cv2.matchTemplate(bg_pic, cut_pic, cv2.TM_CCOEFF_NORMED)
    matrix_copy = matrix.copy()
    # 从匹配度前三的点里随便选一个符合规范的
    top_values = []
    top_locs = []

    for _ in range(3):  # 找到前三个最大值
        (minVal, maxVal, minLoc, maxLoc) = cv2.minMaxLoc(matrix_copy)
        top_values.append(maxVal)
        top_locs.append(maxLoc)
        matrix_copy[maxLoc[1], maxLoc[0]] = -999  # 假设不会出现
    # min_val, max_val, min_loc, max_loc = cv2.minMaxLoc(matrix)  # 寻找最优匹配
    for i in [coor[0]*bg_disp_width/bg_actual_width for coor in top_locs]:
        if i >150:
            return i
    return None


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
bg='bg-img.png'
slider='slider-img.png'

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
print(page.cookies())
time.sleep(5)
if '<iframe' in page.html:
    print('需要滑动验证码')
    iframe = page.get_frame(1)
    container=iframe('@class:image-container')
    slider_btn = iframe('@class=slider-btn')
    disp_width=float(container.style('width').replace('px','').strip())
    iframe('@class=bg-img').save(name=bg,rename=False)
    slider_ele=iframe('@class=slider-img')
    slide_offset=float(slider_ele.style('left').replace('px','').strip())
    slider_ele.save(name=slider,rename=False)
    print(disp_width,slide_offset)
    distance=round(identify_gap(bg, slider,disp_width) - slide_offset)
    track=get_tracks_2(distance,1,ease_out_quad)
    print(f'在页面上x轴实际要拖动：{distance}')
    print('track',track)
    page.actions.hold(slider_btn)
    for t in track:
        page.actions.move(t,random.randint(-5, 5))
        time.sleep(0.01)
    page.listen.start('kSecretApiVerify')
    page.actions.release()
    captcha_rsp = page.listen.wait()
    captcha_res=captcha_rsp.response.body
    if captcha_res['desc']=='ok':
        #成功
        pass
    print(captcha_res)
    page.listen.stop()
    # 阻塞用
    while True:
        time.sleep(60)

page.close()
page.quit()
