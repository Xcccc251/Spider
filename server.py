import asyncio
import time
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import FastAPI, APIRouter, Depends

from bilibili_scrawler import task_bilibili, THIS_UPDATE_CREATOR_NUM, THIS_UPDATE_VIDEO_NUM, ALL_TRINO_TIME_BILIBILI
from douyin_scrawler import task_douyin, THIS_UPDATE_CREATOR_NUM_DY, THIS_UPDATE_VIDEO_NUM_DY
from feishu_api import sendToFeishu
from redis_util import delete_lock
from bilibili_scrawler import THIS_UPDATE_TIME, THIS_REQUEST_TIME

ISOK = False

router = APIRouter()

LOCK = False


async def bilibili_t(now):
    await asyncio.to_thread(task_bilibili)
    message = f"✅ BiliBili脚本执行完成\n开始时间：{THIS_UPDATE_TIME}\n当前时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n本次执行更新了{THIS_UPDATE_CREATOR_NUM}个作者，{THIS_UPDATE_VIDEO_NUM}个作品\n耗时：{time.perf_counter() - now}秒,上传数据库总用时：{ALL_TRINO_TIME_BILIBILI}秒"
    print(message)
    sendToFeishu(message)

async def douyin_t(now):
    await asyncio.to_thread(task_douyin)
    message = f"✅ DouYin脚本执行完成\n开始时间：{THIS_UPDATE_TIME}\n当前时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n本次执行更新了{THIS_UPDATE_CREATOR_NUM_DY}个作者，{THIS_UPDATE_VIDEO_NUM_DY}个作品\n耗时：{time.perf_counter() - now}秒"
    print(message)
    sendToFeishu(message)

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
    retries = 0
    error = ""
    while retries < 3:
        try:
            message = f"🚀 BiliBili脚本开始执行\n当前时间：{THIS_UPDATE_TIME}"
            sendToFeishu(message)
            await bilibili_t(now)
            now = time.perf_counter()
            message = f"🚀 DouYin脚本开始执行\n当前时间：{THIS_UPDATE_TIME}"
            sendToFeishu(message)
            await douyin_t(now)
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