FROM lilith-registry-vpc.cn-shanghai.cr.aliyuncs.com/tsh-ad/python:3.11

ENV PYTHONDONTWRITEBYTECODE 1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

ENV TZ=Asia/Shanghai
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

RUN mkdir -p /app/data/bilibili_scrawler && chmod 777 /app/data/bilibili_scrawler
RUN mkdir -p /app/data/responses && chmod 777 /app/data/responses
RUN mkdir -p /app/data/ups && chmod 777 /app/data/ups
RUN mkdir -p /app/data/videos && chmod 777 /app/data/videos

COPY requirements.txt .
RUN pip install --progress-bar off -U pip setuptools wheel -i https://pypi.tuna.tsinghua.edu.cn/simple --timeout 60
RUN pip install --progress-bar off --no-cache-dir -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple --timeout 180

COPY bilibili_scrawler.py .
COPY config.yaml .
COPY feishu_api.py .
COPY oss.py .
COPY trino_client.py .

VOLUME ["/app/data"]

CMD ["python","bilibili_scrawler.py"]