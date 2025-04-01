FROM python:3.11-slim

WORKDIR /app

ENV TZ=Asia/Shanghai
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

RUN sed -i 's/deb.debian.org/mirrors.aliyun.com/g' /etc/apt/sources.list && \
    sed -i 's/security.debian.org/mirrors.aliyun.com/g' /etc/apt/sources.list \

RUN apt-get update && apt-get install -y \
    vim \
    procps \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /app/data/bilibili_scrawler && chmod 777 /app/data/bilibili_scrawler
RUN mkdir -p /app/data/responses && chmod 777 /app/data/responses
RUN mkdir -p /app/data/ups && chmod 777 /app/data/ups
RUN mkdir -p /app/data/videos && chmod 777 /app/data/videos

RUN pip config set global.index-url https://mirrors.aliyun.com/pypi/simple/ && \
    pip config set install.trusted-host mirrors.aliyun.com

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bilibili_scrawler.py .
COPY config.yaml .
COPY feishu_api.py .
COPY oss.py .
COPY trino_client.py .


VOLUME ["/app/data"]

ENV PYTHONUNBUFFERED=1

CMD ["tail", "-f", "/dev/null"]