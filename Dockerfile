FROM lilith-registry-vpc.cn-shanghai.cr.aliyuncs.com/tsh-ad/python:3.11

ENV PYTHONDONTWRITEBYTECODE 1
ENV PYTHONUNBUFFERED 1

WORKDIR /app

ENV TZ=Asia/Shanghai

COPY requirements.txt .
RUN pip install --progress-bar off -U pip setuptools wheel -i https://pypi.tuna.tsinghua.edu.cn/simple --timeout 60
RUN pip install --progress-bar off --no-cache-dir -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple --timeout 180

COPY . .

CMD ["python","bilibili_scrawler.py"]