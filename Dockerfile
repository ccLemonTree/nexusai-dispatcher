FROM registry.cn-hangzhou.aliyuncs.com/lemontree_images/python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir \
        --index-url https://mirrors.aliyun.com/pypi/simple/ \
        -r requirements.txt \
 && find /usr/local/lib/python3.12/site-packages/aiokafka -name "*.so" -delete

COPY dispatcher ./dispatcher
COPY dispatcher_main.py .

CMD ["python", "dispatcher_main.py"]
