FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir \
    --index-url https://pypi.tuna.tsinghua.edu.cn/simple \
    --trusted-host pypi.tuna.tsinghua.edu.cn \
    --timeout 120 \
    --retries 10 \
    -r requirements.txt

COPY export.py .

ENV OUTPUT_DIR=/data
ENV TABLE=shipments

CMD ["python", "export.py"]