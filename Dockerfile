FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common ./common
COPY stream ./stream
COPY batch ./batch
COPY collectors ./collectors
COPY config ./config
CMD ["python", "-m", "stream.stage1_enrich"]