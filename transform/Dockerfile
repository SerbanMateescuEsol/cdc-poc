FROM python:3.12-slim

WORKDIR /app
COPY transform/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY transform/transform.py .

CMD ["python", "-u", "transform.py"]
