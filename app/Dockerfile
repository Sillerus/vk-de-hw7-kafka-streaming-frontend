FROM python:3.11-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENV PYTHONPATH=/work/repo/app PYTHONUNBUFFERED=1
WORKDIR /work/repo
