FROM python:3.13.4-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt \
    && useradd --uid 10001 --user-group --create-home --shell /usr/sbin/nologin workload

COPY run.py definition.json /app/
USER 10001:10001

ENTRYPOINT ["python", "/app/run.py"]
CMD ["--parameters", "/run/parameters.json", "--output-dir", "/output"]
