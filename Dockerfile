# One WATER site. Built once, run as every site (compose.yaml says which).
FROM python:3.13-slim

# iproute2 gives tc, for the link delays; the site itself runs as the unprivileged "water" user
RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin water

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY water ./water
RUN pip install --no-cache-dir ".[api]"

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
EXPOSE 8000
ENTRYPOINT ["python", "-m", "water.node"]
