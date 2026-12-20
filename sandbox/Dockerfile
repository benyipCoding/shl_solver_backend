FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DEBIAN_FRONTEND=noninteractive

# Install Node.js, npm, Java (OpenJDK), and Go from standard Debian repositories.
# Zero dependency on ghcr.io/engineer-man/piston or GitHub Releases at runtime.
RUN apt-get update && apt-get install -y --no-install-recommends \
    tini \
    nodejs \
    npm \
    default-jdk-headless \
    golang-go \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Install lightweight TypeScript runner (tsx) and sandbox API server deps
RUN npm install -g tsx typescript && npm cache clean --force
RUN pip install --no-cache-dir fastapi uvicorn

# Run everything as a non-root user for isolation
RUN useradd -m -u 10001 sandbox
WORKDIR /sandbox
COPY server.py /sandbox/server.py
RUN chown -R sandbox:sandbox /sandbox

USER sandbox
EXPOSE 2000

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "2000"]
