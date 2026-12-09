# One image for every node: the directory and all six peers run the same code,
# started with a different command and environment (see docker-compose.yml).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Dependencies first: this layer stays cached until requirements.txt changes.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY napster ./napster

EXPOSE 8000

# Exec form: python is PID 1 and receives SIGTERM from `docker stop` directly,
# so the peer can shut down gracefully (finish responses, tell the directory it left).
CMD ["python", "-m", "napster.peer"]
