# Image unique pour tous les microservices Python (monorepo) :
# chaque conteneur lance un module différent (voir "command" dans docker-compose.yml).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

# Utilisateur non-root
RUN useradd --create-home --uid 10001 market
USER market

EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --retries=5 \
  CMD python -c "import urllib.request,sys; urllib.request.urlopen('http://localhost:8000/health', timeout=2)" || exit 1
CMD ["uvicorn", "orders_svc.main:app", "--host", "0.0.0.0", "--port", "8000"]
