FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir fastapi==0.112.2 uvicorn==0.30.6

COPY docker/mock-api/app.py /app/app.py

EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
