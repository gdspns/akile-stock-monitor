FROM mcr.microsoft.com/playwright/python:v1.51.0-noble
WORKDIR /app
RUN pip install --no-cache-dir playwright==1.51.0
COPY monitor.py app.py test_mail.py test_monitor.py ./
RUN mkdir -p /data
ENV PORT=8080 PYTHONUNBUFFERED=1 STATE_FILE=/app/data/state.json
EXPOSE 8080
CMD ["python","app.py"]
