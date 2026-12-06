FROM python:3.12-slim
WORKDIR /app
COPY ./requirements.txt ./       
RUN pip install --no-cache-dir -r requirements.txt
COPY . ./ServiceTelemetryCollector
CMD ["uvicorn","ServiceTelemetryCollector.main:app","--host","0.0.0.0","--port","80","--reload","--no-access-log"]
#it will copy info /app/requirments 