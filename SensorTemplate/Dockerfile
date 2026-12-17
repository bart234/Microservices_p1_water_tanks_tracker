FROM python:3.12-slim
WORKDIR /app
COPY ./requirements.txt ./       
RUN pip install --no-cache-dir -r requirements.txt
COPY . ./sensorTemplate
ENTRYPOINT ["python","-u","-m","sensorTemplate.worker"]
# CMD ["python","-u","-m","sensorTemplate.worker","-stream","-interval","15","-model","pump_m1","-showlogs"]
#it will copy info /app/requirments 