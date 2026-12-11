from fastapi import FastAPI,Body
from ServiceTelemetryCollector.api.routers import telemetry
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from aiokafka import AIOKafkaProducer
from ServiceTelemetryCollector.settings.kafka_in_out import kafka_out_cfg,KAFKA_EVENT_HUB_CONNECTION_STRING

@asynccontextmanager
async def lifespan(app: FastAPI):
    producer_kwargs = {'bootstrap_servers' : kafka_out_cfg['KAFKA_PRODUCER_CONFIG']['bootstrap_servers'],
                       "connections_max_idle_ms": kafka_out_cfg['KAFKA_PRODUCER_CONFIG']['connections_max_idle_ms']}
    
    if KAFKA_EVENT_HUB_CONNECTION_STRING:
        print("Log Kafka consumer set for: Azure")       
        import ssl
        ssl_context = ssl.create_default_context()
        
        producer_kwargs.update({
            "security_protocol":    kafka_out_cfg['KAFKA_PRODUCER_CONFIG']["security_protocol"],
            "sasl_mechanism":       kafka_out_cfg['KAFKA_PRODUCER_CONFIG']["sasl_mechanism"],
            "sasl_plain_username":  kafka_out_cfg['KAFKA_PRODUCER_CONFIG']["sasl_username"],
            "sasl_plain_password":  kafka_out_cfg['KAFKA_PRODUCER_CONFIG']["sasl_password"],
            "ssl_context":          ssl_context
        })

    producer = AIOKafkaProducer(**producer_kwargs)
    try:
        await producer.start()
        app.state.producer = producer
        yield
    except Exception as e:
        print(f"ERROR: Kafka producer startup/runtime error: {type(e).__name__}: {e}")
        raise
    finally:
        await producer.stop()  


app = FastAPI(lifespan=lifespan)
app.include_router(telemetry.router)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # change if not in development
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

               
@app.get("/")
def main():
    return {"msg":"ServiceTelemetryCollector"}