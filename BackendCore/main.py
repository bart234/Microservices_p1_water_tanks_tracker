from fastapi import FastAPI, Body
from BackendCore.models.base import Base
from BackendCore.api.routers import tank_path,pumps_and_devices,data_preparation,data_telemetry
from BackendCore.settings.kafka_in_out import kafka_in_cfg,KAFKA_EVENT_HUB_CONNECTION_STRING
from contextlib import asynccontextmanager
import asyncio,json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from aiokafka import AIOKafkaConsumer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession,async_sessionmaker


from BackendCore.settings.db_setting import DATABASE_URL
from sqlalchemy.ext.asyncio import create_async_engine
def prepare_app(db_conn_string,
                enable_kafka:bool =True,
                test_engine:bool=False)-> FastAPI:
    ''' it return yield so have tobe use in context manager
    '''
    

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        kafka_task = None
        #DB part:
        app.state.engine = create_async_engine(db_conn_string, echo=True)

        #prepared because sqllight do not ahve 'schemats' and will crash because of lack of 'raw' schema        
        if test_engine:
            app.state.engine.sync_engine.update_execution_options(schema_translate_map={"raw": None})


        app.state.session_factory = async_sessionmaker(app.state.engine,
                                                        class_=AsyncSession,
                                                        expire_on_commit=False,)

        #create raw schema in db before create all launched 
        async with app.state.engine.begin() as conn:
            #required for sqlight - which do not maitain psql schemas
            if not test_engine:
                await conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw"))
            await conn.run_sync(Base.metadata.create_all)

        #Kafka part:
        #async function will run function consume_kafka_callbacks as backgound
        #consume_kafka_callbacks - will listen in background on desired topics
        if enable_kafka:
            kafka_task =asyncio.create_task(consume_kafka_callbacks())
        try:
            yield
        finally:
            if kafka_task is not None:
                kafka_task.cancel()
                try:
                    await kafka_task
                except asyncio.CancelledError:
                    print("Kafka client is going to close")
            await app.state.engine.dispose()

    app = FastAPI(lifespan=lifespan)
    app.include_router(tank_path.router)
    app.include_router(pumps_and_devices.router)
    app.include_router(data_preparation.router)
    app.include_router(data_telemetry.router)

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],  # change if not in development
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],)

    return app

app = prepare_app(DATABASE_URL)

#list of active connection from browsers to that server, required  for
#where to send logs
active_connections: list[WebSocket] = []

def get_from_headers(msg,element_to_get)-> str:
    try:
        header_dict ={k: v.decode('utf-8') for k,v in msg.headers()}
        return header_dict.get(element_to_get)
    except:
        return None
                
@app.get("/")
def main():
    return {"msg":"bob"}


#that endpoint expected to have websocket conenction,
#if browser does - it will add that conenciton to list
#where kafka's mssage will be distributed 
@app.websocket("/ws/logs")
async def websocket_endpoint(websocket: WebSocket):
    '''Long frgotten, will be use soon. 
       First glance to endpoint which should print logs.
    '''
    await websocket.accept()
    active_connections.append(websocket)
    try:
        while True:
            await websocket.receive_text() # Utrzymuje połączenie, ignoruje przychodzące wiadomości z frontu
    except WebSocketDisconnect:
        active_connections.remove(websocket)

async def consume_kafka_callbacks():
    '''Long frgotten, will be use soon.
    Kafka consumer (topic:front_api_return_msg) 
    Designed for websocket endpoint which should print logs on browser screen.
    '''
    consumer = None
    try:      
        topics_list =  kafka_in_cfg['KAFKA_TOPIC_CONSUMER'] if isinstance(kafka_in_cfg['KAFKA_TOPIC_CONSUMER'], list) else [kafka_in_cfg['KAFKA_TOPIC_CONSUMER']]
        consumer_kwargs = {
            "bootstrap_servers":    kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["bootstrap.servers"],
            "group_id":             kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["group.id"],
            "auto_offset_reset":    kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["auto.offset.reset"]
        }

        if KAFKA_EVENT_HUB_CONNECTION_STRING:
            print("Log Kafka consumer set for: Azure")       
            import ssl
            ssl_context = ssl.create_default_context()
            
            consumer_kwargs.update({
                "security_protocol":    kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["security.protocol"],
                "sasl_mechanism":       kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["sasl.mechanism"],
                "sasl_plain_username":  kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["sasl.username"],
                "sasl_plain_password":  kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["sasl.password"],
                "ssl_context":          ssl_context
            })
        else:
            print("Log Kafka consumer set for: other systems")  

        consumer = AIOKafkaConsumer(*topics_list,**consumer_kwargs)
        print("Log: kafka conenction starts..")
        await consumer.start()        
        print("Log: Kafka connection success.Consumer started")

        #it sit inbackground and if any msg appear from expected topic
        async for msg in consumer:
            in_data= msg.value.decode("utf-8")  
            data = json.loads(in_data)

            #msg.headers  (("item",b'324234234'),("item",b'324234234'))
            header_dict ={a:b.decode("utf-8") for a,b in msg.headers}
            
            print(f"Log [{header_dict['corr_id']}][{header_dict['action_id']}][{data['tank_tag']}]: Main to front:{msg.value.decode('utf-8')}",flush=True)

            # /ws/logs have list about conencted browsers
            #and loop will send every browser msg from kafka
            for connection in active_connections:
                try:
                    asyncio.create_task(connection.send_json(data))
                except Exception:
                    pass

    except Exception as e:
        print(f"Log: Kafka error during data gathering from services: {e}", flush=True)
    finally:
        if consumer:
            await consumer.stop()