from fastapi import FastAPI,HTTPException,APIRouter,Request, Body
from ServiceTelemetryCollector.models.models_pydantic_structures.pump_models_all import *
from ServiceTelemetryCollector.models.models_pydantic_structures.pump_model_template import PumpTelemetryTemplate
from ServiceTelemetryCollector.models.models_pydantic_structures.raw_telemetry_incoming import RawTelemetry_IN
import datetime,uuid,json, asyncio, re
from ServiceTelemetryCollector.settings.kafka_in_out import kafka_out_cfg
from ServiceTelemetryCollector.settings.api_setting import DETAILED_LOGS
router = APIRouter(prefix='/api',tags=['api'])

#main function:
#recive data by httpx, validate at entry - httpx_template, another validation do data istelf
#send as data by kafka (we not validat eit again)


@router.post("/telemetrydata/")
async def get_telemetry(request: Request): 
    ''' od damaged records:
        only records without optoin to extract: device_id or pump_model will be discarded, 
        in any other case: whole data will be wrap into json and sent futher to later 
                            decision in db about reocvery that data or deletion
    '''
    raw_bytes = await request.body()
    raw_text = raw_bytes.decode("utf-8", errors="replace")
    if DETAILED_LOGS:print(f"Incoming data: raw_text: {raw_text}")    

    error_detection ={'422':False,'424':False,'426':False,'428':False}
    try:
        #validate httpx structure
        data = json.loads(raw_text)
        validate_data = RawTelemetry_IN.model_validate(data)
    except Exception as e:             
        raise HTTPException(status_code=422, detail=f"Invalid Telemetry Incoming Data structure: {e}")

    try:
        #validate raw_data structure
        raw_data_json = json.loads(validate_data.raw_data)
        if DETAILED_LOGS:print(f"Incoming data:raw_data_json: {raw_data_json}")        
    except Exception as e:    
        raise HTTPException(status_code=424, detail=f"Invalid raw_data structure,  {e}")

    try:        
        #validate pump model- model i took from httpx data
        #get specific pydantic model for that kind of pump
        get_pump_pydantic_model: PumpTelemetryTemplate = MODEL_MAP[validate_data.model]
    except Exception as e:    
        raise HTTPException(status_code=426, detail=f"Invalid Pump Model for pump: {raw_data_json.get('model')},  {e}")

    
    
    #get producer from app.
    producer = request.app.state.producer

    #if 'data' is list (batch)- fine, if one row -> send it to list
    events_to_send = raw_data_json if isinstance(raw_data_json,list) else [raw_data_json]
    tasks = []  
    for el in events_to_send:        
        try:   
            #dict -> pydantic     
            validated_model  = get_pump_pydantic_model.model_validate(el)
        except Exception as e:
            raise HTTPException(status_code=428, detail=f"Invalid Pump Model Data structure: {e}")        
            
        if DETAILED_LOGS: print(f"Data sent: topic: {kafka_out_cfg['KAFKA_TOPIC_PRODUCER']}, key: {(validated_model.device_id)}, value: {validated_model.model_dump_json()}")
        
        tasks.append(producer.send(
                topic=  kafka_out_cfg['KAFKA_TOPIC_PRODUCER'],
                key=    (validated_model.device_id).encode('utf-8'),
                value=  validated_model.model_dump_json().encode('utf-8')
                ))
       

    try:
        await asyncio.gather(*tasks)
    except Exception as e:
        print(f"Kafka send error: {type(e).__name__}: {e}")
        raise HTTPException(status_code=502, detail=f"Failed to publish telemetry to Kafka: {e}")
    return {"status": "accepted"}
    
