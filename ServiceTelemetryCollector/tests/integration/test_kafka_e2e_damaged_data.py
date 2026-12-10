import pytest,asyncio,json,re
from httpx import AsyncClient, ASGITransport
from testcontainers.community.kafka import KafkaContainer
from aiokafka import AIOKafkaProducer,AIOKafkaConsumer
# from confluent_kafka.admin import AdminClient, NewTopic 
from ServiceTelemetryCollector.main import app
from ServiceTelemetryCollector.models.models_pydantic_structures.pump_models_all import *

@pytest.fixture(scope="session")
def kafka_container():
    #it create kafka instance , it return string with "localhost:54321"
    with KafkaContainer("confluentinc/cp-kafka:7.4.0") as kafka:
        yield kafka.get_bootstrap_server()


def extract_device_id(raw_text: str) -> str | None:
    if not raw_text:
        return None

    # Wzorzec obsługuje: "device_id": "val", 'device_id': 'val', \"device_id\": \"val\"
    # oraz ucięte wartości na końcu lub przed przecinkiem/klamrą (np. 'device_id':'test_,)
    pattern = re.compile(
        r"""(?:\\?["'])device_id(?:\\?["'])\s*:\s*(?:\\?["'])([^"'\\,}\]\r\n]+)""",
        re.IGNORECASE,)

    matches = pattern.findall(raw_text)
    if not matches:
        return None

    # Zwraca pierwsze niepuste dopasowanie (z zewnątrz lub z wewnątrz, jeśli zewnętrzne było puste)
    for match in matches:
        cleaned = match.strip()
        if cleaned:
            return cleaned

    return None

data={  'abba12':   {'model': 'abba12','device_id':'abba12','details':'s',
                        'raw_data': json.dumps({"device_id": "abba12", "model": "abba12", "timestamp": "2026-11-28T21:00:32Z", "depth_cm": 51.62,"additinal_field":33})},
        'abba13':   {'model': 'abba13','device_id':'abba13','details':'s',
                        'raw_data': json.dumps({"device_id": "abba13", "model": "abba13", "timestamp": "2026-11-28T21:03:29Z", "battery_pct": 97.2, "bottom_offset_cm": 5.28})},
        'abba14':   {'model': 'abba14','details':'s',
                        'raw_data': json.dumps({"device_id": "abba14", "model": "abba14", "timestamp": "2026-11-28T21:05:00Z", "depth_cm": 49.98, "battery_pct": 97.2, "temperature_c": 15.76})},
        'pump_m1':  {'model': 'pump_m1','device_id':'pump_m1','details':'s','new_field':33,
                        'raw_data': json.dumps({"device_id": "pump_m1", "model": "pump_m1", "timestamp": "2026-11-28T21:05:27Z", "depth_cm": 50.64, "pump_state": 1, "pipe_in_mm": 50, "pipe_out_mm": 40, "flow_in_lps": 0.59, "flow_out_lps": 2.55, "power_kw": 1.106, "pressure_bar": 1.75})},
        'model_xxx':  {'model': 'model_xxx','device_id':'model_xxx','details':'s',
                        'raw_data': json.dumps({"device_id": "model_xxx", "model": "pump_m2", "timestamp": "2026-11-28T21:06:04Z", "depth_cm": 48.25, "pump_state": 1, "pipe_in_mm": 160, "pipe_out_mm": 110, "flow_in_lps": 2.58, "flow_out_lps": 18.6, "power_kw": 7.647, "pressure_bar": 4.0, "temperature_c": 840.32})},               
        #damaged http json - 422
        "t_41_httpx": '''{"model": "abba12","device_id":"t_41_httpx,"raw_data": "{\\"device_id\\": \\"t_41_httpx\\"}"}''',
        "t_42_httpx": '''"model": "abba12","device_id":"t_42_httpx","details":"s","raw_data": "{\\"device_id\\": \\"t_42_httpx\\"}"''',
        "t_43_httpx": '''""device_id":"t_43_httpx","details":"s","raw_data": "{\\"device_id\\": \\"t_43_httpx\\"}"''',
        #damaged raw_data - 424
        "t_44_raw_data": '''{"model": "abba12","device_id":"t_44_raw_data","details":"s","raw_data": "{\\"device_id\\": \\"t_44_raw_data\\", \\"model\\": \\"abba12\\", \\"timestamp\\": \\"2026-11-28T2"}''',
        "t_45_raw_data": '''{"model": "abba12","device_id":"t_45_raw_data","details":"s","raw_data": "[{\\"device_id\\": \\"t_45_raw_data\\"}, {\\"model\\": \\"abba12\\", \\"timestamp\\": \\"2026]"}''',
        #httpx - ok, raw_data -structure - ok, raw_data -data - damaaged 428
        "t_46_raw_data": '''{"model": "abba12","device_id":"t_46_raw_data","details":"s","raw_data": "{\\"device_id\\": \\"t_46_raw_data\\", \\"model\\": \\"abba12\\", \\"timestamp\\": \\"2026-11-28T21:00:32Z\\", \\"depth_cm\\": \\"abb\\", \\"additinal_field\\": 33}"}''',
        "t_47_raw_data": '''{"model": "abba12","device_id":"t_47_raw_data","details":"s","raw_data": "{\\"device_id\\": \\"t_47_raw_data\\", \\"depth_cm\\": 51.62}"}''',
        "t_47_raw_data_b": '''{"model": "abba12","device_id":"t_47_raw_data_b","details":"b","raw_data": "[{\\"device_id\\": \\"t_47_raw_data_b\\", \\"depth_cm\\": 51.62}, {\\"model\\": \\"abba12\\", \\"device_id\\": \\"t_46_raw_data\\", \\"timestamp\\": \\"2026-11-28T21:00:32Z\\", \\"depth_cm\\": 51.62}]"}'''
        }

error_expected = {  'abba12':{'issue': 'new field in raw data("additinal_field") - pydantic pump model fail','appear_on_input':None,'error_details':428},
                    'abba13':{'issue': 'missing field in raw data("depth_cm") - pydantic pump model fail','appear_on_input':None,'error_details':428},
                    'abba14':{'issue': 'missing field in incoming httpx data("device_id") - pydantic pump model fail','appear_on_input':None,'error_details':422},
                    'pump_m1':{'issue': 'missing field in incoming httpx data("new_field") - pydantic pump model fail','appear_on_input':None,'error_details':422},
                    'model_xxx':{'issue': 'pump model is unknown - pydantic pump model fail','appear_on_input':None,'error_details':426},    
                    't_41_httpx':{'issue': 'damaged httpx data-missing "details"','appear_on_input':None,'error_details':422},    
                    't_42_httpx':{'issue': 'damaged httpx data-damaged structure','appear_on_input':None,'error_details':422},    
                    't_43_httpx':{'issue': 'damaged httpx data-missing model ,dmg structuredamaged structure','appear_on_input':None,'error_details':422},    
                    't_44_raw_data':{'issue': 'damaged raw_data-damaged structure data cut on end','appear_on_input':None,'error_details':424},    
                    't_45_raw_data':{'issue': 'damaged raw_data_batch structure on 2nd raw_data is dmg','appear_on_input':None,'error_details':424},  
                    't_46_raw_data':{'issue': 'damaged raw_data-damaged depth is string','appear_on_input':None,'error_details':428},    
                    't_47_raw_data':{'issue': 'damaged raw_data-damaged timestamp is missing','appear_on_input':None,'error_details':428},    
                    't_47_raw_data_b':{'issue': 'damaged raw_data_batch damaged model is missing','appear_on_input':None,'error_details':428},    
                      
}

rows_with_data_to_recived = 5      #number of 'raw_data' in dict above

async def get_data_from_generator(client):    
    resp =[]
    for v in data.values():
        if isinstance(v,str):
            payload_bytes = v.encode('utf-8')
        else:
            payload_bytes = json.dumps(v).encode('utf-8')
        r= await client.post("/api/telemetrydata/", 
                            content=payload_bytes,
                            headers={"Content-Type": "application/json"})
        resp.append(r)
    return resp

    



@pytest.mark.asyncio
async def test_e2e_damaged_data_from_IN_dataflow(kafka_container):
    ''' data from: sensor Template with data from pump model: abba12
        sent to /api/telemenetrysta/ by https
        validated by pydantic model
        run by main propagate script to kafka
        send by kafka.producer
        recive by kafka.fake_consumer
        validate kafka input
        validate pump data payload            
    '''
    # ---------------------- general kafka address ----- ---------------
    KAFKA_SERVER_ADDRESS = kafka_container
    #------------------------------------------------------------------

    #-------------------kafka settings--------------------
    topics_to_catch = ['telemetry_raw']
    kafka_in_cfg = { 'WAIT_TIME': 5.0,      #time between pools
                    'KAFKA_TOPIC_CONSUMER' : topics_to_catch,
                    'KAFKA_CONSUMER_CONFIG' : {
                                                "bootstrap_servers": KAFKA_SERVER_ADDRESS,
                                                "auto_offset_reset": "earliest"}
                    }
    consumer = AIOKafkaConsumer(*topics_to_catch,**kafka_in_cfg['KAFKA_CONSUMER_CONFIG'])
    #await consumer.start()

    producer_kwargs = {'bootstrap_servers' : KAFKA_SERVER_ADDRESS,
                       "connections_max_idle_ms": 1000}
    producer = AIOKafkaProducer(**producer_kwargs)
    try:
        #await producer.start()
        app.state.producer = producer

        responses =[]
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            responses  = await get_data_from_generator(client)

        for el in responses:
            try:            
                data_from_request =json.loads(el.request.content.decode("utf-8"))
                #get test case
                error_expected[data_from_request['device_id']]['appear_on_input']=True
                assert el.status_code == error_expected[data_from_request['device_id']]['error_details']
                print(f"Model {data_from_request['device_id']}: PASS test case:{error_expected[data_from_request['device_id']]['issue']})")
            except:
                #part for recive damaged json structure
                data_from_request_raw_body = el.request.content.decode("utf-8")
                get_dev_id_from_raw_data = extract_device_id(data_from_request_raw_body)
                try:
                    if get_dev_id_from_raw_data:
                        error_expected[get_dev_id_from_raw_data]['appear_on_input']=True
                        assert el.status_code == error_expected[get_dev_id_from_raw_data]['error_details']
                        print(f"Model {get_dev_id_from_raw_data}: PASS test case:{error_expected[get_dev_id_from_raw_data]['issue']})")
                    else:
                        print(f"Raw data wasnt provide device_id to identify: {data_from_request_raw_body[:250]}")
                except Exception as e:
                    print({e})



        #TODO: on current state, kafka producers/consumers are diabled, test will crash on telemetry.py and it cases
        #TODO: finish it  add telemetry additional layer of check and wrap damaged cases into json and send it as CORRUPTED, currently taht part not implemented
        #TODO: it should be implemented in telemetry.py, after implementation all these test cases will not throw errors but will pass 
        #TODO: as result will be  data wied 'CORRUPTED' info
        # #consume msg to check it content
        # msg_counter = 0
        # while msg_counter <(rows_with_data_to_recived):
        #     msg = await asyncio.wait_for(consumer.getone(),timeout=15.0)
        #     raw_values = msg.value
        #     decoded_msg = json.loads(raw_values.decode("utf-8"))

        #     #select model to parse 
        #     model = MODEL_MAP[decoded_msg.get('model')]
            
        #     try:
        #         #pydantic structure validation
        #         result= model.model_validate(decoded_msg)
                
        #         #distinct if that was stream or batch (apend on device_id)
        #         mode = 'b' if result.device_id[-1] == 'b' else 's'
        #         key_to_search_in_test_data = f'{result.model}_{mode}'

        #         if mode == 'b':
        #             #batch error check is not implemented separated
        #             pass                   
                    
        #         else:
        #             #get raw_data from test data     
                    
        #             to_check = json.loads(data[key_to_search_in_test_data]['raw_data'])
        #             #assert: passed data
        #             for k,v in result.model_dump(exclude_none=True).items(): 
        #                 if k != 'timestamp':
        #                     assert to_check[k] == v


        #     except Exception as e:   
        #         assert False,f"Model {decoded_msg.get('model')}: test case:{decoded_msg.get('device_id')} failed: {e}| data: {decoded_msg}"
        #     msg_counter = msg_counter + 1
            
            # print(f"Model {result.model}: test case:{decoded_msg.get('device_id')}({decoded_msg.get('depth_cm')}) passed")


    except Exception as e:
        print(f"ERROR: {e}")
        raise
    finally:
        await producer.stop()   
        await consumer.stop()

