import pytest,asyncio,json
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

data={  'abba12_s':   {'model': 'abba12','device_id':'test_01_s','details':'s',
                        'raw_data': json.dumps({"device_id": "test_01_s", "model": "abba12", "timestamp": "2026-11-28T21:00:32Z", "depth_cm": 51.62})},
        'abba13_s':   {'model': 'abba13','device_id':'test_02_s','details':'s',
                        'raw_data': json.dumps({"device_id": "test_02_s", "model": "abba13", "timestamp": "2026-11-28T21:03:29Z", "depth_cm": 51.55, "battery_pct": 97.2, "bottom_offset_cm": 5.28})},
        'abba14_s':   {'model': 'abba14','device_id':'test_03_s','details':'s',
                        'raw_data': json.dumps({"device_id": "test_03_s", "model": "abba14", "timestamp": "2026-11-28T21:05:00Z", "depth_cm": 49.98, "battery_pct": 97.2, "temperature_c": 15.76})},
        'pump_m1_s':  {'model': 'pump_m1','device_id':'test_04_s','details':'s',
                        'raw_data': json.dumps({"device_id": "test_04_s", "model": "pump_m1", "timestamp": "2026-11-28T21:05:27Z", "depth_cm": 50.64, "pump_state": 1, "pipe_in_mm": 50, "pipe_out_mm": 40, "flow_in_lps": 0.59, "flow_out_lps": 2.55, "power_kw": 1.106, "pressure_bar": 1.75})},
        'pump_m2_s':  {'model': 'pump_m2','device_id':'test_05_s','details':'s',
                        'raw_data': json.dumps({"device_id": "test_05_s", "model": "pump_m2", "timestamp": "2026-11-28T21:06:04Z", "depth_cm": 48.25, "pump_state": 1, "pipe_in_mm": 160, "pipe_out_mm": 110, "flow_in_lps": 2.58, "flow_out_lps": 18.6, "power_kw": 7.647, "pressure_bar": 4.0, "temperature_c": 840.32})},               
        'pump_a1_s':  {'model': 'pump_a1','device_id':'test_06_s','details':'s',
                        'raw_data': json.dumps({"device_id": "test_06_s", "model": "pump_a1", "timestamp": "2026-11-28T21:06:35Z", "depth_cm": 51.77, "pump_state": 0, "pipe_in_mm": 75, "pipe_out_mm": 50, "flow_in_lps": 1.92, "flow_out_lps": 0.0, "power_kw": 0.02, "pressure_bar": 0.07})},        
        'pump_a2_s':  {'model': 'pump_a2','device_id':'test_07_s','details':'s',
                        'raw_data': json.dumps({"device_id": "test_07_s", "model": "pump_a2", "timestamp": "2026-11-28T21:07:26Z", "depth_cm": 48.65, "pump_state": 0, "pipe_in_mm": 110, "pipe_out_mm": 75, "flow_in_lps": 1.73, "flow_out_lps": 0.0, "power_kw": 0.02, "pressure_bar": 0.15, "temperature_c": 10.0})},
        
        'abba12_b': {'model': 'abba12','device_id':'test_01_b','details':'b',
                        'raw_data': json.dumps([{"device_id": "test_01_b", "model": "abba12", "timestamp": "2026-11-28T21:00:32Z", "depth_cm": 51.62},
                                                {"device_id": "test_01_b", "model": "abba12", "timestamp": "2026-11-28T21:00:34Z", "depth_cm": 51.64},
                                                {"device_id": "test_01_b", "model": "abba12", "timestamp": "2026-11-28T21:00:36Z", "depth_cm": 51.66},
                                                {"device_id": "test_01_b", "model": "abba12", "timestamp": "2026-11-28T21:00:38Z", "depth_cm": 51.68}])}
    
    }
batch_depth_cm_sign_of_result =  [51.62,51.64,51.66,51.68]
rows_with_data_to_recived = 11      #number of 'raw_data' in dict above
check_if_all_message_came = [el for el in data.keys()]
check_if_all_message_came.remove('abba12_b')

def check_if_data_already_arrive(depth_expected_list:list, depth_current_data:float, raw_data:list):
    if depth_current_data in depth_expected_list:
        for el in raw_data:
            if el['depth_cm'] == depth_current_data:
                depth_expected_list.remove(depth_current_data)
                return el
    return None


async def get_data_from_generator(client):    
    resp =[]
    #all data here are dict , so all ahve to be encode
    for v in data.values():
        payload_bytes = json.dumps(v).encode('utf-8')
        r= await client.post("/api/telemetrydata/", 
                            content=payload_bytes,
                            headers={"Content-Type": "application/json"})
        resp.append(r)
    return resp
        


@pytest.mark.asyncio
async def test_e2e_data_from_IN_dataflo_trough_function_to_kafka_OUT(kafka_container):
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
    await consumer.start()

    producer_kwargs = {'bootstrap_servers' : KAFKA_SERVER_ADDRESS,
                       "connections_max_idle_ms": 1000}
    producer = AIOKafkaProducer(**producer_kwargs)
    try:
        await producer.start()
        app.state.producer = producer

        responses =[]
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            #response = await client.post("/api/telemetrydata/", json=get_data_from_generator())
            responses  = await get_data_from_generator(client)

        for el in responses:
            assert el.status_code == 200, f"HTTP {el.status_code}: {el.text}"
            assert el.json() == {"status": "accepted"}


        #consume msg to check it content
        msg_counter = 0
        while msg_counter <(rows_with_data_to_recived):
            msg = await asyncio.wait_for(consumer.getone(),timeout=15.0)
            raw_values = msg.value
            decoded_msg = json.loads(raw_values.decode("utf-8"))

            #select model to parse 
            model = MODEL_MAP[decoded_msg.get('model')]
            
            try:
                #pydantic structure validation
                result= model.model_validate(decoded_msg)
                
                #distinct if that was stream or batch (apend on device_id)
                mode = 'b' if result.device_id[-1] == 'b' else 's'
                key_to_search_in_test_data = f'{result.model}_{mode}'

                if mode == 'b':
                    dict_to_compare = check_if_data_already_arrive(batch_depth_cm_sign_of_result,
                                                                   result.depth_cm,
                                                                   json.loads(data[key_to_search_in_test_data]['raw_data']))
                    if dict_to_compare is None: 
                        assert False,f"Model {decoded_msg.get('model')}: test case:{decoded_msg.get('device_id')} appeard twice, data: {decoded_msg}"

                    #assert: passed data
                    for k,v in result.model_dump(exclude_none=True).items(): 
                        if k != 'timestamp':
                            assert dict_to_compare[k] == v
                    
                else:
                    #get raw_data from test data     
                    
                    to_check = json.loads(data[key_to_search_in_test_data]['raw_data'])
                    #assert: passed data
                    for k,v in result.model_dump(exclude_none=True).items(): 
                        if k != 'timestamp':
                            assert to_check[k] == v

                    check_if_all_message_came.remove(key_to_search_in_test_data)

            except Exception as e:   
                assert False,f"Model {decoded_msg.get('model')}: test case:{decoded_msg.get('device_id')} failed: {e}| data: {decoded_msg}"
            msg_counter = msg_counter + 1
            
            print(f"Model {result.model}: test case:{decoded_msg.get('device_id')}({decoded_msg.get('depth_cm')}) passed")

        if len(check_if_all_message_came) >0 or len(batch_depth_cm_sign_of_result) >0:
            assert False,f"Some msg are missing: {str(check_if_all_message_came)} or in batches: {batch_depth_cm_sign_of_result}"

    except Exception as e:
        print(f"ERROR: {e}")
        raise
    finally:
        await producer.stop()   
        await consumer.stop()

