import uuid,json
from abc import ABC
from ServiceTelemetryToDB.models.kafka_data_models.pump_models_all import *
from ServiceTelemetryToDB.models.kafka_data_models.pump_model_template import PumpTelemetryTemplate

class ServiceLogic(ABC):
    def __init__(self):
        super().__init__()
        
class CustomServiceLogic(ServiceLogic):
    def __init__(self,service_setting,kafka_in_cfg=None,kafka_out_cfg=None):
        self.kafka_in_cfg = kafka_in_cfg
        self.kafka_out_cfg = kafka_out_cfg
        self.service_setting = service_setting
        print("ServiceTelemetryToDB -------- class ----------loaded")
        if self.service_setting is not None:
            print(f"service_setting:loaded")

    #validate model
    #msg content expected: ConsumerRecord(topic='telemetry_raw', partition=0, offset=71, timestamp=1796206895796, timestamp_type=0, key=b'pump-928536', 
    # value=b'{"device_id":"pump-928536","model":"pump_m1","timestamp":"2026-12-02T10:21:35Z","depth_cm":49.99,"pump_state":0,"pipe_in_mm":50,"pipe_out_mm":40,
    # "flow_in_lps":0.53,"flow_out_lps":0.0,"pressure_bar":0.09,"power_kw":0.02}', checksum=None, serialized_key_size=11, serialized_value_size=219, headers=())

    @staticmethod        
    def validate_data(msg) -> PumpTelemetryTemplate:
        pydantic_model_for_data = None
        dict_with_decoded_raw_payload  = {}
        try:
            raw_payload = msg.value
            dict_with_decoded_raw_payload = json.loads(raw_payload.decode("utf-8"))
            pydantic_model_for_data: PumpTelemetryTemplate = MODEL_MAP[dict_with_decoded_raw_payload['model']]
            result = pydantic_model_for_data.model_validate(dict_with_decoded_raw_payload)
            return result
        except Exception as e:
            raise Exception(f"ERROR 2303:CustomServiceLogic:d: error during validation. \
                            Model loaded: {str(pydantic_model_for_data)} \
                            for pump model {dict_with_decoded_raw_payload.get('model')} : {e} ")
           
    #mode="json" - required to save timestamp as string to db, not ad datetime.datetime obj 
    @staticmethod
    def prepare_dict_for_db (pydantic_data_model) -> dict:
        return  {'device_id': pydantic_data_model.device_id,
                'pump_model':pydantic_data_model.model,
                'event_timestamp':pydantic_data_model.timestamp,
                'payload':pydantic_data_model.model_dump(mode="json")}

    #Tombstone message  - tzn if msg.value = None or \x00(psql) -> crash
    @staticmethod
    def prepare_insert_for_damaged_msg (msg,error_msg) -> dict:
        return  {'device_id': msg.key.decode("utf-8", errors="replace") if msg.key else 'CORRUPTED',
                'pump_model':'CORRUPTED',
                'event_timestamp':None,
                'payload':{
                    "is_valid": False,
                    "error_reason": str(error_msg),
                    "raw_text": msg.value.decode("utf-8", errors="replace").replace("\x00", "") if msg.value else ""
                    }}         