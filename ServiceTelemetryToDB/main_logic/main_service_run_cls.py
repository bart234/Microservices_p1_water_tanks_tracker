from functools import partial
from aiokafka import AIOKafkaConsumer
import time, asyncio
from sqlalchemy import create_engine,insert
from sqlalchemy.orm import sessionmaker,Session
from ServiceTelemetryToDB.models.models_data_base_structures.tab_raw_telemetry_data import Raw_telemetry
from ServiceTelemetryToDB.settings.kafka_in_out import KAFKA_TIMEOUT_MS, KAFKA_MAX_RECORDS, KAFKA_EVENT_HUB_CONNECTION_STRING
#v=1.1(async consumer + async (to_thread) db save)

class MainServiceRun:    
    def __init__(self,serviceLogic,models_list,**kwargs):
        self.test_mode =        True if 'test_mode' in kwargs.keys() else False 
        self.max_run_time_sec = 5
        self._redis =           None
        self.redis_cfg =        kwargs['redis_cfg'] if 'redis_cfg' in kwargs.keys()else None
        self.kafka_in_cfg =     kwargs['kafka_in_cfg'] if 'kafka_in_cfg' in kwargs.keys()else None
        self.kafka_out_cfg =    kwargs['kafka_out_cfg'] if 'kafka_out_cfg' in kwargs.keys()else None
        self.service_setting =  kwargs['service_setting'] if 'service_setting' in kwargs.keys()else None
        self._consumer =        None
        self._producer =        None
        self.models_list =      models_list
        self._ServiceLogic_cls = serviceLogic(service_setting=self.service_setting)
        self._database_conn_string = kwargs['db_conn_string'] if 'service_setting' in kwargs.keys()else None
        self._db_engine =       None
        self._db_session_obj =  None

        #set consumer
        self._set_kafka_consumer_cfg()

        #set db engine
        self._set_db_engine_and_prepare_session()


    async def service_main_loop(self):       
        print(f"Log: {self.service_setting["service_name"]} service is running")   
        await self._consumer.start()
        try:
            while True:
                try:    
                    rows_to_insert = []
                    
                    #consumer will wait 1s or for 100 records
                    #return dict:  (dict[TopicPartition, list[ConsumerRecord]])
                    #iokafka msg obj do not ahve .error
                    gathered_msg = await self._consumer.getmany(timeout_ms=KAFKA_TIMEOUT_MS, max_records=KAFKA_MAX_RECORDS)
                    for t,msg_list in gathered_msg.items():                    
                        for msg  in msg_list: 
                            if msg is None:
                                continue
                            if t.topic in self.kafka_in_cfg['KAFKA_TOPIC_CONSUMER']: 
                                #validate topic     
                                try:
                                    el =self.run_service_custom_logic(msg)                                     
                                except Exception as e:
                                    el=self._ServiceLogic_cls.prepare_insert_for_damaged_msg(msg,e)
                                    print(f"Msg CORRUPTED, added as string with device_id as CORRUPTED")
                                rows_to_insert.append(el)


                except Exception as e:                            
                    print(f"Error during service_main_loop: during gathering and validate msg #2330: {e}")    

                if rows_to_insert:
                    try:      
                        await asyncio.to_thread(self.save_to_db_in_other_thread,rows_to_insert)          
                        await self._consumer.commit()
                    except Exception as e:
                        print(f"Error during DB save or Kafka commit #2334: {e}")
                        await asyncio.sleep(5)

        finally:
            print("W closing connection:service_main_loop #2335")
            await self._consumer.stop()

    def save_to_db_in_other_thread(self,rows_to_insert):
        with self.get_session() as db:
            try:
                db.execute(insert(Raw_telemetry),rows_to_insert)
                db.commit()  

            except Exception as e:                            
                print(f"Error during service_main_loop: during data insert into db #2333: {e}")  
                db.rollback()
                raise

    def get_session(self)->Session:
        try:
            return self._db_session_obj()
        except Exception as e:
            print(f"Error during get_session #2010: {e}")
            raise

    def _set_db_engine_and_prepare_session(self):
        if self._database_conn_string is None:
            print("INFO 2211:MainServiceRun:_set_db_engine_and_prepare_session: db connection string is None ")
        else: 
            try:
                self._db_engine =  create_engine(self._database_conn_string,echo=False)
                self._db_session_obj = sessionmaker(bind=self._db_engine)  
                print(f"Log: MainServiceRun:_set_db_engine: set correctly")
            except Exception as e:
                raise Exception(f"ERROR 2212:MainServiceRun:_set_db_engine_and_prepare_session: db engine getting error: {e} ")

    def _set_kafka_consumer_cfg(self):
        '''create consumer and add topic to subscribtion'''
        if self.kafka_in_cfg is None:
            print("INFO 2222:MainServiceRun:_set_kafka_consumer_cfg: kafka config for incoming data is None ")
        else:
            try:            
                consumer_kwargs = {
                    "bootstrap_servers":     self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["bootstrap_servers"],
                    "group_id":              self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["group_id"],
                    "auto_offset_reset":     self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["auto_offset_reset"] ,                   
                    "enable_auto_commit":    self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["enable_auto_commit"],
                }

                if KAFKA_EVENT_HUB_CONNECTION_STRING:
                    print("Log Kafka consumer set for: Azure")       
                    import ssl
                    ssl_context = ssl.create_default_context()
                    
                    consumer_kwargs.update({
                        "security_protocol":     self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["security_protocol"],
                        "sasl_mechanism":        self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["sasl_mechanism"],
                        "sasl_plain_username":   self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["sasl_username"],
                        "sasl_plain_password":   self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["sasl_password"],                        
                        "enable_auto_commit":    self.kafka_in_cfg['KAFKA_CONSUMER_CONFIG']["enable_auto_commit"],
                        "ssl_context":          ssl_context
                    })
                else:
                    print("Log Kafka consumer set for: other systems") 

                topics = self.kafka_in_cfg['KAFKA_TOPIC_CONSUMER']
                self._consumer = AIOKafkaConsumer(*topics,**consumer_kwargs)
                print(f"Log: MainServiceRun:_set_kafka_consumer_cfg: loaded correctly")
            except Exception as e:
                raise Exception(f"ERROR 2223:MainServiceRun:_set_kafka_consumer_cfg: kafka config loading error: {e} ")

    def get_kafka_consumer(self):
        return self._consumer

    def run_service_custom_logic(self,msg):
        data_to_pydantic_model = self._ServiceLogic_cls.validate_data(msg)
        collect_data_for_db_model = self._ServiceLogic_cls.prepare_dict_for_db(data_to_pydantic_model)
        return collect_data_for_db_model
