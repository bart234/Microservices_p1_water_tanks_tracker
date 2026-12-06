from ServiceTelemetryToDB.main_logic.main_service_run_cls import MainServiceRun
from ServiceTelemetryToDB.main_logic.service_custom_logic import CustomServiceLogic
from ServiceTelemetryToDB.settings.kafka_in_out import kafka_in_cfg
from ServiceTelemetryToDB.settings.db_setting import DATABASE_URL
from ServiceTelemetryToDB.settings.service_setting import service_setting
import asyncio



async def main(service_logic,models_list,kafka_in_cfg,kafka_out_cfg,service_setting):    
    
    run = MainServiceRun(service_logic,
                        models_list,
                        kafka_in_cfg = kafka_in_cfg,
                        service_setting=service_setting,
                        db_conn_string=DATABASE_URL)

    await run.service_main_loop()

if __name__ == "__main__":  
    asyncio.run(main(service_logic=CustomServiceLogic,
                models_list=[],
                kafka_in_cfg=kafka_in_cfg,
                kafka_out_cfg= None,
                service_setting= service_setting))