from BackendCore.sensorTemplate.worker import parse_duration,DeviceSimulator,send_data,generate_history,run_realtime
import asyncio
from BackendCore.settings.httpx_setting import TELEMETRY_COLLECTOR_URL

# z ={'mode': 'batch',
#      'model': 'abba12',
#       'device_id': 't3',
#        'interval_seconds': '2h', 'batch_size': 3, 'pump_on': False, 'generate_history': '1d'}




def run_generator(config_dict:dict):
    ''' main logic is shared with sensorTemplate and logic which is planted on pump_containers'''

    mode = config_dict.get("mode")
    model = config_dict.get("model")
    device_id = config_dict.get("device_id")
    interval_seconds = config_dict.get("interval_seconds")
    pump_on = config_dict.get("pump_on",False)
    batch_size = config_dict.get("batch_size")
    generate_history_ = config_dict.get("generate_history",None)
    api_address = TELEMETRY_COLLECTOR_URL
    interval = parse_duration(interval_seconds)
    dev_id = device_id


    simulator = DeviceSimulator(model=model, device_id=dev_id, manual_pump_on=pump_on)

    if generate_history_:
        history_seconds = parse_duration(generate_history_)
        history_stream_batch_size = batch_size
        get_stream_batch = []
        i=0
        for chunk in generate_history(simulator, mode, interval, batch_size, history_seconds):
            if mode == 'batch':
                send_data(api_address,chunk)
            else:  
                get_stream_batch.append(chunk)
                if i <= history_stream_batch_size:                    
                    i=i+1
                else:
                    send_data(api_address,get_stream_batch)
                    i=0
                    get_stream_batch.clear()
        if len(get_stream_batch)>0:
            send_data(api_address,get_stream_batch)    
    else:
        try:
            asyncio.run(run_realtime(simulator, mode, interval, batch_size,api_address))
        except KeyboardInterrupt:
            pass

