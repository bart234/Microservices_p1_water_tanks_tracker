import httpx
import argparse
import asyncio
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

#algorythm partially created by ai
#current return values from diiffrent pump_models:
#-batch -interval 30sec -batch_size 50 -model pump_a2 -pump_on -device_id pump-002 -generate_history 1d
#-batch -interval 30min -batch_size 5 -model abba13 -pump_on -device_id pump-002 -generate_history 1d
#{"device_id": "pump-002", "model": "abba12", "timestamp": "2026-11-28T21:00:32Z", "depth_cm": 51.62}, 
#{"device_id": "pump-002", "model": "abba13", "timestamp": "2026-11-28T21:03:29Z", "depth_cm": 51.55, "battery_pct": 97.2, "bottom_offset_cm": 5.28}
#{"device_id": "pump-002", "model": "abba14", "timestamp": "2026-11-28T21:05:00Z", "depth_cm": 49.98, "battery_pct": 97.2, "temperature_c": 15.76}
#{"device_id": "pump-002", "model": "pump_m1", "timestamp": "2026-11-28T21:05:27Z", "depth_cm": 50.64, "pump_state": 1, "pipe_in_mm": 50, "pipe_out_mm": 40, "flow_in_lps": 0.59, "flow_out_lps": 2.55, "power_kw": 1.106, "pressure_bar": 1.75}
#{"device_id": "pump-002", "model": "pump_m2", "timestamp": "2026-11-28T21:06:04Z", "depth_cm": 48.25, "pump_state": 1, "pipe_in_mm": 160, "pipe_out_mm": 110, "flow_in_lps": 2.58, "flow_out_lps": 18.6, "power_kw": 7.647, "pressure_bar": 4.0, "temperature_c": 840.32}
#{"device_id": "pump-002", "model": "pump_a1", "timestamp": "2026-11-28T21:06:35Z", "depth_cm": 51.77, "pump_state": 0, "pipe_in_mm": 75, "pipe_out_mm": 50, "flow_in_lps": 1.92, "flow_out_lps": 0.0, "power_kw": 0.02, "pressure_bar": 0.07}
#{"device_id": "pump-002", "model": "pump_a2", "timestamp": "2026-11-28T21:07:26Z", "depth_cm": 48.65, "pump_state": 0, "pipe_in_mm": 110, "pipe_out_mm": 75, "flow_in_lps": 1.73, "flow_out_lps": 0.0, "power_kw": 0.02, "pressure_bar": 0.15, "temperature_c": 10.0}

#args and prepared setups:

#container mode: batch
#-batch -interval 30min -batch_size 5 -model abba13 -pump_on -device_id pump-002
#-batch -interval 5 -batch_size 3 -model abba12 -pump_on
#container mode: stream
#-stream -interval 30 -model pump_m1
#-stream -interval 5 -model pump_a1 
#-stream -interval 5 -model pump_m1

#generator_mode:batch
#-batch -interval 30sec -batch_size 50 -model pump_m2 -pump_on -device_id pump-002 -generate_history 1d
#-batch -interval 5sec -batch_size 3 -model pump_m2 -pump_on -device_id pump-002 -generate_history 1d
#-batch -interval 10min -batch_size 10 -model pump_m2 -pump_on -device_id pump-002 -generate_history 1d
#-batch -interval 30sec -batch_size 50 -model pump_a2 -pump_on -device_id pump-002 -generate_history 1d
#generator_mode:stream
#-stream -interval 10sec -model pump_m2 -device_id pump-001 -generate_history 1d 

#showlogs - as arg allow to print each address and data before it is sent by httpx (quite heavy option, only debugging)


TELEMETRY_COLLECTOR_URL = os.getenv("TELEMETRY_COLLECTOR_URL","http://telemetry_collector:80/api/telemetrydata/")

SHOW_ALL_DATA_AND_LOGS = False

MODELS_CONFIG = {
    "abba12": {"has_pump": False},
    "abba13": {"has_pump": False},
    "abba14": {"has_pump": False},
    "pump_m1": {
        "has_pump": True, "auto": False,
        "pipe_in": 50, "pipe_out": 40,
        "nom_flow": 2.5, "nom_power": 1.1, "nom_press": 1.8
    },
    "pump_m2": {
        "has_pump": True, "auto": False,
        "pipe_in": 160, "pipe_out": 110,
        "nom_flow": 18.5, "nom_power": 7.5, "nom_press": 4.2
    },
    "pump_a1": {
        "has_pump": True, "auto": True,
        "thresh_on": 52.0, "thresh_off": 48.5,
        "pipe_in": 75, "pipe_out": 50,
        "nom_flow": 5.0, "nom_power": 2.2, "nom_press": 2.8
    },
    "pump_a2": {
        "has_pump": True, "auto": True,
        "thresh_on": 51.5, "thresh_off": 49.0,
        "pipe_in": 110, "pipe_out": 75,
        "nom_flow": 11.0, "nom_power": 5.4, "nom_press": 6.5
    }
}

def parse_duration(duration_str: str) -> int:
    s = duration_str.strip().lower()
    digits = ''.join(filter(str.isdigit, s))
    if not digits:
        raise ValueError(f"Nieprawidłowy format czasu: {duration_str}")
    val = int(digits)
    if s.endswith('d'):
        return val * 86400
    elif s.endswith('h'):
        return val * 3600
    elif s.endswith('min') or s.endswith('m'):
        return val * 60
    elif s.endswith('sec') or s.endswith('s'):
        return val
    return val

class DeviceSimulator:
    def __init__(self, model: str, device_id: str, manual_pump_on: bool):
        self.model = model
        self.device_id = device_id
        self.cfg = MODELS_CONFIG[model]
        self.manual_pump_on = manual_pump_on

        self.cycle_duration = 360
        self.step_seconds = 5
        self.base_level = 50.0
        self.sub_intervals = [60, 120, 180, 240, 300, 360]

        self.current_level = self.base_level
        self.cycle_elapsed = 0
        self.temp_elapsed = 0
        self.targets = {}

        self.battery_level = 97.2
        self.bottom_offset = round(random.uniform(5.0, 10.0), 2)
        self.current_temp = round(random.uniform(14.0, 18.0), 2)
        self.pump_running = manual_pump_on if (self.cfg["has_pump"] and not self.cfg["auto"]) else False

    def step(self, sim_time: datetime) -> dict:
        if self.cycle_elapsed == 0 or self.cycle_elapsed >= self.cycle_duration:
            self.cycle_elapsed = 0
            self.targets = {
                iv: round(self.base_level * random.uniform(0.95, 1.05), 2)
                for iv in self.sub_intervals
            }

        self.cycle_elapsed += self.step_seconds
        self.temp_elapsed += self.step_seconds

        if self.temp_elapsed >= 300:
            self.temp_elapsed = 0
            self.current_temp = round(self.current_temp * random.uniform(0.99, 1.01), 2)

        upcoming = [k for k in self.targets.keys() if k >= self.cycle_elapsed]
        nearest_interval = min(upcoming) if upcoming else max(self.targets.keys())
        target_value = self.targets[nearest_interval]

        remaining_steps = max(1, (nearest_interval - self.cycle_elapsed + self.step_seconds) / self.step_seconds)
        step_towards_target = (target_value - self.current_level) / remaining_steps
        sensor_noise = random.uniform(-0.05, 0.05)
        self.current_level = round(self.current_level + step_towards_target + sensor_noise, 2)

        if self.cfg["has_pump"]:
            if self.cfg["auto"]:
                if not self.pump_running and self.current_level >= self.cfg["thresh_on"]:
                    self.pump_running = True
                elif self.pump_running and self.current_level <= self.cfg["thresh_off"]:
                    self.pump_running = False
            else:
                self.pump_running = self.manual_pump_on

            if self.pump_running:
                self.current_level = round(max(5.0, self.current_level - random.uniform(0.25, 0.45)), 2)

        payload = {
            "device_id": self.device_id,
            "model": self.model,
            "timestamp": sim_time.strftime('%Y-%m-%dT%H:%M:%SZ'),
            "depth_cm": self.current_level
        }

        if self.model == 'abba13':
            payload["battery_pct"] = self.battery_level
            payload["bottom_offset_cm"] = self.bottom_offset
        elif self.model == 'abba14':
            payload["battery_pct"] = self.battery_level
            payload["temperature_c"] = self.current_temp

        if self.cfg["has_pump"]:
            payload["pump_state"] = 1 if self.pump_running else 0
            payload["pipe_in_mm"] = self.cfg["pipe_in"]
            payload["pipe_out_mm"] = self.cfg["pipe_out"]
            payload["flow_in_lps"] = round(random.uniform(0.5, self.cfg["nom_flow"] * 0.4), 2)

            if self.pump_running:
                payload["flow_out_lps"] = round(self.cfg["nom_flow"] * random.uniform(0.94, 1.04), 2)
                payload["power_kw"] = round(self.cfg["nom_power"] * random.uniform(0.96, 1.05), 3)
                payload["pressure_bar"] = round(self.cfg["nom_press"] * random.uniform(0.95, 1.03), 2)
            else:
                payload["flow_out_lps"] = 0.0
                payload["power_kw"] = 0.02
                payload["pressure_bar"] = round(random.uniform(0.05, 0.15), 2)

            if self.model in ["pump_m2", "pump_a2"]:
                temp_shift = 0.05 if self.pump_running else -0.02
                self.current_temp = round(max(10.0, self.current_temp + temp_shift), 2)
                payload["temperature_c"] = self.current_temp

        return payload

def generate_history(sim: DeviceSimulator, mode: str, interval_sec: int, batch_size: int, history_sec: int):
    end_time = datetime.now(timezone.utc)
    sim_time = end_time - timedelta(seconds=history_sec)
    stream_elapsed = 0
    batch_buffer = []
    return_list = []

    while sim_time <= end_time:
        sim_time += timedelta(seconds=sim.step_seconds)
        stream_elapsed += sim.step_seconds
        payload = sim.step(sim_time)

        if stream_elapsed >= interval_sec:
            stream_elapsed = 0
            if mode == 'stream':
                yield payload
            elif mode == 'batch':
                batch_buffer.append(payload)
                if len(batch_buffer) >= batch_size:
                    yield batch_buffer.copy()
                    batch_buffer.clear()
    #batch: list[ elements_in_batch-list[{data-dict},..  ]]            
  

def send_data(address:str,data_:list)->bool:       
    try:
        if len(data_)>0:
            #batch
            if type(data_) == list and type(data_[0])==dict:
                key_dev_id = data_[0]['device_id']  
                model = data_[0]['model']            
                value =json.dumps(data_)
                if SHOW_ALL_DATA_AND_LOGS: print(f"""{address},data  'model': {model},'device_id':'{key_dev_id}','details':'b','raw_data': f'{value}'""")

                httpx.post(address, json={'model': f'{model}','device_id':f'{key_dev_id}','details':'b','raw_data': f'{value}'})
                return True
            
            #stream
            elif type(data_) == dict:
                key_dev_id = data_['device_id'] 
                model = data_['model'] 
                value =json.dumps(data_)
                if SHOW_ALL_DATA_AND_LOGS: print(f"""{address},data  'model': {model},'device_id':'{key_dev_id}','details':'s','raw_data': f'{value}'""")

                httpx.post(address, json={'model': f'{model}','device_id':f'{key_dev_id}','details':'s','raw_data': f'{value}'})
                return True

            else:
                key_dev_id = "error"
                raise      
    except Exception as e:
        print(f"Error during send {e}")
        return False

async def run_realtime(sim: DeviceSimulator, mode: str, interval_sec: int, batch_size: int,address_to_send:str = None):
    stream_elapsed = 0
    batch_buffer = []

    while True:
        await asyncio.sleep(sim.step_seconds)
        stream_elapsed += sim.step_seconds
        payload = sim.step(datetime.now(timezone.utc))

        if stream_elapsed >= interval_sec:
            stream_elapsed = 0

            if mode == 'stream':
                if address_to_send:
                    send_data(address_to_send,payload)
                else:
                    print(json.dumps(payload), flush=True)

            elif mode == 'batch':
                batch_buffer.append(payload)
                if len(batch_buffer) >= batch_size:
                    if address_to_send:
                        send_data(address_to_send,batch_buffer)
                    else:
                        print(json.dumps(batch_buffer), flush=True)
                    batch_buffer.clear()



if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Symulator czujników i pomp IoT")
    
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("-stream", action="store_true", help="Tryb streamingu (pojedyncze rekordy)")
    group.add_argument("-batch", action="store_true", help="Tryb paczkowania (tablice rekordów)")
    
    parser.add_argument("-interval", default="5", type=str, help="Interwał emisji pomiaru, np. 5, 1min, 5min")
    parser.add_argument("-batch_size", default=10, type=int, help="Liczba rekordów w paczce batch")
    parser.add_argument("-model", type=str, required=True, choices=list(MODELS_CONFIG.keys()), help="Model urządzenia")
    parser.add_argument("-pump_on", action="store_true", help="Ręczne włączenie pompy (dla modeli manualnych)")
    parser.add_argument("-device_id", type=str, default=None, help="Unikalne ID pompy/czujnika")
    parser.add_argument("-generate_history", type=str, default=None, help="Wygeneruj dane historyczne wstecz i zakończ, np. 5d, 12h")
    parser.add_argument("-showlogs",  action="store_true", help="It will show flow of data to send")

    args = parser.parse_args()
    api_address = TELEMETRY_COLLECTOR_URL

    mode = "stream" if args.stream else "batch"
    interval = parse_duration(args.interval)
    dev_id = args.device_id or os.environ.get("HOSTNAME") or f"pump-{str(uuid.uuid4())[:6]}"

    simulator = DeviceSimulator(model=args.model, device_id=dev_id, manual_pump_on=args.pump_on)

    if args.showlogs: SHOW_ALL_DATA_AND_LOGS = True

    if args.generate_history:
        history_seconds = parse_duration(args.generate_history)
        history_stream_batch_size = 9
        get_stream_batch = []
        i=0
        for chunk in generate_history(simulator, mode, interval, args.batch_size, history_seconds):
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
            asyncio.run(run_realtime(simulator, mode, interval, args.batch_size,api_address))
        except KeyboardInterrupt:
            pass