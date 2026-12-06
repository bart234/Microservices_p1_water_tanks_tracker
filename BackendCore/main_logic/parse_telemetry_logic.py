from BackendCore.models.models_pydantic_structures.telemetry_request import TelemetryRequest

def parse_TelemetryRaw_to_cmd_args(telemetry:TelemetryRequest) -> list:
    list_with_args = []
    try:
        list_with_args = [f"-{telemetry.mode}",'-interval',f"{telemetry.interval}"]
        if telemetry.mode == 'batch':
            list_with_args.append('-batch_size')
            list_with_args.append(telemetry.batch_size)
        list_with_args.append('-model')
        list_with_args.append(telemetry.model)
        list_with_args.append('-device_id')
        list_with_args.append(telemetry.device_id) 
        if telemetry.pump_on:
            list_with_args.append('-pump_on')
        if telemetry.showlogs:
            list_with_args.append('-showlogs')
        return list_with_args
    except Exception as e:
        print(f"Error during: parse_TelemetryRaw_to_cmd_args: {e}")
        raise