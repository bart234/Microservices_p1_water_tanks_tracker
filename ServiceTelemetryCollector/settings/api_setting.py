import os

#consumer
DETAILED_LOGS =  os.getenv("DETAILED_LOGS",False)

#uvicorn flag set to: (to avoid all INFO:  - "POST /api/telemetrydata/ HTTP/1.1" 200 OK)
#--no-access-log