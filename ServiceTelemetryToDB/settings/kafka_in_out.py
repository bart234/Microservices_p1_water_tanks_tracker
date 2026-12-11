import os

#---------------- variable from env -----------------
KAFKA_SERVER_ADDRESS =          os.getenv("KAFKA_SERVER_ADDRESS","kafka:29092")
KAFKA_GROUP_ID =                os.getenv("KAFKA_GROUP_ID","TelemetryToDB.id")
KAFKA_WAIT_TIME_BETWEE_POOLS =  float(os.getenv("KAFKA_WAIT_TIME_BETWEE_POOLS",5)) 

#consumer 
raw_KAFKA_INCOMING_TOPICS =     os.getenv("KAFKA_INCOMING_TOPICS",'telemetry_raw')

#consumer-kafka-bulk-loading cfg
KAFKA_TIMEOUT_MS= int(os.getenv("KAFKA_TIMEOUT_MS",1000))
KAFKA_MAX_RECORDS=int(os.getenv("KAFKA_MAX_RECORDS",20))

#for Azure
KAFKA_EVENT_HUB_CONNECTION_STRING=  os.getenv("KAFKA_EVENT_HUB_CONNECTION_STRING")
KAFKA_EVENT_HUB_NAMESPACE=          os.getenv("KAFKA_EVENT_HUB_NAMESPACE")


#--------------------- just logic -------------------

if "," in raw_KAFKA_INCOMING_TOPICS:
    KAFKA_INCOMING_TOPICS = [topic.strip() for topic in raw_KAFKA_INCOMING_TOPICS.split(",")] \
                                    if raw_KAFKA_INCOMING_TOPICS else [None,None]
else:
    KAFKA_INCOMING_TOPICS = [raw_KAFKA_INCOMING_TOPICS]

if KAFKA_EVENT_HUB_CONNECTION_STRING:
        kafka_in_cfg = {'WAIT_TIME': KAFKA_WAIT_TIME_BETWEE_POOLS,      #time between pools
                        'KAFKA_TOPIC_CONSUMER' : KAFKA_INCOMING_TOPICS,
                        'KAFKA_CONSUMER_CONFIG' : {
                            "bootstrap_servers": f"{KAFKA_EVENT_HUB_NAMESPACE}.servicebus.windows.net:9093",
                            "security_protocol": "SASL_SSL",
                            "sasl_mechanism": "PLAIN",
                            "sasl_plain_username": "$ConnectionString",
                            "sasl_plain_password": KAFKA_EVENT_HUB_CONNECTION_STRING,
                            "group_id": KAFKA_GROUP_ID,
                            "auto_offset_reset": "earliest",
                            "enable_auto_commit": False
                           }
                    }     
else:
        kafka_in_cfg = { 'WAIT_TIME': KAFKA_WAIT_TIME_BETWEE_POOLS,      #time between pools
                        'KAFKA_TOPIC_CONSUMER' : KAFKA_INCOMING_TOPICS,
                        'KAFKA_CONSUMER_CONFIG' : {
                                                "bootstrap_servers": KAFKA_SERVER_ADDRESS,
                                                "group_id": KAFKA_GROUP_ID,
                                                "auto_offset_reset": "earliest",
                                                "enable_auto_commit": False}
                        }