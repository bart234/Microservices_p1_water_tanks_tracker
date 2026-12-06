import os

#kafka general
KAFKA_SERVER_ADDRESS =          os.getenv("KAFKA_SERVER_ADDRESS","kafka:29092")
KAFKA_GROUP_ID =                os.getenv("KAFKA_GROUP_ID","Telemetry.id")

#producer
KAFKA_TOPIC_OUTGOING=           os.getenv("KAFKA_TOPIC_OUTGOING","telemetry_raw")

#for Azure
KAFKA_EVENT_HUB_CONNECTION_STRING=  os.getenv("KAFKA_EVENT_HUB_CONNECTION_STRING")
KAFKA_EVENT_HUB_NAMESPACE=          os.getenv("KAFKA_EVENT_HUB_NAMESPACE")




if KAFKA_EVENT_HUB_CONNECTION_STRING:
    #topic.message - 'topic' will be replaced by expected service like: sms_service.message or email_service.message
        kafka_out_cfg = {'KAFKA_TOPIC_PRODUCER':KAFKA_TOPIC_OUTGOING,       
                        'KAFKA_PRODUCER_CONFIG' : {
                            'bootstrap_servers':f"{KAFKA_EVENT_HUB_NAMESPACE}.servicebus.windows.net:9093",
                            "security_protocol": "SASL_SSL",
                            "sasl_mechanism": "PLAIN",
                            "sasl_username": "$ConnectionString",
                            "sasl_password": KAFKA_EVENT_HUB_CONNECTION_STRING,
                            "acks": "all",
                            "retries": 10,
                            "retry_backoff_ms": 500,
                            "linger_ms": 5,
                            "batch_num_messages": 1000,
                            "request_timeout_ms": 30000,
                            "message_timeout_ms": 60000,
                            "connections_max_idle_ms": 180000}
                    }
else:
        #topic.message - 'topic' will be replaced by expected service like: sms_service.message or email_service.message
        kafka_out_cfg = {'KAFKA_TOPIC_PRODUCER':KAFKA_TOPIC_OUTGOING,       
                        'KAFKA_PRODUCER_CONFIG' :
                                {'bootstrap_servers':KAFKA_SERVER_ADDRESS,
                                 "connections_max_idle_ms": 180000}
                        }
