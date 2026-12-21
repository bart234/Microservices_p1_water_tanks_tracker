import os

#consumer
KAFKA_WAIT_TIME_BETWEE_POOLS =  int(os.getenv("KAFKA_WAIT_TIME_BETWEE_POOLS",5)) 
KAFKA_SERVER_ADDRESS =          os.getenv("KAFKA_SERVER_ADDRESS","kafka:29092")
raw_KAFKA_INCOMING_TOPICS =     os.getenv("KAFKA_INCOMING_TOPICS") #front_api_return_msg,front_api_message_service
KAFKA_GROUP_ID =                os.getenv("KAFKA_GROUP_ID","Api_feedback_loop.id") #api_feedback_loop

#producer
KAFKA_TOPIC_TEMPLATE=           os.getenv("KAFKA_TOPIC_TEMPLATE","None")

#for Azure
KAFKA_EVENT_HUB_CONNECTION_STRING=  os.getenv("KAFKA_EVENT_HUB_CONNECTION_STRING")
KAFKA_EVENT_HUB_NAMESPACE=          os.getenv("KAFKA_EVENT_HUB_NAMESPACE")



if raw_KAFKA_INCOMING_TOPICS and "," in raw_KAFKA_INCOMING_TOPICS:
    KAFKA_INCOMING_TOPICS = [topic.strip() for topic in raw_KAFKA_INCOMING_TOPICS.split(",")] \
                                    if raw_KAFKA_INCOMING_TOPICS else ['notification_service','front_api_return_msg']
else:
    KAFKA_INCOMING_TOPICS = [raw_KAFKA_INCOMING_TOPICS]

if KAFKA_EVENT_HUB_CONNECTION_STRING:
    
        kafka_in_cfg = {'WAIT_TIME': KAFKA_WAIT_TIME_BETWEE_POOLS,      #time between pools
                        'KAFKA_TOPIC_CONSUMER' : KAFKA_INCOMING_TOPICS,
                        'KAFKA_CONSUMER_CONFIG' : {
                            "bootstrap.servers": f"{KAFKA_EVENT_HUB_NAMESPACE}.servicebus.windows.net:9093",
                            "security.protocol": "SASL_SSL",
                            "sasl.mechanism": "PLAIN",
                            "sasl.username": "$ConnectionString",
                            "sasl.password": KAFKA_EVENT_HUB_CONNECTION_STRING,
                            "group.id": KAFKA_GROUP_ID,
                            "auto.offset.reset": "earliest"}
                    }

    #topic.message - 'topic' will be replaced by expected service like: sms_service.message or email_service.message
        kafka_out_cfg = {'KAFKA_TOPIC_PRODUCER':KAFKA_TOPIC_TEMPLATE,       
                        'KAFKA_PRODUCER_CONFIG' : {
                            'bootstrap.servers':f"{KAFKA_EVENT_HUB_NAMESPACE}.servicebus.windows.net:9093",
                            "security.protocol": "SASL_SSL",
                            "sasl.mechanism": "PLAIN",
                            "sasl.username": "$ConnectionString",
                            "sasl.password": KAFKA_EVENT_HUB_CONNECTION_STRING,
                            "acks": "all",
                            "retries": 10,
                            "retry.backoff.ms": 500,
                            "linger.ms": 5,
                            "batch.num.messages": 1000,
                            "request.timeout.ms": 30000,
                            "message.timeout.ms": 60000}
                    }
else:
        kafka_in_cfg = { 'WAIT_TIME': 5,      #time between pools
                        'KAFKA_TOPIC_CONSUMER' : KAFKA_INCOMING_TOPICS,
                        'KAFKA_CONSUMER_CONFIG' : {
                                                "bootstrap.servers": KAFKA_SERVER_ADDRESS,
                                                "group.id": KAFKA_GROUP_ID,
                                                "auto.offset.reset": "earliest"}
                        }

        #topic.message - 'topic' will be replaced by expected service like: sms_service.message or email_service.message
        kafka_out_cfg = {'KAFKA_TOPIC_PRODUCER':KAFKA_TOPIC_TEMPLATE,       
                        'KAFKA_PRODUCER_CONFIG' :
                                {'bootstrap.servers':KAFKA_SERVER_ADDRESS}
                        }
