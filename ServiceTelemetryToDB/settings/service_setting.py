# # ---------------- service messaging and loging setting---------------
service_setting = {
                    "service_name":     'Telemetry from kafka to db',             
                    "log_description":  "Telemetry -> Recived:",
                    "service_callback":    "TELEMETRY -> KAFKA(Delivered) -> DB",
                    "notification_callback": "TELEMETRY -> KAFKA(Delivered) -> DB",
                    }   