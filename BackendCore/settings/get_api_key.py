import os
from BackendCore.settings.db_setting import get_secrets_from_file

#consumer
EXPECTED_API_KEY =  get_secrets_from_file(os.getenv("EXPECTED_API_KEY_FILE"),"EXPECTED_API_KEY")