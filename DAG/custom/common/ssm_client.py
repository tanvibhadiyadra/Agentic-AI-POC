import boto3
import logging

def get_env_val(ssm_client):
    
    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')
    return env_value


