import boto3

# Get ssm client to retrieve rds and smtp info
client = boto3.client('ssm', region_name='us-east-1')
rds_endpoint = client.get_parameter(
    Name='/users/governance_rds/endpoint',
    WithDecryption=True
)
rds_pwd = client.get_parameter(
    Name='/users/governance_rds/password',
    WithDecryption=True
)
rds_user = client.get_parameter(
    Name='/users/governance_rds/user',
    WithDecryption=True
)
smtp_key = client.get_parameter(
    Name='/users/smtp/password',
    WithDecryption=True)
rds_user_value = rds_user.get('Parameter').get('Value')
rds_pwd_value = rds_pwd.get('Parameter').get('Value')
rds_endpoint_value = rds_endpoint.get('Parameter').get('Value')
smtp_key_value = smtp_key.get('Parameter').get('Value')


rds_url = 'sql_alchemy_conn = postgresql+psycopg2://' + \
    rds_user_value + ':' + \
    rds_pwd_value + '@' + rds_endpoint_value + ':5432/warehouse'
smtp_pwd = 'smtp_password = '+smtp_key_value

# read config file
f_in = open('/opt/airflow/airflow.cfg', 'rt')
data = f_in.read()
f_in.close()

# Open config file in write mode and update required parameters
data = data.replace(
    'executor = SequentialExecutor',
    'executor = LocalExecutor')
data = data.replace('load_examples = True', 'load_examples = False')
data = data.replace('sql_alchemy_schema =', 'sql_alchemy_schema = airflow')
data = data.replace('smtp_host = localhost', 'smtp_host = smtp.office365.com')
data = data.replace('# smtp_user =', 'smtp_user = svcDNA')
data = data.replace('smtp_port = 25', 'smtp_port = 587')
data = data.replace(
    'smtp_mail_from = airflow@example.com',
    'smtp_mail_from = svcDNA@invitationhomes.com'
)
data = data.replace(
    'sql_alchemy_conn = sqlite:////opt/airflow/airflow.db',
    rds_url
)
data = data.replace('# smtp_password =', smtp_pwd)
data = data.replace('statsd_on = False', 'statsd_on = True')
f_out = open('/opt/airflow/airflow.cfg', 'wt')
f_out.write(data)
f_out.close()
