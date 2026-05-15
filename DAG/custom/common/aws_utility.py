import boto3


class aws_utility:

    @staticmethod
    def create_client(type, region_name_value='us-east-1'):
        session = boto3.session.Session()
        return session.client(type, region_name=region_name_value)

    @staticmethod
    def get_param_value(ssm_client, name):
        get_param = ssm_client.get_parameter(Name=name, WithDecryption=True)
        return get_param.get('Parameter').get('Value')

    @staticmethod
    def get_ssm_params_by_path(ssm_client, ssm_param_by_path):

        response = ssm_client.get_parameters_by_path(
            Path=ssm_param_by_path,
            WithDecryption=True,
            Recursive=True
        )
        ssm_params = {param['Name']: param['Value'] for param in response['Parameters']}

        return ssm_params
