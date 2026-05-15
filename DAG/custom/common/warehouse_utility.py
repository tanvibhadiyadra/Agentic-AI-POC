from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from typing import Optional
import logging


class snowflakeWarehouseManipulation:
    def manipulateWarehouse(query):
        try:
            logging.info("Fetching Snowflake Credentials...")
            ssm_client = aws_utility.create_client('ssm')
            ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
            # env = aws_utility.get_param_value(ssm_client, 'env')
            params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
                      'account': ssm_params.get('/users/snowflake/account'),
                      'warehouse': ssm_params.get('/users/snowflake/account/warehouse'),
                      'database': 'SNOWFLAKE',
                      'schema': 'ACCOUNT_USAGE',
                      'snowflake_role': 'SYSADMIN'
                      }
            cursor = SnowflakeCursor(params)
            logging.info("Cursor Created.")
            cursor.execute(query)
            response = cursor.fetchone()
            logging.info(f"Response from Query Execution : {response}")
        except Exception as Error:
            logging.error(f"Query Execution Failed with Reason - {Error}")
            raise Error

    def createWarehouse(warehouseName,
                        warehouseType: Optional[str] = 'STANDARD',
                        warehouseSize: Optional[str] = 'XSMALL',
                        maxClusterCount: Optional[int] = 1,
                        minClusterCount: Optional[int] = 1,
                        scalingPolicy: Optional[str] = 'STANDARD',
                        autoSuspend: Optional[int] = 600,
                        autoResume: Optional[bool] = True,
                        initiallySuspended: Optional[bool] = False,
                        comment: Optional[str] = None,
                        enableQueryAcceleration: Optional[bool] = False,
                        queryAcceleratioinMaxScaleFactor: Optional[int] = 8,
                        statementTimeoutInSeconds: Optional[int] = 7200):
        try:
            logging.info(f"Creating Warehouse - {warehouseName}")
            warehouseCreationQuery = f'CREATE OR REPLACE WAREHOUSE {warehouseName} \
                WAREHOUSE_TYPE = {warehouseType} \
                WAREHOUSE_SIZE = {warehouseSize} \
                MAX_CLUSTER_COUNT = {maxClusterCount} \
                MIN_CLUSTER_COUNT = {minClusterCount} \
                SCALING_POLICY = {scalingPolicy} \
                AUTO_SUSPEND = {autoSuspend} \
                AUTO_RESUME = {autoResume} \
                INITIALLY_SUSPENDED = {initiallySuspended} \
                COMMENT = {comment}  \
                ENABLE_QUERY_ACCELERATION = {enableQueryAcceleration} \
                QUERY_ACCELERATION_MAX_SCALE_FACTOR = {queryAcceleratioinMaxScaleFactor} \
                STATEMENT_TIMEOUT_IN_SECONDS = {statementTimeoutInSeconds}'
            logging.info(f"Warhouse Creation Query - {warehouseCreationQuery}")
            snowflakeWarehouseManipulation.manipulateWarehouse(warehouseCreationQuery)
        except Exception as Error:
            logging.error(f"Creation of Warehouse Failed with Reason - {Error}")
            raise Error

    def dropWarehouse(warehouseName):
        try:
            logging.info(f"Dropping Warehouse - {warehouseName}")
            warehouseDropQuery = f'DROP WAREHOUSE IF EXISTS {warehouseName}'
            logging.info(f"Warhouse Drop Query - {warehouseDropQuery}")
            snowflakeWarehouseManipulation.manipulateWarehouse(warehouseDropQuery)
        except Exception as Error:
            logging.error(f"Dropping Warehouse Failed with Reason - {Error}")
            raise Error
