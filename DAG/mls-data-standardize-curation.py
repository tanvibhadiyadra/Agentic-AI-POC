#####################################
# DAG for loading All MLS curated
# data in snowflake TZ database
#####################################

from datetime import timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
import airflow.utils.dates
import logging
import boto3
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from airflow.models import Variable

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    dag_id='mls-data-standardize-curation',
    default_args=default_args,
    schedule_interval='30 7 * * *',  # calling daily at 7:30 AM
    catchup=False,
    dagrun_timeout=timedelta(minutes=60),
    max_active_runs=1,
    on_failure_callback=email_alert
)


# Snowflake basic authentication and database detail
def get_snowflake_info(ssm_client):
    logging.info('Getting s env info')
    env_value = Variable.get("env")

    snf_acc_param = ssm_client.get_parameter(
        Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    snf_user_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')

    snf_key_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}

    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'MLS'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'
    return env_var


def load_CURATED_MASTER_MLS_STANDARDIZE_DATA():
    s = snowflake_audit()
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    try:
        task_id = 'load_CURATED_MASTER_MLS_STANDARDIZE_DATA'
        params = {'snowflake_user': sf_secret['snf_user'],
                  'password': sf_secret['snf_key'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
                  }
        snowflake_cur = SnowflakeCursor(params)
        # env = sf_secret['env']
        env_cap_value = sf_secret['database'].split('_')[0]
        s.start_audit(snowflake_cur, 'CURATED_MASTER_MLS_STANDARDIZE_DATA',
                      sf_secret['schema'], dag.dag_id, task_id)
        sq1 = ("CREATE OR REPLACE TABLE " + sf_secret['database'] +
               "." + sf_secret['schema'] +
               ".CURATED_MASTER_MLS_STANDARDIZE_DATA as select " +
               "ABOVEGRADEFINISHEDAREA, " +
               "ABOVEGRADEFINISHEDAREAUNITS, " +
               "ARCHITECTURALSTYLE, " +
               "ASSOCIATIONAMENITIES, " +
               "ASSOCIATIONFEE, " +
               "ASSOCIATIONFEE2, " +
               "ASSOCIATIONFEE2FREQUENCY, " +
               "ASSOCIATIONFEEFREQUENCY, " +
               "ASSOCIATIONFEEINCLUDES, " +
               "ASSOCIATIONNAME, " +
               "ASSOCIATIONNAME2, " +
               "ASSOCIATIONPHONE, " +
               "ASSOCIATIONPHONE2, " +
               "ASSOCIATIONYN, " +
               "ATTACHEDGARAGEYN, " +
               "AVAILABILITYDATE, " +
               "BASEMENT, " +
               "BATHROOMSFULL, " +
               "BATHROOMSHALF, " +
               "BATHROOMSONEQUARTER, " +
               "BATHROOMSPARTIAL, " +
               "BATHROOMSTHREEQUARTER, " +
               "BATHROOMSTOTALDECIMAL, " +
               "BATHROOMSTOTALINTEGER, " +
               "BEDROOMSTOTAL, " +
               "BELOWGRADEFINISHEDAREA, " +
               "BELOWGRADEFINISHEDAREAUNITS, " +
               "BRIDGEMODIFICATIONTIMESTAMP, " +
               "BUILDERMODEL, " +
               "BUILDERNAME, " +
               "BUILDINGAREATOTAL, " +
               "BUILDINGAREAUNITS, " +
               "BUILDINGFEATURES, " +
               "CANCELATIONDATE, " +
               "CARPORTSPACES, " +
               "CARPORTYN, " +
               "CITY, " +
               "CITYREGION, " +
               "CLOSEDATE, " +
               "CLOSEPRICE, " +
               "COMMUNITYFEATURES, " +
               "COOLING, " +
               "COOLINGYN, " +
               "COORDINATES_NEW as COORDINATES, " +
               "COUNTYORPARISH, " +
               "COVEREDSPACES, " +
               "DAYSONMARKET, " +
               "DISCLOSURES, " +
               "DISTANCETOGASCOMMENTS, " +
               "DOCUMENTSCHANGETIMESTAMP, " +
               "ELEMENTARYSCHOOL, " +
               "ELEMENTARYSCHOOLDISTRICT, " +
               "EXCLUSIONS, " +
               "EXTERIORFEATURES, " +
               "FIREPLACESTOTAL, " +
               "FIREPLACEYN, " +
               "FLOORING, " +
               "FOUNDATIONDETAILS, " +
               "FRONTAGETYPE, " +
               "GARAGESPACES, " +
               "GARAGEYN, " +
               "HABITABLERESIDENCEYN, " +
               "HEATING, " +
               "HEATINGYN, " +
               "HIGHSCHOOL, " +
               "HIGHSCHOOLDISTRICT, " +
               "latitude_final as LATITUDE, " +
               "LEVELS, " +
               "LISTAGENTAOR, " +
               "LISTAGENTEMAIL, " +
               "LISTAGENTEMAILVALIDYN, " +
               "LISTAGENTFULLNAME, " +
               "LISTAGENTMOBILEPHONE, " +
               "LISTAGENTOFFICEPHONE, " +
               "LISTAGENTOFFICEPHONEEXT, " +
               "LISTAGENTPREFERREDPHONE, " +
               "LISTAGENTPREFERREDPHONEEXT, " +
               "LISTINGCONTRACTDATE, " +
               "LISTINGID, " +
               "LISTINGKEY, " +
               "LISTINGKEYNUMERIC, " +
               "LISTPRICE, " +
               "LIVINGAREA, " +
               "LIVINGAREAUNITS, " +
               "longitude_final as LONGITUDE, " +
               "LOTSIZEACRES, " +
               "LOTSIZESQUAREFEET, " +
               "MAINLEVELBATHROOMS, " +
               "MAINLEVELBEDROOMS, " +
               "MAJORCHANGETIMESTAMP, " +
               "MEDIA, " +
               "MIDDLEORJUNIORSCHOOL, " +
               "MIDDLEORJUNIORSCHOOLDISTRICT, " +
               "MLSSTATUS, " +
               "MODIFICATIONTIMESTAMP, " +
               "NEWCONSTRUCTIONYN, " +
               "OFFMARKETTIMESTAMP, " +
               "ONMARKETTIMESTAMP, " +
               "OPENPARKINGSPACES, " +
               "OPENPARKINGYN, " +
               "ORIGINALENTRYTIMESTAMP, " +
               "ORIGINALLISTPRICE, " +
               "PARCELNUMBER, " +
               "PARKINGFEATURES, " +
               "PARKINGTOTAL, " +
               "PENDINGTIMESTAMP, " +
               "PHOTOSCHANGETIMESTAMP, " +
               "POOLFEATURES, " +
               "POOLPRIVATEYN, " +
               "POSTALCITY, " +
               "POSTALCODE_NEW as POSTALCODE, " +
               "POSTALCODEPLUS4, " +
               "PRICECHANGETIMESTAMP, " +
               "PRIVATEREMARKS, " +
               "PROFESSIONALMANAGEMENTEXPENSE, " +
               "PROPERTYATTACHEDYN, " +
               "PROPERTYSUBTYPE, " +
               "PROPERTYTYPE, " +
               "PUBLICREMARKS, " +
               "RENTCONTROLYN, " +
               "ROADFRONTAGETYPE, " +
               "ROOF, " +
               "SENIORCOMMUNITYYN, " +
               "SEWER, " +
               "SPAYN, " +
               "SPECIALLISTINGCONDITIONS, " +
               "STANDARDSTATUS, " +
               "stateorprovince_new as STATEORPROVINCE, " +
               "STATEREGION, " +
               "STATUSCHANGETIMESTAMP, " +
               "STORIES, " +
               "STORIESTOTAL, " +
               "STREETDIRPREFIX, " +
               "STREETDIRSUFFIX, " +
               "STREETNAME, " +
               "STREETNUMBER, " +
               "STREETNUMBERNUMERIC, " +
               "STREETSUFFIX, " +
               "STREETSUFFIXMODIFIER, " +
               "STRUCTURETYPE, " +
               "SUBDIVISIONNAME, " +
               "TAXANNUALAMOUNT, " +
               "TAXASSESSEDVALUE, " +
               "TAXLEGALDESCRIPTION, " +
               "TAXOTHERANNUALASSESSMENTAMOUNT, " +
               "TAXYEAR, " +
               "TOTALACTUALRENT, " +
               "TOWNSHIP, " +
               "UNITNUMBER, " +
               "UNPARSEDADDRESS, " +
               "VIDEOSCHANGETIMESTAMP, " +
               "VIRTUALTOURURLBRANDED, " +
               "VIRTUALTOURURLUNBRANDED, " +
               "VIRTUALTOURURLZILLOW, " +
               "WALKSCORE, " +
               "WATERFRONTYN, " +
               "YEARBUILT, " +
               "YEARBUILTEFFECTIVE, " +
               "ZONING, " +
               "ZONINGDESCRIPTION, " +
               "SQUAREFEET, " +
               "BATHROOMSTOTAL, " +
               "MLSEXTRACTID, " +
               "LISTINGPRICELASTCHANGEDATETS, " +
               "LISTINGSTATUSLASTCHANGEDATETS, " +
               "AS_OF_DT_HR, " +
               "PREVIOUSLISTPRICE, " +
               "PREVIOUSMLSSTATUS, " +
               "A.MARKETPLACE AS MARKETPLACE_OLD, " +
               "MARKETPLACE_ZONE AS MARKETPLACE," +
               "FEED, " +
               "TYPE, " +
               "FullAddress, " +
               "PREVIOUSADDRESS, " +
               "CURATED_MODIFICATIONTIMESTAMP, " +
               "DAYS_ON_MARKET_CALCULATED, " +
               "SECURITYDEPOSIT, " +
               "LAUNDRYFEATURES, " +
               "APPLIANCES, " +
               "UTILITIES, " +
               "PETSALLOWED, " +
               "WINDOWFEATURES, " +
               " case when is_deleted = 1 and reason_of_deleted ilike " +
               "'StreetName%' " +
               " and LENGTH(TRIM(FULLADDRESS, ' '))" +
               " < LENGTH(TRIM(PREVIOUSADDRESS, ' '))  then  0 " +
               " when is_deleted = 0 then case when POSTALCODE_NEW::NUMBER" +
               " not between 00500 AND 99951 or POSTALCODE_NEW is null then 1 " +
               " when (LATITUDE not between L.LATITUDE_MIN and L.LATITUDE_MAX  or " +
               " LONGITUDE not between L.LONGITUDE_MIN and L.LONGITUDE_MAX) then 1" +
               " else 0 end" +
               " else is_deleted end as is_deleted, " +
               " case when is_deleted = 1 and reason_of_deleted ilike " +
               "'StreetName%' " +
               " and LENGTH(TRIM(FULLADDRESS, ' '))" +
               " < LENGTH(TRIM(PREVIOUSADDRESS, ' '))  then  NULL " +
               " when is_deleted = 0 then case when POSTALCODE_NEW::NUMBER" +
               " not between 00500 AND 99951 or POSTALCODE_NEW is null " +
               "then 'Postalcode Not Valid' " +
               " when LATITUDE not between  L.LATITUDE_MIN and L.LATITUDE_MAX or " +
               " LONGITUDE not between L.LONGITUDE_MIN and L.LONGITUDE_MAX " +
               "then 'Longitude and latitude are outside region'" +
               "else reason_of_deleted end else reason_of_deleted end as  " +
               "reason_of_deleted FROM ")
        sq2 = ("( select ABOVEGRADEFINISHEDAREA, " +
               "ABOVEGRADEFINISHEDAREAUNITS, " +
               "REPLACE(REPLACE(REPLACE(TRIM(ARCHITECTURALSTYLE,'[]'" +
               "), ',',', '),'\"',''),'  ',' ') as ARCHITECTURALSTYLE, " +
               "ASSOCIATIONAMENITIES, " +
               "ASSOCIATIONFEE, " +
               "ASSOCIATIONFEE2, " +
               "CASE WHEN ( CASE WHEN TRIM(ASSOCIATIONFEE2FREQUENCY) != " +
               "TRIM(ASSOCIATIONFEEFREQUENCY) THEN " +
               "TRIM(ASSOCIATIONFEEFREQUENCY)" +
               "WHEN TRIM(ASSOCIATIONFEE2FREQUENCY) = TRIM(ASSOCIATIONFEE" +
               "FREQUENCY) THEN TRIM(ASSOCIATIONFEE2FREQUENCY) " +
               "ELSE NULL END ) = '' THEN NULL " +
               "ELSE (CASE WHEN TRIM(ASSOCIATIONFEE2FREQUENCY) != " +
               "TRIM(ASSOCIATIONFEEFREQUENCY) " +
               "THEN TRIM(ASSOCIATIONFEEFREQUENCY) WHEN TRIM(ASSOCIATION" +
               "FEE2FREQUENCY) = TRIM(ASSOCIATIONFEEFREQUENCY) THEN " +
               "TRIM(ASSOCIATIONFEE2FREQUENCY) ELSE NULL " +
               "END) END AS ASSOCIATIONFEE2FREQUENCY,  " +
               "CASE WHEN TRIM(ASSOCIATIONFEEFREQUENCY) = '' THEN NULL " +
               "ELSE ASSOCIATIONFEEFREQUENCY END AS " +
               "ASSOCIATIONFEEFREQUENCY, " +
               "REPLACE(REPLACE(REPLACE(TRIM(ASSOCIATIONFEEINCLUDES, '[]'" +
               "),',',', '),'\"',''),'  ',' ') as " +
               "ASSOCIATIONFEEINCLUDES, " +
               "ASSOCIATIONNAME, " +
               "ASSOCIATIONNAME2, " +
               "ASSOCIATIONPHONE, " +
               "ASSOCIATIONPHONE2, " +
               "IFNULL(ASSOCIATIONYN, FALSE) as ASSOCIATIONYN, " +
               "IFNULL(ATTACHEDGARAGEYN, FALSE) as ATTACHEDGARAGEYN, " +
               "AVAILABILITYDATE, " +
               "REPLACE(REPLACE(REPLACE(TRIM(BASEMENT, '[]'), ',', ', '" +
               "),'\"',''),'  ',' ') as BASEMENT, " +
               "BATHROOMSFULL, " +
               "BATHROOMSHALF, " +
               "BATHROOMSONEQUARTER, " +
               "BATHROOMSPARTIAL, " +
               "BATHROOMSTHREEQUARTER, " +
               "BATHROOMSTOTALDECIMAL, " +
               "BATHROOMSTOTALINTEGER, " +
               "BEDROOMSTOTAL, " +
               "BELOWGRADEFINISHEDAREA, " +
               "BELOWGRADEFINISHEDAREAUNITS, " +
               "BRIDGEMODIFICATIONTIMESTAMP, " +
               "INITCAP(BUILDERMODEL) AS BUILDERMODEL, " +
               "INITCAP(BUILDERNAME) AS BUILDERNAME, " +
               "BUILDINGAREATOTAL, " +
               "BUILDINGAREAUNITS, " +
               "BUILDINGFEATURES, " +
               "CANCELATIONDATE, " +
               "IFNULL(CARPORTSPACES, 0) as CARPORTSPACES, " +
               "IFNULL(CARPORTYN, FALSE) as CARPORTYN, " +
               "INITCAP(CITY) as CITY, " +
               "INITCAP(CITYREGION) as CITYREGION, " +
               "CLOSEDATE, " +
               "CLOSEPRICE, " +
               "INITCAP(REPLACE(REPLACE(REPLACE(TRIM(COMMUNITYFEATURES" +
               " , '[]'), ',', ', '),'\"',''),'  ',' ')) " +
               "as COMMUNITYFEATURES, " +
               "REPLACE(REPLACE(REPLACE(TRIM(COOLING, '[]'" +
               "), ',', ', '),'\"',''),'  ', ' ') as COOLING, " +
               "IFNULL(COOLINGYN, FALSE) as COOLINGYN, " +
               "CASE WHEN COORDINATES NOT LIKE '%,%' THEN NULL ELSE COORDINATES END AS COORDINATES_NEW, " +
               "INITCAP(SPLIT_PART(COUNTYORPARISH, '-', 0)) AS  " +
               " COUNTYORPARISH, " +
               "ROUND(COVEREDSPACES) as COVEREDSPACES, " +
               "DAYSONMARKET, " +
               "DISCLOSURES, " +
               "DISTANCETOGASCOMMENTS, " +
               "DOCUMENTSCHANGETIMESTAMP, " +
               "INITCAP( CASE WHEN TRIM(ELEMENTARYSCHOOL) = '' THEN " +
               "NULL ELSE ELEMENTARYSCHOOL " +
               "END ) as ELEMENTARYSCHOOL, " +
               "INITCAP( CASE WHEN TRIM(ELEMENTARYSCHOOLDISTRICT) = '' " +
               "THEN NULL ELSE ELEMENTARYSCHOOLDISTRICT " +
               "END ) as ELEMENTARYSCHOOLDISTRICT, " +
               "EXCLUSIONS, " +
               "REPLACE(REPLACE(REPLACE(TRIM(EXTERIORFEATURES, '[]'" +
               "), ',', ', '),'\"',''),'  ',' ') as EXTERIORFEATURES, " +
               "FIREPLACESTOTAL, " +
               "IFNULL(FIREPLACEYN, FALSE) as FIREPLACEYN, " +
               "REPLACE(REPLACE(REPLACE(TRIM(FLOORING, '[]'" +
               "), ',', ', '),'\"',''),'  ',' ') as FLOORING, " +
               "REPLACE(REPLACE(REPLACE(TRIM(FOUNDATIONDETAILS, '[]'" +
               "), ',', ', '),'\"',''),'  ',' ') as FOUNDATIONDETAILS, " +
               "FRONTAGETYPE, " +
               "ROUND(GARAGESPACES) as GARAGESPACES, " +
               "IFNULL(GARAGEYN, FALSE) as GARAGEYN, " +
               "IFNULL(HABITABLERESIDENCEYN, FALSE) as " +
               "HABITABLERESIDENCEYN, " +
               "REPLACE(REPLACE(REPLACE(TRIM(( " +
               "CASE WHEN TRIM(HEATING) = '' THEN NULL ELSE " +
               "HEATING END) , '[]'" +
               "), ',', ', '),'\"',''),'  ',' ') AS HEATING, " +
               "IFNULL(HEATINGYN, FALSE) as HEATINGYN, " +
               "INITCAP( CASE WHEN TRIM(HIGHSCHOOL) = '' THEN NULL " +
               "ELSE HIGHSCHOOL " +
               "END ) as HIGHSCHOOL, " +
               "INITCAP( CASE WHEN TRIM(HIGHSCHOOLDISTRICT) = '' THEN " +
               "NULL ELSE HIGHSCHOOLDISTRICT " +
               "END ) as HIGHSCHOOLDISTRICT, " +
               "LATITUDE, " +
               " case when split_part(trim(COORDINATES_NEW,'[]'),',',-1) > 0 then split_part(trim(COORDINATES_NEW,'[]'),',',-1) " +
               " when split_part(trim(COORDINATES_NEW,'[]'),',',0) > 0  then split_part(trim(COORDINATES_NEW,'[]'),',',0) " +
               " else split_part(trim(COORDINATES_NEW,'[]'),',', 0) end  as latitude_new, " +
               "coalesce(latitude,latitude_new) as latitude_final, " +
               "REPLACE(REPLACE(REPLACE(TRIM(LEVELS, '[]'" +
               "), ',', ', '),'\"',''),'  ',' ') as LEVELS, " +
               "LISTAGENTAOR, " +
               "LISTAGENTEMAIL, " +
               "IFNULL(RLIKE(LOWER(STRTOK(LISTAGENTEMAIL,' ,;/ \\'',1)), " +
               "'[a-zA-Z0-9_\\.-]+@[a-zA-Z0-9_\\.-]+?\\.[a-zA-Z]{2,5}')," +
               "FALSE) as LISTAGENTEMAILVALIDYN," +
               "INITCAP(LISTAGENTFULLNAME) as LISTAGENTFULLNAME, " +
               "LISTAGENTMOBILEPHONE, " +
               "LISTAGENTOFFICEPHONE, " +
               "LISTAGENTOFFICEPHONEEXT, " +
               "LISTAGENTPREFERREDPHONE, " +
               "LISTAGENTPREFERREDPHONEEXT, " +
               "LISTINGCONTRACTDATE, " +
               "m.LISTINGID, " +
               "LISTINGKEY, " +
               "LISTINGKEYNUMERIC, " +
               "LISTPRICE, " +
               "LIVINGAREA, " +
               "LIVINGAREAUNITS, " +
               "LONGITUDE, " +
               " case when split_part(trim(COORDINATES_NEW,'[]'),',',-1) < 0 then split_part(trim(COORDINATES_NEW,'[]'),',',-1) " +
               " when split_part(trim(COORDINATES_NEW,'[]'),',',0) < 0  then split_part(trim(COORDINATES_NEW,'[]'),',',0) " +
               " else split_part(trim(COORDINATES_NEW,'[]'),',',-1) end  as longitude_new, " +
               "coalesce(longitude,longitude_new) as longitude_final, " +
               "LOTSIZEACRES, " +
               "LOTSIZESQUAREFEET, " +
               "MAINLEVELBATHROOMS, " +
               "MAINLEVELBEDROOMS, " +
               "MAJORCHANGETIMESTAMP, " +
               "UPPER(m.MARKETPLACE) as MARKETPLACE, " +
               "MEDIA, " +
               "INITCAP(CASE WHEN TRIM(MIDDLEORJUNIORSCHOOL) = '' " +
               "THEN NULL ELSE MIDDLEORJUNIORSCHOOL END ) as " +
               "MIDDLEORJUNIORSCHOOL, " +
               "INITCAP(CASE WHEN TRIM(MIDDLEORJUNIORSCHOOLDISTRICT) =" +
               " '' THEN NULL " +
               "ELSE MIDDLEORJUNIORSCHOOLDISTRICT END ) as " +
               "MIDDLEORJUNIORSCHOOLDISTRICT, " +
               "MLSEXTRACTID, " +
               "CASE WHEN INITCAP(MLSSTATUS) = 'Canceled' THEN " +
               "'Cancelled' " +
               "WHEN INITCAP(MLSSTATUS) LIKE ANY ('Temp Off Market', " +
               "'Temporarily Off Market' ) THEN " +
               "'Temporarily Off-Market' " +
               "ELSE INITCAP(MLSSTATUS) END as MLSSTATUS," +
               "MODIFICATIONTIMESTAMP, " +
               "IFNULL(NEWCONSTRUCTIONYN, FALSE) as NEWCONSTRUCTIONYN, " +
               "OFFMARKETTIMESTAMP, " +
               "ONMARKETTIMESTAMP, " +
               "OPENPARKINGSPACES, " +
               "IFNULL(OPENPARKINGYN, FALSE) as OPENPARKINGYN, " +
               "ORIGINALENTRYTIMESTAMP, " +
               "ORIGINALLISTPRICE, " +
               "PARCELNUMBER, " +
               "REPLACE(REPLACE(REPLACE(TRIM(PARKINGFEATURES, '[]'" +
               "), ',', ', '),'\"','' ),'  ',' ') as PARKINGFEATURES, " +
               "PARKINGTOTAL, " +
               "PENDINGTIMESTAMP, " +
               "PHOTOSCHANGETIMESTAMP, " +
               "REPLACE(REPLACE(REPLACE(TRIM(POOLFEATURES, '[]'" +
               "), ',', ', '),'\"','' ),'  ',' ') as POOLFEATURES, " +
               "IFNULL(POOLPRIVATEYN, FALSE) as POOLPRIVATEYN, " +
               "INITCAP(POSTALCITY) as POSTALCITY, " +
               "CASE WHEN CONTAINS(m.POSTALCODE, '-') AND " +
               "SUBSTR(m.POSTALCODE, 6, 1) = '-' THEN " +
               "SUBSTR(m.POSTALCODE, 0, 5) " +
               "ELSE TRIM(m.POSTALCODE, ' ,``//') END as POSTALCODE_NEW, " +
               "CASE WHEN CONTAINS(m.POSTALCODE, '-') AND " +
               "SUBSTR(m.POSTALCODE, 6, 1) = '-' THEN " +
               "CASE WHEN POSTALCODEPLUS4 IS NULL THEN " +
               "SUBSTR(m.POSTALCODE, 7, 4) " +
               "WHEN POSTALCODEPLUS4 = '' THEN SUBSTR(m.POSTALCODE, 7, 4)" +
               " ELSE POSTALCODEPLUS4 END " +
               "ELSE POSTALCODEPLUS4 END as POSTALCODEPLUS4, " +
               "PRICECHANGETIMESTAMP, " +
               "CASE WHEN TRIM(PRIVATEREMARKS) = '' THEN NULL " +
               "ELSE PRIVATEREMARKS END AS PRIVATEREMARKS, " +
               "PROFESSIONALMANAGEMENTEXPENSE, " +
               "IFNULL(PROPERTYATTACHEDYN, FALSE) as PROPERTYATTACHEDYN, " +
               "case when trim(PROPERTYSUBTYPE) = '' then null else trim(PROPERTYSUBTYPE) end as PROPERTYSUBTYPE, " +
               "CASE WHEN TRIM(PROPERTYTYPE) = '' THEN NULL " +
               "ELSE PROPERTYTYPE END AS PROPERTYTYPE, " +
               "CASE WHEN TRIM(PUBLICREMARKS) = '' THEN NULL " +
               "ELSE PUBLICREMARKS END AS PUBLICREMARKS, " +
               "IFNULL(RENTCONTROLYN, FALSE) as RENTCONTROLYN, " +
               "REPLACE(REPLACE(REPLACE(TRIM((case when trim(ROADFRONTAGETYPE) = '' then null " +
               "else trim(ROADFRONTAGETYPE) end),'[]'), ',', ', '),'\"','' ),'  ',' ') as ROADFRONTAGETYPE, " +
               "REPLACE(REPLACE(REPLACE(TRIM(ROOF, '[]'), ',', ', '" +
               "),'\"','' ),'  ',' ') as ROOF, " +
               "IFNULL(SENIORCOMMUNITYYN, FALSE) as SENIORCOMMUNITYYN, " +
               "REPLACE(REPLACE(REPLACE(TRIM(SEWER, '[]'" +
               "), ',', ', '),'\"','' ),'  ',' ') as SEWER, " +
               "IFNULL(SPAYN, FALSE) as SPAYN, " +
               "REPLACE(REPLACE(REPLACE(TRIM(SPECIALLISTINGCONDITIONS" +
               ",'[]'), ',', ', '),'\"','' ),'  ',' ') as " +
               "SPECIALLISTINGCONDITIONS, " +
               "INITCAP( CASE WHEN TRIM(STANDARDSTATUS) = '' THEN NULL " +
               " WHEN INITCAP(STANDARDSTATUS) = 'Canceled' THEN " +
               "'Cancelled' "
               "ELSE INITCAP(STANDARDSTATUS) END ) as STANDARDSTATUS, " +
               "STATEORPROVINCE, " +
               "INITCAP(STATEREGION) AS STATEREGION, " +
               "STATUSCHANGETIMESTAMP, " +
               "STORIES, " +
               "STORIESTOTAL, " +
               "UPPER(STREETDIRPREFIX) AS STREETDIRPREFIX, " +
               "UPPER(STREETDIRSUFFIX) AS STREETDIRSUFFIX, " +
               "INITCAP(STREETNAME) AS STREETNAME, " +
               "INITCAP(STREETNUMBER) AS STREETNUMBER, " +
               "STREETNUMBERNUMERIC, " +
               "INITCAP(STREETSUFFIX) AS STREETSUFFIX, " +
               "STREETSUFFIXMODIFIER, ")
        sq3 = ("REPLACE(REPLACE(REPLACE(TRIM(STRUCTURETYPE, '[]'" +
               "), ',', ', '),'\"','' ),'  ',' ') as STRUCTURETYPE, " +
               "INITCAP(SUBDIVISIONNAME) as SUBDIVISIONNAME, " +
               "TAXANNUALAMOUNT, " +
               "TAXASSESSEDVALUE, " +
               "INITCAP( case when trim(TAXLEGALDESCRIPTION) = '' then null else trim(TAXLEGALDESCRIPTION)  end) AS TAXLEGALDESCRIPTION, " +
               "TAXOTHERANNUALASSESSMENTAMOUNT, " +
               "TAXYEAR, " +
               "TOTALACTUALRENT, " +
               "INITCAP(TOWNSHIP) as TOWNSHIP, " +
               "UNITNUMBER, " +
               "CASE WHEN LENGTH(ARRAY_TO_STRING(array_slice(split(UNPARSED" +
               "ADDRESS, ' '),-2,-1), ' ')) = 2 then UPPER(ARRAY_TO_STRING(" +
               "array_slice(split(UNPARSEDADDRESS, ' '),-2,-1), ' ')) ELSE " +
               "INITCAP(ARRAY_TO_STRING(array_slice(split(UNPARSEDADDRESS, " +
               "' '),-2,-1), ' ')) END AS UNPARSEDADDRESS2, CONCAT(INITCAP(" +
               "ARRAY_TO_STRING(array_slice(split(UNPARSEDADDRESS, ' '),0,-" +
               "2), ' ')), ' ',UNPARSEDADDRESS2, ' ',  INITCAP(ARRAY_TO_STR" +
               "ING(array_slice(split(UNPARSEDADDRESS, ' '),-1,9999), ' '))" +
               ") as UNPARSEDADDRESS, "
               "VIDEOSCHANGETIMESTAMP, " +
               "case when trim(VIRTUALTOURURLBRANDED) = '' then null else trim(VIRTUALTOURURLBRANDED)  end as VIRTUALTOURURLBRANDED, " +
               "case when trim(VIRTUALTOURURLUNBRANDED) = '' then null else trim(VIRTUALTOURURLUNBRANDED)  end as VIRTUALTOURURLUNBRANDED, " +
               "case when trim(VIRTUALTOURURLZILLOW) = '' then null else trim(VIRTUALTOURURLZILLOW)  end as VIRTUALTOURURLZILLOW, " +
               "WALKSCORE, " +
               "IFNULL(WATERFRONTYN, FALSE) as WATERFRONTYN, " +
               "YEARBUILT, " +
               "CASE WHEN  YEARBUILTEFFECTIVE IS NULL THEN YEARBUILT " +
               "WHEN  YEARBUILTEFFECTIVE = 0 THEN YEARBUILT ELSE " +
               "YEARBUILTEFFECTIVE " +
               "END AS YEARBUILTEFFECTIVE, " +
               "INITCAP(ZONING) as ZONING,  " +
               "case when trim(ZONINGDESCRIPTION) = '' then null else trim(ZONINGDESCRIPTION)  end as ZONINGDESCRIPTION, " +
               "SQUAREFEET, " +
               "BATHROOMSTOTAL, " +
               "LISTINGPRICELASTCHANGEDATETS, " +
               "LISTINGSTATUSLASTCHANGEDATETS, " +
               "AS_OF_DT_HR, " +
               "PREVIOUSLISTPRICE, " +
               "CASE WHEN INITCAP(PREVIOUSMLSSTATUS) = 'Canceled' THEN " +
               "'Cancelled' " +
               "WHEN INITCAP(PREVIOUSMLSSTATUS) LIKE ANY ('Temp Off Mark" +
               "et', 'Temporarily Off Market' ) " +
               "THEN 'Temporarily Off-Market' " +
               "ELSE INITCAP(PREVIOUSMLSSTATUS) END as PREVIOUSMLSSTATUS," +
               "FEED, " +
               "TYPE, " +
               "INITCAP(SECURITYDEPOSIT)  AS SECURITYDEPOSIT, " +
               "LAUNDRYFEATURES, " +
               "APPLIANCES, " +
               "UTILITIES, " +
               "PETSALLOWED, " +
               "WINDOWFEATURES, " +
               "case " +
               "when s.state_code is null then stateorprovince " +
               "else s.state_code " +
               "end as stateorprovince_new, " +
               "trim( replace( CASE " +
               "WHEN streetnumber IS NULL " +
               "AND streetname IS NOT NULL THEN( " +
               "UPPER(coalesce(trim(STREETDIRPREFIX) || ' ', '')) || " +
               "initcap(coalesce(trim(streetname) || ' ' , '')) || " +
               "initcap(coalesce(trim(streetsuffix) || ' ', '')) || " +
               "initcap(coalesce(trim(STREETSUFFIXMODIFIER) " +
               "|| ' ' , '')) || " +
               "UPPER(coalesce(trim(STREETDIRSUFFIX)|| ' ', ''))  || " +
               "coalesce('#' || initcap(trim(unitnumber)) || ', ', '') ||" +
               " initcap(coalesce(trim(CITY) || ' ', '')) || " +
               "coalesce(trim(stateorprovince_new) || ' ', '')  || " +
               "coalesce(trim(POSTALCODE_NEW), '')) " +
               "ELSE ( " +
               "initcap(coalesce(trim(streetnumber) || ', ', '')) || " +
               "UPPER(coalesce(trim(STREETDIRPREFIX)|| ' ', ''))  || " +
               "initcap(coalesce(trim(streetname) || ' ' , '')) || " +
               "initcap(coalesce(trim(streetsuffix) || ' ', '')) || " +
               "initcap(coalesce(trim(STREETSUFFIXMODIFIER) " +
               "|| ' ' , '')) || " +
               "UPPER(coalesce(trim(STREETDIRSUFFIX)|| ' ', ''))  || " +
               "coalesce('#' || initcap(trim(unitnumber)) || ', ', '') ||" +
               "initcap(coalesce(trim(CITY)|| ' ', ''))  || " +
               "coalesce(trim(stateorprovince_new) || ' ', '')  || " +
               "coalesce(trim(POSTALCODE_NEW), '')) " +
               " END , '##', '#'))" +
               "  AS FullAddress, " +
               "CASE when m.MARKETPLACE ilike 'FLORIDA' then Case " +
               "when z.MARKETPLACE_ZONE ilike 'Tampa' or CITY ilike " +
               " 'Tampa%' then 'TAMPA' " +
               "when z.MARKETPLACE_ZONE ilike 'Orlando' or CITY ilike " +
               " 'Orlando%' then 'ORLANDO' " +
               "else m.MARKETPLACE end else m.MARKETPLACE END " +
               "AS MARKETPLACE_ZONE,  " +
               "COALESCE(BRIDGEMODIFICATIONTIMESTAMP, " +
               "MODIFICATIONTIMESTAMP " +
               ") AS CURATED_MODIFICATIONTIMESTAMP, "
               "CASE WHEN LENGTH(ARRAY_TO_STRING(array_slice(split(" +
               "o.PREVIOUS_ADDRESS, ' '),-2,-1), ' ')) = 2 then UPPER(" +
               "ARRAY_TO_STRING(array_slice(split" +
               "(o.PREVIOUS_ADDRESS, ' '),-2,-1), ' ')) ELSE INITCAP(ARRAY" +
               "_TO_STRING(array_slice(split(o.PREVIOUS_ADDRESS, ' '),-2" +
               ",-1), ' ')) END AS PREVIOUS_ADDRESS2, " +
               "CONCAT(INITCAP(ARRAY_TO_STRING(array_slice(split(o.PREVIOUS" +
               "_ADDRESS, ' '),0,-2), ' '))" +
               ", ' ',PREVIOUS_ADDRESS2, ' ',  INITCAP(ARRAY_TO_STRING(arra" +
               "y_slice(split(o.PREVIOUS_ADDRESS, ' '),-1,9999), ' '))) as " +
               "PREVIOUSADDRESS, " +
               "case " +
               "when stateorprovince_new not in ( " +
               "select state_code " +
               "from  " +
               sf_secret['database'] +
               "." + sf_secret['schema']+".STATE_CODES " +
               ") then 1 " +
               " when (StreetName is null " +
               "or StreetName='') then 1 " +
               "when LENGTH(POSTALCODE_NEW) != 5 OR " +
               "REGEXP_COUNT(POSTALCODE_NEW, '^[0-9]+$') = 0 THEN 1 " +
               "else 0 " +
               "end as is_deleted, " +
               "case " +
               "when stateorprovince_new not in ( " +
               "    select state_code " +
               "    from " + sf_secret['database'] +
               "." + sf_secret['schema'] + ".STATE_CODES " +
               ") then 'State or Provice Is Not In Standard Format' " +
               "when (StreetName is null " +
               "or StreetName='')  then " +
               " 'StreetName Is Empty' " +
               "when LENGTH(POSTALCODE_NEW) != 5 OR " +
               "REGEXP_COUNT(POSTALCODE_NEW, '^[0-9]+$') = 0 THEN " +
               "'Postalcode Not Valid'" +
               "else NULL " +
               "end reason_of_deleted, " +
               "case when standardstatus ilike 'Closed' and closedate > " +
               "listingcontractdate then (closedate - listingcontractdate)" +
               " else NULL end as DAYS_ON_MARKET_CALCULATED, " +
               "row_number() over(" +
               "PARTITION by m.marketplace ,m.type ,m.listingid, " +
               "COALESCE(m.BRIDGEMODIFICATIONTIMESTAMP, " +
               "m.MODIFICATIONTIMESTAMP) order by as_of_dt_hr ) as rn " +
               " from " + sf_secret['database'] +
               "." + sf_secret['schema']+".CURATED_MASTER_MLS_DATA m " +
               "left join " + env_cap_value + "_RZ." + sf_secret['schema'] +
               ".ZONE_POSTALCODES z on SUBSTR(POSTALCODE_NEW, 0, 5) = " +
               "z.POSTALCODE::VARCHAR " +
               "left join "+sf_secret['database'] +
               "." + sf_secret['schema'] + ".STATE_CODES s  " +
               "on upper(m.stateorprovince)=upper(s.state_name) " +
               "left join (select listingid, marketplace, unparsedaddress" +
               " as PREVIOUS_ADDRESS from (select listingid, marketplace, " +
               "unparsedaddress,row_number() over(partition by listingid," +
               "marketplace order by length(unparsedaddress) desc, " +
               "bridgemodificationtimestamp desc) as ROWOFADDRESS from " +
               sf_secret['database'] + '.' + sf_secret['schema'] +
               ".CURATED_MASTER_MLS_DATA where unparsedaddress is not null" +
               " ) where rowofaddress = 1 ) o " +
               "on m.marketplace = o.marketplace and m.listingid = " +
               "o.listingid" +
               ") A " +
               " left join " + env_cap_value + "_RZ." + sf_secret['schema'] +
               ".LAT_LONG_RANGE_MARKETPLACE L on A.MARKETPLACE_ZONE = L.MARKETPLACE " +
               " where rn = 1 ;")
        sql = sq1 + ' ' + sq2 + ' ' + sq3
        # print(sql)
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        g_sql = ("grant select on TABLE " + sf_secret['database'] +
                 "." + sf_secret['schema'] +
                 ".CURATED_MASTER_MLS_STANDARDIZE_DATA " +
                 " to role ANALYST;")
        snowflake_cur.execute(g_sql)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


# Start and end dummy task
start = DummyOperator(
    task_id='Start',
    dag=dag
)

end = DummyOperator(
    task_id='End',
    dag=dag
)

load_data_CURATED_MASTER_MLS_STANDARD_DATA = PythonOperator(
    task_id='load_data_CURATED_MASTER_MLS_STANDARD_DATA',
    python_callable=load_CURATED_MASTER_MLS_STANDARDIZE_DATA,
    dag=dag, on_failure_callback=email_alert)


start >> load_data_CURATED_MASTER_MLS_STANDARD_DATA >> end
