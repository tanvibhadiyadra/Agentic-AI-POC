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

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    dag_id='sdlf-all-mls-curated-data-snowflake-load',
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
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')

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

    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'MLS'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
        env_var['stg_database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
        env_var['stg_database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_TZ'
        env_var['stg_database'] = 'DEV_RZ'
    return env_var


session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')
sf_secret = get_snowflake_info(client)
params = {'snowflake_user': sf_secret['snf_user'],
          'password': sf_secret['snf_key'],
          'account': sf_secret['snf_account'],
          'warehouse': sf_secret['warehouse'],
          'database': sf_secret['database'],
          'schema': sf_secret['schema'],
          'snowflake_role': 'sysadmin'
          }
env = sf_secret['env']


def load_MLS_CURATED_TABLE(**kwargs):
    s = snowflake_audit()
    try:
        task_id = 'load_data_CURATED_'+kwargs['datasetid']+'_'+kwargs['type']
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'CURATED_MASTER_MLS_DATA',
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = (
            "copy into " + sf_secret['database'] +
            "." + sf_secret['schema'] +
            ".CURATED_MASTER_MLS_DATA  from ( select " +
            "nullif($1:AboveGradeFinishedArea::varchar,'NULL'), " +
            "nullif($1:AboveGradeFinishedAreaUnits::varchar,'NULL'), " +
            "nullif($1:ArchitecturalStyle::varchar,'NULL'), " +
            "nullif($1:AssociationAmenities::varchar,'NULL'), " +
            "nullif($1:AssociationFee::varchar,'NULL'), " +
            "nullif($1:AssociationFee2::varchar,'NULL'), " +
            "nullif($1:AssociationFee2Frequency::varchar,'NULL'), " +
            "nullif($1:AssociationFeeFrequency::varchar,'NULL'), " +
            "nullif($1:AssociationFeeIncludes::varchar,'NULL'), " +
            "nullif($1:AssociationName::varchar,'NULL'), " +
            "nullif($1:AssociationName2::varchar,'NULL'), " +
            "nullif($1:AssociationPhone::varchar,'NULL'), " +
            "nullif($1:AssociationPhone2::varchar,'NULL'), " +
            "nullif($1:AssociationYN::varchar,'NULL'), " +
            "nullif($1:AttachedGarageYN::varchar,'NULL'), " +
            "nullif($1:AvailabilityDate::varchar,'NULL'), " +
            "nullif($1:Basement::varchar,'NULL'), " +
            "nullif($1:BathroomsFull::varchar,'NULL'), " +
            "nullif($1:BathroomsHalf::varchar,'NULL'), " +
            "nullif($1:BathroomsOneQuarter::varchar,'NULL'), " +
            "nullif($1:BathroomsPartial::varchar,'NULL'), " +
            "nullif($1:BathroomsThreeQuarter::varchar,'NULL'), " +
            "nullif($1:BathroomsTotalDecimal::varchar,'NULL'), " +
            "nullif($1:BathroomsTotalInteger::varchar,'NULL'), " +
            "nullif($1:BedroomsTotal::varchar,'NULL'), " +
            "nullif($1:BelowGradeFinishedArea::varchar,'NULL'), " +
            "nullif($1:BelowGradeFinishedAreaUnits::varchar,'NULL'), " +
            "nullif($1:BridgeModificationTimestamp::varchar,'NULL'), " +
            "nullif($1:BuilderModel::varchar,'NULL'), " +
            "nullif($1:BuilderName::varchar,'NULL'), " +
            "nullif($1:BuildingAreaTotal::varchar,'NULL'), " +
            "nullif($1:BuildingAreaUnits::varchar,'NULL'), " +
            "nullif($1:BuildingFeatures::varchar,'NULL'), " +
            "nullif($1:CancelationDate::varchar,'NULL'), " +
            "nullif($1:CarportSpaces::varchar,'NULL'), " +
            "nullif($1:CarportYN::varchar,'NULL'), " +
            "UPPER(nullif($1:City::varchar,'NULL')), " +
            "UPPER(nullif($1:CityRegion::varchar,'NULL')), " +
            "nullif($1:CloseDate::varchar,'NULL'), " +
            "nullif($1:ClosePrice::varchar,'NULL'), " +
            "nullif($1:CommunityFeatures::varchar,'NULL'), " +
            "nullif($1:Cooling::varchar,'NULL'), " +
            "nullif($1:CoolingYN::varchar,'NULL'), " +
            "nullif($1:Coordinates::varchar,'NULL'), " +
            "UPPER(nullif($1:CountyOrParish::varchar,'NULL')), " +
            "nullif($1:CoveredSpaces::varchar,'NULL'), " +
            "nullif($1:DaysOnMarket::varchar,'NULL'), " +
            "nullif($1:Disclosures::varchar,'NULL'), " +
            "nullif($1:DistanceToGasComments::varchar,'NULL'), " +
            "nullif($1:DocumentsChangeTimestamp::varchar,'NULL'), " +
            "UPPER(nullif($1:ElementarySchool::varchar,'NULL')), " +
            "UPPER(nullif($1:ElementarySchoolDistrict::varchar,'NULL')), " +
            "nullif($1:Exclusions::varchar,'NULL'), " +
            "nullif($1:ExteriorFeatures::varchar,'NULL'), " +
            "nullif($1:FireplacesTotal::varchar,'NULL'), " +
            "nullif($1:FireplaceYN::varchar,'NULL'), " +
            "nullif($1:Flooring::varchar,'NULL'), " +
            "nullif($1:FoundationDetails::varchar,'NULL'), " +
            "nullif($1:FrontageType::varchar,'NULL'), " +
            "nullif($1:GarageSpaces::varchar,'NULL'), " +
            "nullif($1:GarageYN::varchar,'NULL'), " +
            "nullif($1:HabitableResidenceYN::varchar,'NULL'), " +
            "nullif($1:Heating::varchar,'NULL'), " +
            "nullif($1:HeatingYN::varchar,'NULL'), " +
            "UPPER(nullif($1:HighSchool::varchar,'NULL')), " +
            "UPPER(nullif($1:HighSchoolDistrict::varchar,'NULL')), " +
            "nullif($1:Latitude::varchar,'NULL'), " +
            "nullif($1:Levels::varchar,'NULL'), " +
            "nullif($1:ListAgentAOR::varchar,'NULL'), " +
            "nullif($1:ListAgentEmail::varchar,'NULL'), " +
            "nullif($1:ListAgentFullName::varchar,'NULL'), " +
            "nullif($1:ListAgentMobilePhone::varchar,'NULL'), " +
            "nullif($1:ListAgentOfficePhone::varchar,'NULL'), " +
            "nullif($1:ListAgentOfficePhoneExt::varchar,'NULL'), " +
            "nullif($1:ListAgentPreferredPhone::varchar,'NULL'), " +
            "nullif($1:ListAgentPreferredPhoneExt::varchar,'NULL'), " +
            "nullif($1:ListingContractDate::varchar,'NULL'), " +
            "nullif($1:ListingId::varchar,'NULL'), " +
            "nullif($1:ListingKey::varchar,'NULL'), " +
            "nullif($1:ListingKeyNumeric::varchar,'NULL'), " +
            "nullif($1:ListPrice::varchar,'NULL'), " +
            "nullif($1:LivingArea::varchar,'NULL'), " +
            "nullif($1:LivingAreaUnits::varchar,'NULL'), " +
            "nullif($1:Longitude::varchar,'NULL'), " +
            "nullif($1:LotSizeAcres::varchar,'NULL'), " +
            "nullif($1:LotSizeSquareFeet::varchar,'NULL'), " +
            "nullif($1:MainLevelBathrooms::varchar,'NULL'), " +
            "nullif($1:MainLevelBedrooms::varchar,'NULL'), " +
            "nullif($1:MajorChangeTimestamp::varchar,'NULL'), " +
            "nullif($1:Media::varchar,'NULL'), " +
            "UPPER(nullif($1:MiddleOrJuniorSchool::varchar,'NULL')), " +
            "UPPER(" +
            "nullif($1:MiddleOrJuniorSchoolDistrict::varchar,'NULL')), " +
            "nullif($1:MlsStatus::varchar,'NULL'), " +
            "nullif($1:ModificationTimestamp::varchar,'NULL'), " +
            "nullif($1:NewConstructionYN::varchar,'NULL'), " +
            "nullif($1:OffMarketTimestamp::varchar,'NULL'), " +
            "nullif($1:OnMarketTimestamp::varchar,'NULL'), " +
            "nullif($1:OpenParkingSpaces::varchar,'NULL'), " +
            "nullif($1:OpenParkingYN::varchar,'NULL'), " +
            "nullif($1:OriginalEntryTimestamp::varchar,'NULL'), " +
            "nullif($1:OriginalListPrice::varchar,'NULL'), " +
            "nullif($1:ParcelNumber::varchar,'NULL'), " +
            "nullif($1:ParkingFeatures::varchar,'NULL'), " +
            "nullif($1:ParkingTotal::varchar,'NULL'), " +
            "nullif($1:PendingTimestamp::varchar,'NULL'), " +
            "nullif($1:PhotosChangeTimestamp::varchar,'NULL'), " +
            "nullif($1:PoolFeatures::varchar,'NULL'), " +
            "nullif($1:PoolPrivateYN::varchar,'NULL'), " +
            "UPPER(nullif($1:PostalCity::varchar,'NULL')), " +
            "nullif($1:PostalCode::varchar,'NULL'), " +
            "nullif($1:PostalCodePlus4::varchar,'NULL'), " +
            "nullif($1:PriceChangeTimestamp::varchar,'NULL'), " +
            "nullif($1:PrivateRemarks::varchar,'NULL'), " +
            "nullif($1:ProfessionalManagementExpense::varchar,'NULL'), " +
            "nullif($1:PropertyAttachedYN::varchar,'NULL'), " +
            "nullif($1:PropertySubType::varchar,'NULL'), " +
            "nullif($1:PropertyType::varchar,'NULL'), " +
            "nullif($1:PublicRemarks::varchar,'NULL'), " +
            "nullif($1:RentControlYN::varchar,'NULL'), " +
            "nullif($1:RoadFrontageType::varchar,'NULL'), " +
            "nullif($1:Roof::varchar,'NULL'), " +
            "nullif($1:SeniorCommunityYN::varchar,'NULL'), " +
            "nullif($1:Sewer::varchar,'NULL'), " +
            "nullif($1:SpaYN::varchar,'NULL'), " +
            "nullif($1:SpecialListingConditions::varchar,'NULL'), " +
            " split_part(split_part(metadata$filename, '/',  -2),'=',2) , " +
            "UPPER(nullif($1:StateOrProvince::varchar,'NULL')), " +
            "UPPER(nullif($1:StateRegion::varchar,'NULL')), " +
            "nullif($1:StatusChangeTimestamp::varchar,'NULL'), " +
            "nullif($1:Stories::varchar,'NULL'), " +
            "nullif($1:StoriesTotal::varchar,'NULL'), " +
            "nullif($1:StreetDirPrefix::varchar,'NULL'), " +
            "nullif($1:StreetDirSuffix::varchar,'NULL'), " +
            "UPPER(nullif($1:StreetName::varchar,'NULL')), " +
            "nullif($1:StreetNumber::varchar,'NULL'), " +
            "nullif($1:StreetNumberNumeric::varchar,'NULL'), " +
            "UPPER(nullif($1:StreetSuffix::varchar,'NULL')), " +
            "nullif($1:StreetSuffixModifier::varchar,'NULL'), " +
            "nullif($1:StructureType::varchar,'NULL'), " +
            "nullif($1:SubdivisionName::varchar,'NULL'), " +
            "nullif($1:TaxAnnualAmount::varchar,'NULL'), " +
            "nullif($1:TaxAssessedValue::varchar,'NULL'), " +
            "nullif($1:TaxLegalDescription::varchar,'NULL'), " +
            "nullif($1:TaxOtherAnnualAssessmentAmount::varchar,'NULL'), " +
            "nullif($1:TaxYear::varchar,'NULL'), " +
            "nullif($1:TotalActualRent::varchar,'NULL'), " +
            "nullif($1:Township::varchar,'NULL'), " +
            "nullif($1:UnitNumber::varchar,'NULL'), " +
            "UPPER(nullif($1:UnparsedAddress::varchar,'NULL')), " +
            "nullif($1:VideosChangeTimestamp::varchar,'NULL'), " +
            "nullif($1:VirtualTourURLBranded::varchar,'NULL'), " +
            "nullif($1:VirtualTourURLUnbranded::varchar,'NULL'), " +
            "nullif($1:VirtualTourURLZillow::varchar,'NULL'), " +
            "nullif($1:WalkScore::varchar,'NULL'), " +
            "nullif($1:WaterfrontYN::varchar,'NULL'), " +
            "nullif($1:YearBuilt::varchar,'NULL'), " +
            "nullif($1:YearBuiltEffective::varchar,'NULL'), " +
            "nullif($1:Zoning::varchar,'NULL'), " +
            "nullif($1:ZoningDescription::varchar,'NULL'), " +
            "nullif($1:SquareFeet::varchar,'NULL'), " +
            "nullif($1:BathroomsTotal::varchar,'NULL'), " +
            "nullif($1:mlsextractid::varchar,'NULL'), " +
            "nullif($1:ListingPriceLastChangeDateTS::varchar,'NULL'), " +
            "nullif($1:ListingStatusLastChangeDateTS::varchar,'NULL'), " +
            "TO_DATE(substr(" +
            "split_part(split_part(metadata$filename, '/', -3), '=', 2)," +
            "1,8),'YYYYMMDD') ," +
            "nullif($1:previouslistprice::varchar,'NULL'), " +
            "nullif($1:previousmlsstatus::varchar,'NULL'), " +
            " '" + kwargs['marketplace'] + "' ," +
            " '" + kwargs['feed'] + "' ," +
            " '" + kwargs['type'] + "'" +
            " from @" +
            sf_secret['stg_database'] + "." + sf_secret['schema'] +
            ".STG_MLS_CURATED/structured/dataengg/"+kwargs['datasetid']+"/)" +
            " FILE_FORMAT = (FORMAT_NAME = " +
            sf_secret['stg_database'] + "." +
            sf_secret['schema'] + ".SDLF_PARQUET);")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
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

# All task for data loading
load_data_CURATED_PHOENIX_SALES = PythonOperator(
    task_id='load_data_CURATED_PHOENIX_SALES',
    python_callable=load_MLS_CURATED_TABLE,
    op_kwargs={"datasetid": 'mpds', "marketplace": "PHOENIX", "feed": "armls",
               "type": "SALES"},
    dag=dag, on_failure_callback=email_alert)

load_data_CURATED_MIAMI_SALES = PythonOperator(
    task_id='load_data_CURATED_MIAMI_SALES',
    python_callable=load_MLS_CURATED_TABLE,
    op_kwargs={"datasetid": 'mmds', "marketplace": "MIAMI", "feed": "miamire",
               "type": "SALES"},
    dag=dag, on_failure_callback=email_alert)

load_data_CURATED_ATLANTA_SALES = PythonOperator(
    task_id='load_data_CURATED_ATLANTA_SALES',
    python_callable=load_MLS_CURATED_TABLE,
    op_kwargs={"datasetid": 'mads', "marketplace": "ATLANTA", "feed": "fmls",
               "type": "SALES"},
    dag=dag, on_failure_callback=email_alert)

load_data_CURATED_PHOENIX_RENT = PythonOperator(
    task_id='load_data_CURATED_PHOENIX_RENT',
    python_callable=load_MLS_CURATED_TABLE,
    op_kwargs={"datasetid": 'mpdr', "marketplace": "PHOENIX", "feed": "armls",
               "type": "RENT"},
    dag=dag, on_failure_callback=email_alert)

load_data_CURATED_MIAMI_RENT = PythonOperator(
    task_id='load_data_CURATED_MIAMI_RENT',
    python_callable=load_MLS_CURATED_TABLE,
    op_kwargs={"datasetid": 'mmdr', "marketplace": "MIAMI", "feed": "miamire",
               "type": "RENT"},
    dag=dag, on_failure_callback=email_alert)

load_data_CURATED_ATLANTA_RENT = PythonOperator(
    task_id='load_data_CURATED_ATLANTA_RENT',
    python_callable=load_MLS_CURATED_TABLE,
    op_kwargs={"datasetid": 'madr', "marketplace": "ATLANTA", "feed": "fmls",
               "type": "RENT"},
    dag=dag, on_failure_callback=email_alert)


start >> load_data_CURATED_PHOENIX_SALES,
load_data_CURATED_PHOENIX_SALES >> load_data_CURATED_MIAMI_SALES,
load_data_CURATED_MIAMI_SALES >> load_data_CURATED_ATLANTA_SALES,
load_data_CURATED_ATLANTA_SALES >> load_data_CURATED_ATLANTA_RENT,
load_data_CURATED_ATLANTA_RENT >> load_data_CURATED_MIAMI_RENT,
load_data_CURATED_MIAMI_RENT >> load_data_CURATED_PHOENIX_RENT,
load_data_CURATED_PHOENIX_RENT >> end
