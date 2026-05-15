import pandas as pd
import numpy as np
from datetime import datetime, timedelta

# Get today's date
today = pd.to_datetime(datetime.now().date())

# non_fnma_flag = True
# current_year_flag = True

# initializing dataframe columns with data types
scheduled_closing_dates_columns = np.dtype(
    [
        ("market", str),
        ("date", np.datetime64),
        ("count_of_scheduled_closing_dates", int),
        ("expired_count", int),
    ]
)

# function to calculate closed_funded_tab as in property_data sheet of MDT
# report


def calculate_closed_and_funded_column(newco_yardi_code, mdt_output):

    mdt_out_yrd_code = mdt_output.loc[:, "yardi_property_code__c"]

    for idx, r_value in mdt_out_yrd_code.iteritems():
        for m_idx, m_value in newco_yardi_code.iteritems():
            if m_value == r_value:
                mdt_output.loc[idx, 'closed_funded_tab'] = 1
                break
            else:
                mdt_output.loc[idx, 'closed_funded_tab'] = 0

    return mdt_output


def filter_on_fnma_and_current_year(
        newco_yardi_code, non_fnma_flag, current_year_flag):
    if non_fnma_flag:
        newco_yardi_code = newco_yardi_code[~newco_yardi_code[
            'yardi_property_code'].str.startswith("f").fillna(False)]
    else:
        pass

    if current_year_flag:
        newco_yardi_code['ih_reporting_date'] = pd.to_datetime(
            newco_yardi_code['ih_reporting_date'], errors='coerce')
        newco_yardi_code = newco_yardi_code[newco_yardi_code[
            'ih_reporting_date'].dt.year == today.year]
    else:
        pass

    newco_yardi_code = newco_yardi_code['yardi_property_code']
    return newco_yardi_code

# function to calculate count_of_scheduled_closing_dates column of scheduled
#  closing dates report


def get_count_of_scheduled_closing_dates(scheduled_closing_dates_df):
    temp_df2 = pd.DataFrame()
    for name in scheduled_closing_dates_df['market'].unique():
        temp_df1 = scheduled_closing_dates_df
        temp_df1 = temp_df1.query('market=="{}"'.format(name))
        temp_df1.reset_index(inplace=True)
        for ind in temp_df1.index:
            if ind == 0:
                new_count = temp_df1['temp_count_of_scheduled_closing_dates'][
                    ind] - temp_df1['expired_count'][ind]
            else:
                new_count = temp_df1['temp_count_of_scheduled_closing_dates'][
                    ind] - temp_df1['temp_count_of_scheduled_closing_dates'][
                    ind - 1]
            temp_df1.loc[ind, 'count_of_scheduled_closing_dates'] = new_count
        temp_df2 = temp_df2.append(temp_df1)

    final_scheduled_closingdates_df = temp_df2[[
        'market', 'date', 'count_of_scheduled_closing_dates', 'expired_count']]

    return final_scheduled_closingdates_df

# function to calculate expired_count column of scheduled closing dates report


def get_expired_count(mdt_output, scheduled_closing_dates_df):
    mdt_output['scheduled_closing_date'] = pd.to_datetime(
        mdt_output['scheduled_closing_date'],
        format='%Y-%m-%d', errors='coerce')
    exp_df1 = mdt_output.loc[(mdt_output['scheduled_closing_date'] < today)]
    exp_df2 = exp_df1.loc[(exp_df1['third_party_portfolio__c'].isna())]
    q = 'closed_funded_tab==0 and disposition_channel!="Cancelled' +\
        ' - Property Retained"'
    exp_df3 = exp_df2.query(q)

    for ind in scheduled_closing_dates_df.index:
        exp_df4 = exp_df3.query('region__c == "{}"'.format(
            scheduled_closing_dates_df['market'][ind]))
        count = exp_df4['yardi_property_code__c'].count()
        scheduled_closing_dates_df.loc[ind, 'expired_count'] = count

        sell_date_df1 = mdt_output.loc[(mdt_output
                                        ['scheduled_closing_date'] <=
                                        scheduled_closing_dates_df['date']
                                        [ind])]
        sell_date_df2 = sell_date_df1.loc[(
            sell_date_df1['third_party_portfolio__c'].isna())]
        sell_date_df3 = sell_date_df2.query('closed_funded_tab==0')

        sell_date_df4 = sell_date_df3.query(
            'region__c == "{}"'.format(
                scheduled_closing_dates_df['market'][ind]))
        sd_count = sell_date_df4['yardi_property_code__c'].count()
        temp_count = 'temp_count_of_scheduled_closing_dates'
        scheduled_closing_dates_df.loc[ind, temp_count
                                       ] = sd_count

    return scheduled_closing_dates_df


def main_method(
        market_df, newco_yardi_code, mdt_output, non_fnma_flag,
        current_year_flag):

    scheduled_closing_dates_df = pd.DataFrame(
        np.empty(0, dtype=scheduled_closing_dates_columns))

    date_df = pd.DataFrame(columns=['Date'])
    for j in range(8):
        date = today+timedelta(days=j)
        date_df.loc[j, 'Date'] = date

    market_df['key'] = 1
    date_df['key'] = 1

    temp_df = pd.merge(market_df, date_df, on='key').drop("key", 1)
    scheduled_closing_dates_df['market'] = temp_df['market'].values
    scheduled_closing_dates_df['date'] = temp_df['Date'].values

    newco_yardi_code = filter_on_fnma_and_current_year(
        newco_yardi_code, non_fnma_flag, current_year_flag)
    # newco_yardi_code.to_csv('newco_yardi_code.csv', index=False)

    mdt_output = calculate_closed_and_funded_column(
        newco_yardi_code, mdt_output)
    # mdt_output.to_csv('mdt_output.csv', index=False)
    scheduled_closing_dates_df = get_expired_count(
        mdt_output, scheduled_closing_dates_df)

    final_scheduled_closingdates_df = get_count_of_scheduled_closing_dates(
        scheduled_closing_dates_df)
    cntscd = 'count_of_scheduled_closing_dates'
    expcnt = 'expired_count'
    final_scheduled_closingdates_df[cntscd] = final_scheduled_closingdates_df[
        cntscd].astype(int)
    final_scheduled_closingdates_df[expcnt] = final_scheduled_closingdates_df[
        expcnt].astype(int)

    # final_scheduled_closingdates_df.to_csv(
    #     'final_scheduled_closing_tbl.csv', index=False)

    return final_scheduled_closingdates_df
