# from tinkoff.invest import Client
from t_tech.invest import Client
import os, sys
from lib.tlib import cast_money, print_portfolio_bonds_info, get_bonds_dataframe_from_portfolio,get_date_time
from lib.glib import google_sheet_store_portfolio_dataframe
from datetime import datetime

def prepare_bonds_array_to_store_to_google_sheets(data, values):
    data.fillna("NaNo", inplace = True)
    for index, row in data.iterrows():
        values.append([\
                    row['name'], \
                    row['figi'],\
                    row['ticker'],\
                    row['quantity'], \
                    row['expected_yield'], \
                    row['average_buy_price'], \
                    row['currency'], \
                    row['nkd'],\
                    row['account_id'], \
                    row['account_name']\
                      ])

def run(tbank_token, google_project_credentials_file, google_spreadsheet_id, google_sheet_name):
    with Client(tbank_token) as client:
        accounts = client.users.get_accounts().accounts
        prepared_bonds_for_storing = []
        prepared_bonds_for_storing.append(['name ('+get_date_time()+')','figi', 'ticker', 'quantity','expected_yield','average_buy_price', 'currency', 'nkd', 'account_id', 'account_name'])
        for acc in accounts:
            portfolio = client.operations.get_portfolio(account_id=acc.id)
            df = get_bonds_dataframe_from_portfolio(portfolio, acc)
            print(df)
            prepare_bonds_array_to_store_to_google_sheets(df, prepared_bonds_for_storing)
        google_sheet_store_portfolio_dataframe(prepared_bonds_for_storing, google_sheet_name, google_project_credentials_file, google_spreadsheet_id)

def load_credentilas(runfile):
    with open(runfile,"r") as rnf:
        exec(rnf.read())
    
if __name__ == "__main__":
    google_sheet_name=os.environ['GOOGLE_SHEET_NAME_BONDS']
    google_spreadsheet_id=os.environ['GOOGLE_SPREADSHEET_ID']
    google_project_credentials_file=os.environ['GOOGLE_PROJECT_CREDENTIALS_FILE_PATH']
    tbank_token=os.environ['TINKOFF_TOKEN_RO']
    run(tbank_token, google_project_credentials_file, google_spreadsheet_id, google_sheet_name)
