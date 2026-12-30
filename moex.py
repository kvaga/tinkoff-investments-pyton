import os
from lib.commonlib import log, is_var_empty
import lib.moexlib
import lib.glib

if __name__ == "__main__":
    is_var_empty("GOOGLE_SHEET_MOEX_SPREADSHEET_ID"); SPREADSHEET_ID=os.environ["GOOGLE_SHEET_MOEX_SPREADSHEET_ID"]
    is_var_empty("GOOGLE_SHEET_MOEX_SHEET_NAME_BONDS_MARKET_DATA"); BONDS_MARKET_DATA_SHEET_NAME=os.environ["GOOGLE_SHEET_MOEX_SHEET_NAME_BONDS_MARKET_DATA"]
    is_var_empty("GOOGLE_SHEET_MOEX_SHEET_NAME_BONDS_SECURITIES"); BONDS_SECURITIES_SHEET_NAME=os.environ["GOOGLE_SHEET_MOEX_SHEET_NAME_BONDS_SECURITIES"]
    is_var_empty("GOOGLE_SHEET_MOEX_SHEET_NAME_BONDS_INFO_WITH_EMITENT"); BONDS_INFO_WITH_EMITENT_SHEET_NAME=os.environ["GOOGLE_SHEET_MOEX_SHEET_NAME_BONDS_INFO_WITH_EMITENT"]
    is_var_empty("REQUESTS_CA_BUNDLE"); CERT_PATH =  os.environ["REQUESTS_CA_BUNDLE"] 
    is_var_empty("GOOGLE_PROJECT_CREDENTIALS_FILE_PATH"); google_project_credentials_file=os.environ['GOOGLE_PROJECT_CREDENTIALS_FILE_PATH']
    
    MOEX_HOST_PREFIX = "https://moex.com"
    log("Getting Bonds info with emitent from [{}] site".format(MOEX_HOST_PREFIX))
    bonds_info_with_emitent=lib.moexlib.fetch_moex_bonds_data_with_emitents(MOEX_HOST_PREFIX)
    log("Received bonds info with emitent from [{}] site".format(MOEX_HOST_PREFIX))
    print(bonds_info_with_emitent)
    log("Uploading bond's info with emitent to the [{}] sheet of the [{}] spreadsheet".format(BONDS_INFO_WITH_EMITENT_SHEET_NAME,SPREADSHEET_ID))
    lib.glib.google_sheet_store_portfolio_dataframe(bonds_info_with_emitent, BONDS_INFO_WITH_EMITENT_SHEET_NAME, google_project_credentials_file, SPREADSHEET_ID, "A1:BZ")
    log("Uploaded bond's info with emitent to the [{}] sheet of the [{}] spreadsheet".format(BONDS_INFO_WITH_EMITENT_SHEET_NAME, SPREADSHEET_ID))
    
    # return 1
    # log("Getting Bonds info from [{}] site".format(MOEX_HOST_PREFIX))
    # bonds_info=lib.moexlib.fetch_moex_bonds_market_data(MOEX_HOST_PREFIX, CERT_PATH)
    # log("Received bonds info from [{}] site".format(MOEX_HOST_PREFIX))
    # log("Uploading bond's market data to the [{}] sheet of the [{}] spreadsheet".format(BONDS_MARKET_DATA_SHEET_NAME,SPREADSHEET_ID))
    # lib.glib.google_sheet_store_portfolio_dataframe(bonds_info["market_data"], BONDS_MARKET_DATA_SHEET_NAME, google_project_credentials_file, SPREADSHEET_ID, "A1:BZ")
    # log("Uploaded bond's market data to the [{}] sheet of the [{}] spreadsheet".format(BONDS_MARKET_DATA_SHEET_NAME,SPREADSHEET_ID))
    # log("Uploading bond's securities to the [{}] sheet of the [{}] spreadsheet".format(BONDS_SECURITIES_SHEET_NAME,SPREADSHEET_ID))
    # lib.glib.google_sheet_store_portfolio_dataframe(bonds_info["securities"], BONDS_SECURITIES_SHEET_NAME, google_project_credentials_file, SPREADSHEET_ID, "A1:BZ")
    # log("Uploaded bond's securities to the [{}] sheet of the [{}] spreadsheet".format(BONDS_SECURITIES_SHEET_NAME, SPREADSHEET_ID))
