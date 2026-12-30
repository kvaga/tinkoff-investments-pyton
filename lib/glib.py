from googleapiclient.discovery import build
import httplib2 
import googleapiclient.discovery
from oauth2client.service_account import ServiceAccountCredentials
from lib.commonlib import log

def google_clear_sheet_2(sheet_name, service, spreadsheet_id):
    log('Clearing [{}] sheet of [{}] spreadsheet...'.format(sheet_name, spreadsheet_id))
    body = {}
    resultClear = service.spreadsheets( ).values( ).clear( spreadsheetId=spreadsheet_id, range=sheet_name,
                                                       body=body ).execute( )

def google_clear_sheet(sheet_name, service, spreadsheet_id, range_for_clear_data='A1:AZ'):
    log('Clearing [{}] range of [{}] sheet of [{}] spreadsheet...'.format(range_for_clear_data, sheet_name, spreadsheet_id))
    range_all = '{}!{}'.format( sheet_name, range_for_clear_data )
    body = {}
    resultClear = service.spreadsheets( ).values( ).clear( spreadsheetId=spreadsheet_id, range=range_all,
                                                       body=body ).execute( )
def google_sheet_fulfill(google_sheets_service, spreadsheet_id, sheet_name, values, range_for_clear_data='A1:AZ'):
    # google_clear_sheet(sheet_name, google_sheets_service, spreadsheet_id, range_for_clear_data)
    google_clear_sheet_2(sheet_name, google_sheets_service, spreadsheet_id)
    log('Storing data to the sheet {}'.format(sheet_name))
    body = {
        'valueInputOption' : 'RAW',
        'data' : [
            {'range' : sheet_name, 'values' : values},
        ]
    }
    r = google_sheets_service.spreadsheets().values().batchUpdate(spreadsheetId=spreadsheet_id, body=body).execute()


def google_sheet_store_portfolio_dataframe(values, google_sheet_name, google_project_credentials_file, google_spreadsheet_id, range_for_clear_data='A1:AZ'):
    credentials = ServiceAccountCredentials.from_json_keyfile_name(google_project_credentials_file,
                                                            ['https://www.googleapis.com/auth/spreadsheets',
                                                                     'https://www.googleapis.com/auth/drive'])
    log("Auth process in Google Sheets")
    httpAuth = credentials.authorize(httplib2.Http()) # Авторизуемся в системе
    service = googleapiclient.discovery.build('sheets', 'v4', http = httpAuth) # Выбираем работу с таблицами и 4 версию API
    log("Google Sheet URL: {}".format('https://docs.google.com/spreadsheets/d/' + google_spreadsheet_id))
    log("Replacing NaN values in a dataframe before saving to google sheet...")
    log("Google service: {}".format(service))
    google_sheet_fulfill(service,google_spreadsheet_id,google_sheet_name, values, range_for_clear_data)
