import requests
import gspread
import os
import lib.httplib
from lib.commonlib import log

def moex_get_traded_boards_bonds(moex_host, verify=False):
    market = 'bonds'
    tradedBoards = []
    url = "{}/iss/engines/stock/markets/{}/boards.json".format(moex_host, market);
    response=lib.httplib.http_get_json(url, verify)
    for item in response['boards']['data']:
        tradedBoards.append([item[2], item[3], market])
    return tradedBoards

def fetch_moex_bonds_market_date(moex_host, verify=False):
    array_bonds_market_data=[]
    array_bonds_securities=[]
    traded_baords_bonds=moex_get_traded_boards_bonds(moex_host, verify)
    for board in traded_baords_bonds:
        board_id=board[0]
        url="{}/iss/engines/stock/markets/bonds/boards/{}/securities.json".format(moex_host, board_id)
        data = lib.httplib.http_get_json(url, verify)
        if data['marketdata']['data']:
            for item in data['marketdata']['data']:
                array_bonds_market_data.append(item)
        if data['securities']['data']:
            for item in data['securities']['data']:
                array_bonds_securities.append(item)
    bonds_info ={
        "market_data": array_bonds_market_data,
        "securities": array_bonds_securities
    }
    return bonds_info
