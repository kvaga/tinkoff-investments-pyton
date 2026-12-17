from t_tech.invest import PortfolioPosition
import pandas as pd
from datetime import datetime


def get_date_time():
    dt = datetime.now()
    return dt.strftime("%Y.%m.%d %H:%M:%S")

def cast_money(v):
    return v.units + v.nano / 1e9 # nano - 9 нулей

def get_bonds_dataframe_from_portfolio(p : PortfolioPosition, acc):
    df = pd.DataFrame([portfolio_pose_bond_todict(p, acc) for p in p.positions if p.instrument_type == "bond"])
    return df
def portfolio_pose_bond_todict(p, acc):
        r = {
            'name': p.ticker or p.figi, 
            'figi': p.figi,
            'ticker': p.figi,
            'quantity': cast_money(p.quantity),
            'expected_yield': cast_money(p.expected_yield),
            'instrument_type': p.instrument_type,
            'average_buy_price': cast_money(p.average_position_price),
            'currency': p.average_position_price.currency,
            'nkd': cast_money(p.current_nkd),
            'account_id' : acc.id,
            'account_name': acc.name
        }
        return r

def print_portfolio_bonds_info(bonds, acc):
    print(f"Счёт {acc.id} ({acc.name}): облигаций — {len(bonds)}")
    for b in bonds:
        qty = cast_money(b.quantity)
        print(f" accountId: {acc.id} | accountName: {acc.name}|  - ticker/figi: {b.ticker or b.figi} | uid: {b.instrument_uid} | кол-во: {qty} | cur: {b.average_position_price.currency} | avg_buy_price: { cast_money(b.average_position_price) } | nkd: { cast_money(b.current_nkd) } | expected_yield: { cast_money(b.expected_yield) }")
