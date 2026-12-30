from datetime import datetime
import os
import sys
def get_formatted_current_timstamp():
    return datetime.today().strftime('%Y-%m-%d %H:%M:%S')
def log(info):
    print("[{}][INFO] {}".format(get_formatted_current_timstamp(), info))

def is_var_empty(variable):
    if not variable in os.environ:
        print(f"Ошибка: системная переменная [{variable}] не задана или пуста.", file=sys.stderr)
        sys.exit(1)
    print(f"{variable}=[{os.environ[variable]}]")