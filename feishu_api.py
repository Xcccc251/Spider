# def update_sheet()
import requests

APP_ID = "cli_a768ce1d96ba100c"
APP_SECRET = "ztTyLaRZQ4bpPVuDyzUfefZo5qHDWSZY"
spreadsheetToken = "PYIasZupyhVFQbtBYsXcHu8mnuf"
sheet_up_list = "b70bfc"
sheet_keyword_list = "SyfoVx"

def get_aenant_access_token(app_id,app_secret):
    headers = {
        "Content-Type": "application/json; charset=utf-8"
    }
    json = {
        "app_id": app_id,
        "app_secret": app_secret
    }
    response = requests.post(
        "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal",
        headers=headers,
        json=json,
        timeout=10
    )
    return response.json().get("tenant_access_token")

# def update_row(access_token,spreadsheetToken)

def get_up_list_by_range(access_token,spreadsheetToken,sheetId,start,end):
    '''

    :param access_token: access_token(应用或用户)
    :param spreadsheetToken: 表格token
    :param sheetId: 表格sheetId
    :param start: 范围开始
    :param end: 范围结束
    :return:
    {
    row_id : 行id，
    mid : up主mid,
    state : 状态
    }
    '''
    headers = {
        "Authorization" : f"Bearer {access_token}",
        "Content-Type": "application/json; charset=utf-8"
    }
    range = f"{sheetId}!A{start}:B{end}"
    response = requests.get(
        f"https://open.feishu.cn/open-apis/sheets/v2/spreadsheets/{spreadsheetToken}/values/{range}",
        headers=headers,
        # params=params,
        timeout=10
    )
    lists = response.json().get("data").get("valueRange").get("values")
    up_list = []
    cur_index = start
    for list in lists:
        if list[0] == None:
            continue
        if list[0] == "":
            continue
        up = {
            "row_id" : cur_index,
            "mid" : str(list[0]),
            "state" : str(list[1])
        }
        up_list.append(up)
        cur_index += 1
    return up_list

def get_key_list_by_range(access_token,spreadsheetToken,sheetId,start,end):
    headers = {
        "Authorization" : f"Bearer {access_token}",
        "Content-Type": "application/json; charset=utf-8"
    }
    range = f"{sheetId}!A{start}:B{end}"
    response = requests.get(
        f"https://open.feishu.cn/open-apis/sheets/v2/spreadsheets/{spreadsheetToken}/values/{range}",
        headers=headers,
        # params=params,
        timeout=10
    )
    lists = response.json().get("data").get("valueRange").get("values")
    up_list = []
    cur_index = start
    for list in lists:
        up = {
            "row_id" : cur_index,
            "keyword" : str(list[0]),
            "state" : str(list[1])
        }
        up_list.append(up)
        cur_index += 1
    return up_list

def update_state_by_rowId(access_token,spreadsheetToken,sheetId,row_id):
    headers = {
        "Authorization" : f"Bearer {access_token}",
        "Content-Type": "application/json; charset=utf-8"
    }
    range = f"{sheetId}!B{row_id}:B{row_id}"
    json = {
        "valueRange":{
            "range": range,
            "values": [
            [
                "ok"
            ],
            ]
        }
    }
    requests.put(
        f"https://open.feishu.cn/open-apis/sheets/v2/spreadsheets/{spreadsheetToken}/values",
        headers=headers,
        json=json,
        timeout=10
    )


def main():
    # print(get_aenant_access_token(APP_ID,APP_SECRET))
    access_token = get_aenant_access_token(APP_ID,APP_SECRET)
    # print(get_key_list_by_range(access_token,spreadsheetToken,sheet_keyword_list,2,2))
    update_state_by_rowId(access_token,spreadsheetToken,sheet_up_list,4)

if __name__ == "__main__":
    main()