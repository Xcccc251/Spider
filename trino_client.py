from datetime import datetime
from impala.dbapi import connect
import time
class Presto(object):
    __instance = None
    def __new__(cls, *args, **kwargs):
        if cls.__instance is None:
            cls.__instance = super(Presto, cls).__new__(cls, *args, **kwargs)
        return cls.__instance
    def result_iterator(self, cursor, buffer=1000):
        while True:
            results = cursor.fetchmany(buffer)
            if not results:
                break
            for result in results:
                yield result
    def run_sync(self, sql, is_fetch, engine_type, is_farlight=False):
        """
        同步请求,能满足大多数使用场景
        :param sql: 需要执行的SQL
        :param is_fetch: 是否需要拉取结果
        :param engine_type: 执行sql引擎类型
        :return:
        """
        config = {
            'host': 'bbx.lilithgame.com',  # hiveserver2的连接地址
            'port': 10000,  # hiveserver2的连接端口
            'user': "0734999153790a93eae2854f6ea4909dShyuBgTVBsv",  # 用户名  api_key/user
            'password': 'jTesP5YwFnKto8ZN250jyB7FdUW8WA7uHlDqCwdIU2',  # 密码  api_secret/id_token
            "auth_mechanism": 'plain',  # 认证方式，此处固定为示例值
            "engine_type": engine_type,  # 查询引擎类型 trino/impala/hive
            "query_operator": "guohuiliang",  # sql执行操作者，推荐使用公司邮箱前缀
            "timeout": 600  # sql执行单次RPC调用超时时间
        }
        if is_farlight:
            config['host'] = 'bbx.farlightgames.com'
        conn = connect(**config)
        cursor = conn.cursor()
        # 建立连接
        # 异步执行sql
        # print(f"Execute sql:{sql}")

        try:
            cursor.execute(sql)
            # 拉取结果
            if is_fetch:
                res_data_list = []
                # print(cursor.description)
                for row in self.result_iterator(cursor):
                    # print(row)
                    res_data_list.append(row)
                return res_data_list
        except Exception as e:
            print(e)
        finally:
            cursor.close()
            conn.close()

    def run_async(self, sql, is_fetch, engine_type, is_farlight=False):
        """
        异步请求,可获取执行中间的状态信息
        :param sql: 需要执行的SQL
        :param is_fetch: 是否有结果
        :param engine_type: 执行sql引擎类型
        :return:
        """
        # 连接配置
        config = {
            'host': 'bbx.lilithgame.com',  # hiveserver2的连接地址
            'port': 10000,  # hiveserver2的连接端口
            'user': "0734999153790a93eae2854f6ea4909dShyuBgTVBsv",  # 用户名  api_key/user
            'password': 'jTesP5YwFnKto8ZN250jyB7FdUW8WA7uHlDqCwdIU2',  # 密码  api_secret/id_token
            "auth_mechanism": 'plain',  # 认证方式，此处固定为示例值
            "engine_type": engine_type,  # 查询引擎类型 trino/impala/hive
            "query_operator": "guohuiliang",  # sql执行操作者，推荐使用公司邮箱前缀
            "timeout": 600  # sql执行单次RPC调用超时时间
        }
        if is_farlight:
            config['host'] = 'bbx.farlightgames.com'
        # 建立连接
        conn = connect(**config)
        cursor = conn.cursor()
        # 异步执行sql
        # print(f"Execute sql:{sql}")
        try:
            cursor.execute_async(sql)
            # 轮询状态
            loop_start = time.time()
            while True:
                (execute_state, execute_process) = cursor.get_execute_state()
                print(f"execute_state: {execute_state},execute_process: {execute_process}")
                if not cursor.op_state_is_executing(execute_state):
                    break
                time.sleep(cursor.get_sleep_interval(loop_start))
            # 拉取结果
            if is_fetch:
                # print(cursor.description)
                res_data_list = []
                for row in self.result_iterator(cursor):
                    # print(row)
                    res_data_list.append(row)
                return res_data_list
        except Exception as e:
            print(e)
        finally:
            cursor.close()
            conn.close()
    def get(self, sql, is_fetch=True, engine_type='trino'):
        res_list = self.run_sync(sql, is_fetch, engine_type)
        return res_list


config = {
    'host': 'bbx.lilithgame.com',  # hiveserver2的连接地址
    'port': 10000,  # hiveserver2的连接端口
    'user': "0734999153790a93eae2854f6ea4909dShyuBgTVBsv",  # 用户名  api_key/user
    'password': 'jTesP5YwFnKto8ZN250jyB7FdUW8WA7uHlDqCwdIU2',  # 密码  api_secret/id_token
    "auth_mechanism": 'plain',  # 认证方式，此处固定为示例值
    "engine_type": 'trino',  # 查询引擎类型 trino/impala/hive
    "query_operator": "guohuiliang",  # sql执行操作者，推荐使用公司邮箱前缀
    "timeout": 600  # sql执行单次RPC调用超时时间
}

# 建立连接
conn = connect(**config)
cursor = conn.cursor()

def result_iterator( cursor, buffer=1000):
    while True:
        results = cursor.fetchmany(buffer)
        if not results:
            break
        for result in results:
            yield result

def run_sql(sql):
    try:
        cursor.execute_async(sql)
        # 轮询状态
        loop_start = time.time()
        while True:
            (execute_state, execute_process) = cursor.get_execute_state()
            print(f"execute_state: {execute_state},execute_process: {execute_process}")
            if not cursor.op_state_is_executing(execute_state):
                break
            time.sleep(cursor.get_sleep_interval(loop_start))
        # 拉取结果
        if True:
            res_data_list = []
            rows = result_iterator(cursor)
            if not rows:
                return []
            for row in rows:
                res_data_list.append(row)
            return res_data_list
    except Exception as e:
        print(e)

def run_sql_sync(sql):
    try:
        cursor.execute(sql)
        # 拉取结果
        if True:
            res_data_list = []
            # print(cursor.description)
            for row in result_iterator(cursor):
                # print(row)
                res_data_list.append(row)
            return res_data_list
    except Exception as e:
        print(e)



def insert_bilibili_user_detail(up_detail):
    presto_t = Presto()
    gender = ""
    if up_detail["sex"] == "女":
        gender = "female"
    elif up_detail["sex"] == "男":
        gender = "male"
    else:
        gender = "unknown"

    sql = f"""
        INSERT INTO iceberg.dap_dw.koc_creators
        VALUES
        ('{str(datetime.now().date())}',
        'bilibili',
        '{up_detail["uid"]}',
        '{up_detail["nick_name"].replace("'", "''")}',
        '{up_detail["link"].replace("'", "''")}',
        '{up_detail["avatar"].replace("'", "''")}',
        '',
        '',
        '{up_detail["fans"]}',
        '',
        '',
        '{gender}',
        '{up_detail["register_date"]}',
        DATE_TRUNC('second',CURRENT_TIMESTAMP),
        DATE_TRUNC('second',CURRENT_TIMESTAMP))
    """
    # presto_t.run_sync(sql, False, 'trino')
    run_sql_sync(sql)


def insert_bilibili_user_detail_v2(up_detail):
    presto_t = Presto()
    gender = ""
    if up_detail["sex"] == "女":
        gender = "female"
    elif up_detail["sex"] == "男":
        gender = "male"
    else:
        gender = "unknown"

    sql = f"""
        INSERT INTO iceberg.dap_dw.koc_creators
        VALUES
        ('{str(datetime.now().date())}',
        'bilibili',
        '{up_detail["uid"]}',
        '{up_detail["nick_name"].replace("'", "''")}',
        '{up_detail["link"].replace("'", "''")}',
        '{up_detail["avatar"].replace("'", "''")}',
        '',
        '',
        '{up_detail["fans"]}',
        '',
        '',
        '{gender}',
        '{up_detail["register_date"]}',
        DATE_TRUNC('second',CURRENT_TIMESTAMP),
        DATE_TRUNC('second',CURRENT_TIMESTAMP))
    """
    presto_t.run_async(sql, False, 'trino')


def insert_bilibili_video_detail(video_detail,up_detail):
    presto_t = Presto()
    gender = ""
    if up_detail["sex"] == "女":
        gender = "female"
    elif up_detail["sex"] == "男":
        gender = "male"
    else:
        gender = "unknown"

    sql = f"""
        INSERT INTO iceberg.dap_dw.koc_posts
        VALUES
        (
        '{str(datetime.now().date())}',
        'bilibili',
        '{video_detail["uid"]}',
        '{video_detail["bvid"]}',
        '{video_detail["title"]}',
        '{video_detail["video_link"]}',
        '{video_detail["view"]}',
        '{video_detail["like"]}',
        '{video_detail["share"]}',
        '{video_detail["reply"]}',
        '0',
        '0',
        '{video_detail["favorite"]}',
        '{video_detail["coin"]}',
        '{video_detail["danmaku"]}',
        '',
        '',
        '{up_detail["fans"]}',
        '',
        '',
        '{gender}',
        '{video_detail["pubdate"]}',
        DATE_TRUNC('second',CURRENT_TIMESTAMP),
        DATE_TRUNC('second',CURRENT_TIMESTAMP))
    """
    presto_t.run_sync(sql, False, 'trino')


def insert_bilibili_video_details(video_details,up_detail):
    presto_t = Presto()
    gender = ""
    if up_detail["sex"] == "女":
        gender = "female"
    elif up_detail["sex"] == "男":
        gender = "male"
    else:
        gender = "unknown"

    value_list = []
    for video_detail in video_details:
        value = f"""
            (
            '{str(datetime.now().date())}',
            'bilibili',
            '{video_detail["uid"]}',
            '{video_detail["bvid"]}',
            '{video_detail["title"]}',
            '{video_detail["video_link"]}',
            '{video_detail["view"]}',
            '{video_detail["like"]}',
            '{video_detail["share"]}',
            '{video_detail["reply"]}',
            '0',
            '0',
            '{video_detail["favorite"]}',
            '{video_detail["coin"]}',
            '{video_detail["danmaku"]}',
            '',
            '',
            '{up_detail["fans"]}',
            '',
            '',
            '{gender}',
            '{video_detail["pubdate"]}',
            DATE_TRUNC('second',CURRENT_TIMESTAMP),
            DATE_TRUNC('second',CURRENT_TIMESTAMP))
        """
        value_list.append(value)

    sql = f"""
        INSERT INTO iceberg.dap_dw.koc_posts
        VALUES
        {",".join(value_list)}
    """
    presto_t.run_sync(sql, False, 'trino')


def get_dt():
    return str(datetime.now().date())


def insert_bilibili_video_details_v2(video_details, up_detail):
    presto_t = Presto()
    gender = ""
    if up_detail["sex"] == "女":
        gender = "female"
    elif up_detail["sex"] == "男":
        gender = "male"
    else:
        gender = "unknown"

    value_list = []
    batch_size = 600  # 每批插入600条
    total_videos = len(video_details)
    p = 1

    for i, video_detail in enumerate(video_details, 1):
        value = f"""
            (
            '{str(datetime.now().date())}',
            'bilibili',
            '{video_detail["uid"]}',
            '{video_detail["bvid"]}',
            '{video_detail["title"].replace("'", "''")}',
            '{video_detail["video_link"].replace("'", "''")}',
            '{video_detail["view"]}',
            '{video_detail["like"]}',
            '{video_detail["share"]}',
            '{video_detail["reply"]}',
            '0',
            '0',
            '{video_detail["favorite"]}',
            '{video_detail["coin"]}',
            '{video_detail["danmaku"]}',
            '',
            '',
            '{up_detail["fans"]}',
            '',
            '',
            '{gender}',
            '{video_detail["pubdate"]}',
            DATE_TRUNC('second',CURRENT_TIMESTAMP),
            DATE_TRUNC('second',CURRENT_TIMESTAMP))
        """
        value_list.append(value)

        if i % batch_size == 0 or i == total_videos:
            sql = f"""
                INSERT INTO iceberg.dap_dw.koc_posts
                VALUES
                {",".join(value_list)}
            """
            # presto_t.run_sync(sql, False, 'trino')
            run_sql_sync(sql)
            value_list = []  # 清空当前批次
            print(f"第{p}批已上传完成......")
            p += 1

def get_creators_by_dt():
    creator_id_list = []
    sql = f"""
        select creator_id from iceberg.dap_dw.koc_creators
        where dt = '{get_dt()}'
    """
    rows = run_sql(sql)
    for row in rows:
        creator_id_list.append(row[0])
    return creator_id_list
def is_added_by_mid(mid):
    presto_t = Presto()
    sql = f"""
        select count(*) from iceberg.dap_dw.koc_creators
        where creator_id = '{mid}' and dt = '{get_dt()}'
    """
    rows = run_sql(sql)
    for row in rows:
        if row[0] > 0:
            return True
        else:
            return False

def main():
    # sql = "select * from iceberg.dap_dw.koc_posts where creator_id = '11073'"
    dt = get_dt()
    print(is_added_by_mid('34840587'))
    sql = f"delete from iceberg.dap_dw.koc_creators where dt = '{dt}' and creator_id = '34840587'"
    rows = run_sql(sql)
    print(is_added_by_mid('34840587'))
    # for row in rows:
    #     print(row)
    # sql = "select creator_id from iceberg.dap_dw.koc_creators"
    #
    # all_creator_id_list = []
    # rows = run_sql(sql)
    # for row in rows:
    #     all_creator_id_list.append(row[0])
    #     print(row)
    # print(len(all_creator_id_list))
    #
    # has_post_creator_id_list = []
    #
    # sql = "select creator_id,count(*) as sum from iceberg.dap_dw.koc_posts group by creator_id "
    # rows = run_sql(sql)
    # for row in rows:
    #     has_post_creator_id_list.append(row[0])
    #     print(row)
    # print(len(has_post_creator_id_list))
    #
    # not_post_creator_id_list = []
    #
    # for id in all_creator_id_list:
    #     if id not in has_post_creator_id_list:
    #         not_post_creator_id_list.append(id)
    # print(len(not_post_creator_id_list))
    # print(not_post_creator_id_list)


    # sql = "select * from iceberg.dap_dw.koc_posts where creator_id = '3066511'"
    # rows = presto.run_sync(sql, True, 'trino')
    # for row in rows:
    #     print(row)

    # sql = '''
    # SELECT
    # c.creator_id,
    # COUNT(p.creator_id) AS post_count
    # FROM
    #     iceberg.dap_dw.koc_creators c
    # LEFT JOIN
    #     iceberg.dap_dw.koc_creators p
    # ON c.creator_id = p.creator_id
    # GROUP BY
    #     c.creator_id'''
    # rows = run_sql(sql)
    # for row in rows:
    #     print(row)
    # rows = presto.run_sync(sql, True, 'trino')
    # for row in rows:
    #     print(row)


    # print(is_added_by_mid('403637371'))

if __name__ == '__main__':
    main()


