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
        # 建立连接
        conn = connect(**config)
        cursor = conn.cursor()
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
        '{up_detail["nick_name"]}',
        '{up_detail["link"]}',
        '{up_detail["avatar"]}',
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
    presto_t.run_sync(sql, False, 'trino')

def upsert_bilibili_user_detail(up_detail):
    presto_t = Presto()
    gender = ""
    if up_detail["sex"] == "女":
        gender = "female"
    elif up_detail["sex"] == "男":
        gender = "male"
    else:
        gender = "unknown"

    value = f"""
        ('{str(datetime.now().date())}',
        'bilibili',
        '{up_detail["uid"]}',
        '{up_detail["nick_name"]}',
        '{up_detail["link"]}',
        '{up_detail["avatar"]}',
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



    merge_sql = f"""
        MERGE INTO iceberg.dap_dw.koc_creators AS target
        USING (
            VALUES {value}
        )
        AS source(
            dt,
            media,
            creator_id,
            creator_name,
            home_page_url,
            avatar_url,
            ip,
            ip_geo,
            follower_count,
            mcn,
            email,
            gender,
            register_time,
            created_at,
            update_time
        )
        ON target.creator_id = source.creator_id
        
        WHEN MATCHED THEN
            UPDATE SET
            target.update_time = source.update_time
        WHEN NOT MATCHED THEN
            INSERT (
                dt,
                media,
                creator_id,
                creator_name,
                home_page_url,
                avatar_url,
                ip,
                ip_geo,
                follower_count,
                mcn,
                email,
                gender,
                register_time,
                created_at,
                update_time
            )
            VALUES {value}
    """
    presto_t.run_sync(merge_sql, False, 'trino')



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

def upsert_bilibili_video_details(video_details,up_detail):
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

    merge_sql = f"""
        MERGE INTO iceberg.dap_dw.koc_posts AS target
        USING(
            VALUES {','.join(value_list)}
        ) AS source(
            dt,
            media,
            creator_id,
            post_id,
            post_title,
            post_url,
            view_count,
            like_count,
            share_count,
            comment_count,
            forward_count,
            dislike_dount,
            collect_count,
            coin_count,
            danmu_count
            ip,
            ip_geo,
            followers,
            mcn,
            email,
            gender,
            post_time,
            created_at,
            update_time
        )
        ON target.post_id = source.post_id
        WHEN MATCHED THEN
        UPDATE SET
            target.dt = source.dt,
            target.media = source.media,
            target.creator_id = source.creator_id,
            target.post_id = source.post_id,
            target.post_title = source.post_title,
            target.post_url = source.post_url,
            target.view_count = source.view_count,
            target.like_count = source.like_count,
            target.share_count =source.share_count,
            target.comment_count = source.comment_count,
            target.forward_count = source.forward_count,
            target.dislike_dount = source.dislike_dount,
            target.collect_count = source.collect_count,
            target.coin_count = source.coin_count,
            target.danmu_count = source.danmu_count,
            target.ip = source.ip,
            target.ip_geo = source.ip_geo,
            target.followers = source.followers,
            target.mcn = source.mcn,
            target.email = source.email,
            target.gender = source.gender,
            target.post_time = source.post_time,
            target.update_time = source.update_time
        WHEN NOT MATCHED THEN
        INSERT (
            dt,
            media,
            creator_id,
            post_id,
            post_title,
            post_url,
            view_count,
            like_count,
            share_count,
            comment_count,
            forward_count,
            dislike_dount,
            collect_count,
            coin_count,
            danmu_count
            ip,
            ip_geo,
            followers,
            mcn,
            email,
            gender,
            post_time,
            created_at,
            update_time
        )
        VALUES source.*
    """
    presto_t.run_sync(merge_sql, False, 'trino')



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


def main():
    presto = Presto()
    # sql = "show tables from iceberg.dap_dw"
    # sql = "show tables from iceberg.dap_dw"
    # sql = "delete from iceberg.dap_dw.koc_creators where media = 'bilibili'"
    sql = "select * from iceberg.dap_dw.koc_posts"
    rows = presto.run_sync(sql, True, 'trino')
    for row in rows:
        print(row)

if __name__ == '__main__':
    main()


