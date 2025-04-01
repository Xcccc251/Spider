# oss 上传
import oss2
import requests


class MyOssError(Exception):
    def __init__(self, message):
        super().__init__(message)
        self.message = message

oss_upload_exception = MyOssError("OSS upload error")
oss_delete_exception = MyOssError("OSS delete error")
oss_download_exception = MyOssError("OSS download error")

class OSSManager:
    def __init__(self, token:dict):
        self.auth = oss2.StsAuth(token["access_key_id"], token["access_key_secret"],token["security_token"])
    def upload_file(self, endpoint, bucket, file_path, file):
        bucket = oss2.Bucket(self.auth, endpoint, bucket)
        result = bucket.put_object(file_path, file)
        if result.status != 200:
            raise oss_upload_exception
    def delete_file(self, endpoint, bucket, file_path):
        bucket = oss2.Bucket(self.auth, endpoint, bucket)
        result = bucket.delete_object(file_path)
        if result.status != 204:
            raise oss_delete_exception
    def download_file(self, endpoint, bucket, file_path, file_path_local):
        bucket = oss2.Bucket(self.auth, endpoint, bucket)
        result = bucket.get_object_to_file(file_path, file_path_local)
        if result.status != 200:
            raise oss_download_exception


def get_token():
    headers ={
        "Content-Type": "application/json",
        "oma-user": "spider",
    }
    json = {
        "role": "acs:ram::1493683880260647:role/ad-web-scraper",
        "expiretime": "3600",
    }
    response = requests.get("https://ad-yunwei-tools.lilith.com/get-sts-token", headers=headers,json=json)
    return response.json()




def main():
    token = get_token()
    endpoint = "oss-cn-shanghai.aliyuncs.com"
    bucket_name = "ad-web-scraper"
    oss_manager = OSSManager(token)
    # with open("oss_download/test.txt", "rb") as file:
    #     oss_manager.upload_file(endpoint, bucket_name, "test.txt", file)
    # oss_manager.upload_file(endpoint, bucket_name, "test.txt", "test.txt")
    # oss_manager.delete_file(endpoint, bucket_name, "test.txt")
    oss_manager.download_file(endpoint, bucket_name, "test.txt", "oss_download/test2.txt")
if __name__ == "__main__":
    main()