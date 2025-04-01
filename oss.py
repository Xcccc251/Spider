# oss 上传
import oss2

class MyOssError(Exception):
    def __init__(self, message):
        super().__init__(message)
        self.message = message

oss_upload_exception = MyOssError("OSS upload error")
oss_delete_exception = MyOssError("OSS delete error")

class OSSManager:
    def __init__(self, access_key_id, access_key_secret):
        self.auth = oss2.Auth(access_key_id, access_key_secret)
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

# oss_manager = OSSManager(OSS_ACCESS_KEY_ID, OSS_ACCESS_KEY_SECRET)
# oss_manager.upload_file(OSS_ENDPOINT_GLOBAL, OSS_BUCKET_GLOBAL, file_path, file_stream)