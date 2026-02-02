import os
import json
import boto3
import botocore


def get_client():
    endpoint = os.environ.get('S3_ENDPOINT', 'https://storage.yandexcloud.net')
    # boto3 will pick up AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY from env (or use yc keys)
    return boto3.client('s3', endpoint_url=endpoint)


def ensure_bucket(bucket_name: str):
    s3 = get_client()
    try:
        s3.head_bucket(Bucket=bucket_name)
        return True
    except botocore.exceptions.ClientError as e:
        # try create
        try:
            s3.create_bucket(Bucket=bucket_name)
            return True
        except Exception as e2:
            raise


def upload_json(bucket_name: str, key: str, obj):
    s3 = get_client()
    body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
    s3.put_object(Bucket=bucket_name, Key=key, Body=body, ContentType='application/json; charset=utf-8')


def download_json(bucket_name: str, key: str):
    s3 = get_client()
    try:
        resp = s3.get_object(Bucket=bucket_name, Key=key)
        data = resp['Body'].read()
        return json.loads(data.decode('utf-8'))
    except s3.exceptions.NoSuchKey:
        return None
    except botocore.exceptions.ClientError:
        return None


def upload_file(bucket_name: str, key: str, local_path: str):
    s3 = get_client()
    with open(local_path, 'rb') as f:
        s3.upload_fileobj(f, bucket_name, key)


def download_file(bucket_name: str, key: str, dest_path: str) -> bool:
    """Скачать объект S3 в указанный локальный путь. Возвращает True при успехе."""
    s3 = get_client()
    try:
        resp = s3.get_object(Bucket=bucket_name, Key=key)
        data = resp['Body'].read()
        os.makedirs(os.path.dirname(dest_path) or '.', exist_ok=True)
        with open(dest_path, 'wb') as f:
            f.write(data)
        return True
    except s3.exceptions.NoSuchKey:
        return False
    except botocore.exceptions.ClientError:
        return False


def list_keys(bucket_name: str, prefix: str = ''):
    s3 = get_client()
    paginator = s3.get_paginator('list_objects_v2')
    keys = []
    try:
        for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix):
            for item in page.get('Contents', []):
                keys.append(item['Key'])
    except botocore.exceptions.ClientError:
        return []
    return keys


def delete_key(bucket_name: str, key: str):
    s3 = get_client()
    try:
        s3.delete_object(Bucket=bucket_name, Key=key)
        return True
    except Exception:
        return False
