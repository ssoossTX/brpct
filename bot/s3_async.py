import os
import json

# Try to use aioboto3 if available, otherwise fall back to sync s3 module via run_in_executor
try:
    import aioboto3
    AIOboto3_AVAILABLE = True
except Exception:
    aioboto3 = None
    AIOboto3_AVAILABLE = False


async def get_client():
    endpoint = os.environ.get('S3_ENDPOINT', 'https://storage.yandexcloud.net')
    if AIOboto3_AVAILABLE:
        return aioboto3.client('s3', endpoint_url=endpoint)
    return None


async def ensure_bucket(bucket_name: str):
    if AIOboto3_AVAILABLE:
        async with (await get_client()) as client:
            try:
                await client.head_bucket(Bucket=bucket_name)
                return True
            except Exception:
                try:
                    await client.create_bucket(Bucket=bucket_name)
                    return True
                except Exception:
                    raise
    else:
        # fallback to sync module
        from . import s3 as s3_sync
        import asyncio
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, s3_sync.ensure_bucket, bucket_name)


async def upload_json(bucket_name: str, key: str, obj):
    if AIOboto3_AVAILABLE:
        body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
        async with (await get_client()) as client:
            await client.put_object(Bucket=bucket_name, Key=key, Body=body, ContentType='application/json; charset=utf-8')
    else:
        from . import s3 as s3_sync
        import asyncio
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, s3_sync.upload_json, bucket_name, key, obj)


async def download_json(bucket_name: str, key: str):
    if AIOboto3_AVAILABLE:
        async with (await get_client()) as client:
            try:
                resp = await client.get_object(Bucket=bucket_name, Key=key)
                data = await resp['Body'].read()
                return json.loads(data.decode('utf-8'))
            except Exception:
                return None
    else:
        from . import s3 as s3_sync
        import asyncio
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, s3_sync.download_json, bucket_name, key)


async def upload_file(bucket_name: str, key: str, local_path: str):
    if AIOboto3_AVAILABLE:
        async with (await get_client()) as client:
            async with await client.put_object(Bucket=bucket_name, Key=key, Body=open(local_path, 'rb')):
                return True
    else:
        from . import s3 as s3_sync
        import asyncio
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, s3_sync.upload_file, bucket_name, key, local_path)


async def download_file(bucket_name: str, key: str, dest_path: str) -> bool:
    if AIOboto3_AVAILABLE:
        async with (await get_client()) as client:
            try:
                resp = await client.get_object(Bucket=bucket_name, Key=key)
                data = await resp['Body'].read()
                os.makedirs(os.path.dirname(dest_path) or '.', exist_ok=True)
                with open(dest_path, 'wb') as f:
                    f.write(data)
                return True
            except Exception:
                return False
    else:
        from . import s3 as s3_sync
        import asyncio
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, s3_sync.download_file, bucket_name, key, dest_path)


async def list_keys(bucket_name: str, prefix: str = ''):
    if AIOboto3_AVAILABLE:
        async with (await get_client()) as client:
            paginator = client.get_paginator('list_objects_v2')
            keys = []
            try:
                async for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix):
                    for item in page.get('Contents', []):
                        keys.append(item['Key'])
            except Exception:
                return []
            return keys
    else:
        from . import s3 as s3_sync
        import asyncio
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, s3_sync.list_keys, bucket_name, prefix)
