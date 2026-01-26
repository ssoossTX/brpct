import os
import json
import tempfile
import requests
from typing import Dict, Any, Optional
import urllib.parse
import datetime
import time
# delay between individual messages in seconds (can be set via env MESSAGE_DELAY)
MESSAGE_DELAY = float(os.environ.get('MESSAGE_DELAY', '0.2'))
# parser импортируем только при необходимости (чтобы избежать ошибки при отсутствии pandas на старте)
# from parser import parse_schedule, save_json

TOKEN = os.environ.get('BOT_TOKEN')
OWNER_ID = int(os.environ.get('OWNER_ID', '0'))
DATA_DIR = os.environ.get('DATA_DIR', '/tmp/brpct_data')
SCHEDULE_FILE = os.path.join(DATA_DIR, 'schedules.json')
SUB_FILE = os.path.join(DATA_DIR, 'subscriptions.json')
USERS_FILE = os.path.join(DATA_DIR, 'users.json')
ORIGINALS_DIR = os.path.join(DATA_DIR, 'originals')

BUCKET = os.environ.get('S3_BUCKET', 'brpct-schedules')

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(ORIGINALS_DIR, exist_ok=True)

TELEGRAM_API = f'https://api.telegram.org/bot{TOKEN}'
CB_MAP_FILE = os.path.join(DATA_DIR, 'callback_map.json')
import hashlib
import asyncio
try:
    import aiohttp
    AIOHTTP_AVAILABLE = True
except Exception:
    aiohttp = None
    AIOHTTP_AVAILABLE = False

# optional S3 integration (sync and async)
try:
    from s3 import ensure_bucket, upload_json, download_json, upload_file, list_keys
    S3_ENABLED = True
except Exception:
    S3_ENABLED = False

try:
    from s3_async import ensure_bucket as ensure_bucket_async, upload_json as upload_json_async, download_json as download_json_async, upload_file as upload_file_async, list_keys as list_keys_async
    S3_ASYNC_AVAILABLE = True
except Exception:
    S3_ASYNC_AVAILABLE = False

# try to ensure bucket exists (best-effort)
if S3_ENABLED:
    try:
        ensure_bucket(BUCKET)
    except Exception:
        S3_ENABLED = False


# --- storage helpers ---

def load_json(path):
    if not os.path.exists(path):
        return {}
    with open(path, 'r', encoding='utf-8') as f:
        return json.load(f)


def save_json_file(path, obj):
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)

# --- subscriptions ---

def load_subscriptions():
    # prefer S3 copy if available and keep local copy in sync
    if S3_ENABLED:
        try:
            data = download_json(BUCKET, 'subscriptions.json')
            if data is not None:
                try:
                    save_json_file(SUB_FILE, data)
                except Exception as e:
                    print(f'failed to save subscriptions locally after S3 load: {e}')
                return data
        except Exception as e:
            print(f'load_subscriptions from S3 failed: {e}')
    return load_json(SUB_FILE)


def save_subscriptions(subs):
    # save locally first
    save_json_file(SUB_FILE, subs)
    # upload to S3 for persistence (retry once on failure)
    if S3_ENABLED:
        try:
            upload_json(BUCKET, 'subscriptions.json', subs)
        except Exception as e:
            print(f'upload_subscriptions to S3 failed, retrying once: {e}')
            try:
                upload_json(BUCKET, 'subscriptions.json', subs)
            except Exception as e2:
                print(f'upload_subscriptions retry failed: {e2}')
                # leave local copy; will try to sync on next load/save

def load_callback_map():
    # Use local copy if present (fast). Otherwise try to download from S3 and save locally.
    if os.path.exists(CB_MAP_FILE):
        try:
            return load_json(CB_MAP_FILE)
        except Exception as e:
            print(f'failed to load local callback_map: {e}')
    # local missing or broken -> try S3
    if S3_ENABLED:
        try:
            data = download_json(BUCKET, 'callback_map.json')
            if data is not None:
                try:
                    save_json_file(CB_MAP_FILE, data)
                except Exception as e:
                    print(f'failed to save callback_map locally after S3 load: {e}')
                return data
        except Exception as e:
            print(f'load_callback_map from S3 failed: {e}')
    # fallback: empty
    return {}


def save_callback_map(mapping):
    # save locally first
    save_json_file(CB_MAP_FILE, mapping)
    # upload to S3 for persistence (retry once on failure)
    if S3_ENABLED:
        try:
            upload_json(BUCKET, 'callback_map.json', mapping)
        except Exception as e:
            print(f'upload_callback_map to S3 failed, retrying once: {e}')
            try:
                upload_json(BUCKET, 'callback_map.json', mapping)
            except Exception as e2:
                print(f'upload_callback_map retry failed: {e2}')
                # leave local copy; will try to sync on next load/save

def load_users():
    # prefer S3 copy if available and keep local copy in sync
    if S3_ENABLED:
        try:
            data = download_json(BUCKET, 'users.json')
            if data is not None:
                try:
                    save_json_file(USERS_FILE, data)
                except Exception as e:
                    print(f'failed to save users locally after S3 load: {e}')
                return data
        except Exception as e:
            print(f'load_users from S3 failed: {e}')
    return load_json(USERS_FILE)


def save_users(users):
    save_json_file(USERS_FILE, users)
    if S3_ENABLED:
        try:
            upload_json(BUCKET, 'users.json', users)
        except Exception as e:
            print(f'upload_users to S3 failed: {e}')
            try:
                upload_json(BUCKET, 'users.json', users)
            except Exception as e2:
                print(f'upload_users retry failed: {e2}')

def subscribe(user_id: int, group: str):
    subs = load_subscriptions()
    key = str(user_id)
    groups = set(subs.get(key, []))
    groups.add(group)
    subs[key] = list(groups)
    save_subscriptions(subs)


def unsubscribe(user_id: int, group: str):
    subs = load_subscriptions()
    key = str(user_id)
    groups = set(subs.get(key, []))
    if group in groups:
        groups.remove(group)
    subs[key] = list(groups)
    save_subscriptions(subs)


def list_subscriptions(user_id: int):
    subs = load_subscriptions()
    return subs.get(str(user_id), [])


def get_available_groups():
    # return groups from latest schedules
    schedules = load_schedules()
    if not schedules:
        return []
    key = sorted(schedules.keys(), key=_key_to_dt, reverse=True)[0]
    return list(schedules[key].get('groups', {}).keys())


# --- favorites (per-user) ---
FAVORITES_FILE = os.path.join(DATA_DIR, 'favorites.json')


def load_favorites():
    # Use local copy if present (fast). Otherwise try to download from S3 and save locally.
    if os.path.exists(FAVORITES_FILE):
        try:
            return load_json(FAVORITES_FILE)
        except Exception as e:
            print(f'failed to load local favorites: {e}')
    # local missing or broken -> try S3
    if S3_ENABLED:
        try:
            data = download_json(BUCKET, 'favorites.json')
            if data is not None:
                try:
                    save_json_file(FAVORITES_FILE, data)
                except Exception as e:
                    print(f'failed to save favorites locally after S3 load: {e}')
                return data
        except Exception as e:
            print(f'load_favorites from S3 failed: {e}')
    # fallback: empty
    return {}


def save_favorites(favs):
    # save locally first
    save_json_file(FAVORITES_FILE, favs)
    # upload to S3 for persistence (retry once on failure)
    if S3_ENABLED:
        try:
            upload_json(BUCKET, 'favorites.json', favs)
            # if upload succeeded, re-download to sync local copy (in case other writers changed it)
            try:
                data = download_json(BUCKET, 'favorites.json')
                if data is not None:
                    try:
                        save_json_file(FAVORITES_FILE, data)
                    except Exception as e:
                        print(f'failed to save favorites locally after S3 re-download: {e}')
            except Exception as e:
                print(f'download after upload (favorites) failed: {e}')
        except Exception as e:
            print(f'upload_favorites to S3 failed, retrying once: {e}')
            try:
                upload_json(BUCKET, 'favorites.json', favs)
                try:
                    data = download_json(BUCKET, 'favorites.json')
                    if data is not None:
                        try:
                            save_json_file(FAVORITES_FILE, data)
                        except Exception as e2:
                            print(f'failed to save favorites locally after S3 re-download retry: {e2}')
                except Exception as e3:
                    print(f'download after upload retry (favorites) failed: {e3}')
            except Exception as e2:
                print(f'upload_favorites retry failed: {e2}')


def add_favorite(user_id: int, group_full: str):
    favs = load_favorites()
    key = str(user_id)
    groups = set(favs.get(key, []))
    groups.add(group_full)
    favs[key] = list(groups)
    save_favorites(favs)


def remove_favorite(user_id: int, group_full: str):
    favs = load_favorites()
    key = str(user_id)
    groups = set(favs.get(key, []))
    if group_full in groups:
        groups.remove(group_full)
    favs[key] = list(groups)
    save_favorites(favs)


def list_favorites(user_id: int):
    favs = load_favorites()
    return favs.get(str(user_id), [])


def build_favorites_keyboard_for_user(user_id: int):
    favs = list_favorites(user_id)
    kb = {'inline_keyboard': []}
    if not favs:
        return None
    # build 2 buttons per row: Show / Удалить
    for full in favs:
        # attempt to parse short and course
        if '(' in full and full.strip().endswith(')'):
            short = full.split(' (')[0]
            course_label = full[full.rfind('(')+1:-1].strip()
        else:
            short = full
            course_label = ''
        # show button -> group callback
        cb_show = _make_callback(f'group:{urllib.parse.quote_plus(course_label)}:{urllib.parse.quote_plus(short)}')
        cb_remove = _make_callback(f'fav_manage:remove:{urllib.parse.quote_plus(full)}')
        kb['inline_keyboard'].append([{'text': f'📌 {short}', 'callback_data': cb_show}, {'text': 'Удалить', 'callback_data': cb_remove}])
    return kb


def build_favorites_compact_for_user(user_id: int):
    """Compact favorites keyboard: only show buttons (used in /start message)."""
    favs = list_favorites(user_id)
    kb = {'inline_keyboard': []}
    if not favs:
        return None
    for full in favs:
        if '(' in full and full.strip().endswith(')'):
            short = full.split(' (')[0]
            course_label = full[full.rfind('(')+1:-1].strip()
        else:
            short = full
            course_label = ''
        cb_show = _make_callback(f'group:{urllib.parse.quote_plus(course_label)}:{urllib.parse.quote_plus(short)}')
        kb['inline_keyboard'].append([{'text': f'📌 {short}', 'callback_data': cb_show}])
    return kb


# --- telegram utils ---

def send_message(chat_id: int, text: str, reply_markup: Dict = None):
    url = TELEGRAM_API + '/sendMessage'
    payload = {'chat_id': chat_id, 'text': text}
    if reply_markup:
        payload['reply_markup'] = json.dumps(reply_markup)
    try:
        r = requests.post(url, data=payload, timeout=5)
        if r.status_code != 200:
            print(f'send_message failed: status={r.status_code} body={r.text}')
    except Exception as e:
        print(f'send_message exception: {e}')


def send_document(chat_id: int, path: str, caption: str = ''):
    url = TELEGRAM_API + '/sendDocument'
    try:
        with open(path, 'rb') as f:
            files = {'document': f}
            data = {'chat_id': chat_id, 'caption': caption}
            r = requests.post(url, files=files, data=data, timeout=10)
            if r.status_code != 200:
                print(f'send_document failed: status={r.status_code} body={r.text}')
    except Exception as e:
        print(f'send_document exception: {e}')


def send_photo(chat_id: int, photo: str, caption: str = ''):
    """Send photo by file_id, URL or local path. For local path we pass file handle, otherwise pass photo id/URL as data."""
    url = TELEGRAM_API + '/sendPhoto'
    # If looks like a local path, try sending as file; otherwise send by id/url
    try:
        if isinstance(photo, str) and os.path.exists(photo):
            with open(photo, 'rb') as f:
                files = {'photo': f}
                data = {'chat_id': chat_id, 'caption': caption}
                r = requests.post(url, files=files, data=data, timeout=10)
        else:
            data = {'chat_id': chat_id, 'photo': photo}
            if caption:
                data['caption'] = caption
            r = requests.post(url, data=data, timeout=10)
        if r.status_code != 200:
            print(f'send_photo failed: status={r.status_code} body={r.text}')
    except Exception as e:
        print(f'send_photo exception: {e}')


# helpers for inline keyboards / callbacks

def edit_message_text(chat_id: int, message_id: int, text: str, reply_markup: Dict = None):
    url = TELEGRAM_API + '/editMessageText'
    payload = {'chat_id': chat_id, 'message_id': message_id, 'text': text}
    if reply_markup:
        payload['reply_markup'] = json.dumps(reply_markup)
    try:
        r = requests.post(url, data=payload, timeout=5)
        if r.status_code != 200:
            print(f'edit_message_text failed: status={r.status_code} body={r.text}')
    except Exception as e:
        print(f'edit_message_text exception: {e}')


def answer_callback_query(callback_query_id: str, text: str = None, show_alert: bool = False):
    url = TELEGRAM_API + '/answerCallbackQuery'
    payload = {'callback_query_id': callback_query_id}
    if text:
        payload['text'] = text
        payload['show_alert'] = json.dumps(show_alert)
    try:
        r = requests.post(url, data=payload, timeout=3)
        if r.status_code != 200:
            print(f'answer_callback_query failed: status={r.status_code} body={r.text}')
    except Exception as e:
        print(f'answer_callback_query exception: {e}')


# --- async telegram helpers (aiohttp) ---
async def async_send_message(chat_id: int, text: str, reply_markup: Dict = None):
    if not AIOHTTP_AVAILABLE:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, send_message, chat_id, text, reply_markup)
    url = TELEGRAM_API + '/sendMessage'
    payload = {'chat_id': chat_id, 'text': text}
    if reply_markup:
        payload['reply_markup'] = json.dumps(reply_markup)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, data=payload, timeout=5) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    print(f'async_send_message failed: status={resp.status} body={body}')
    except Exception as e:
        print(f'async_send_message exception: {e}')

async def async_send_document(chat_id: int, path: str, caption: str = ''):
    if not AIOHTTP_AVAILABLE:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, send_document, chat_id, path, caption)
    url = TELEGRAM_API + '/sendDocument'
    try:
        async with aiohttp.ClientSession() as session:
            if isinstance(path, str) and os.path.exists(path):
                data = aiohttp.FormData()
                data.add_field('document', open(path, 'rb'), filename=os.path.basename(path))
                data.add_field('chat_id', str(chat_id))
                if caption:
                    data.add_field('caption', caption)
                async with session.post(url, data=data, timeout=10) as resp:
                    if resp.status != 200:
                        body = await resp.text()
                        print(f'async_send_document failed: status={resp.status} body={body}')
            else:
                # can't send non-local in this helper
                print('async_send_document: non-local documents not supported')
    except Exception as e:
        print(f'async_send_document exception: {e}')

async def async_send_photo(chat_id: int, photo: str, caption: str = ''):
    if not AIOHTTP_AVAILABLE:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, send_photo, chat_id, photo, caption)
    url = TELEGRAM_API + '/sendPhoto'
    try:
        async with aiohttp.ClientSession() as session:
            if isinstance(photo, str) and os.path.exists(photo):
                data = aiohttp.FormData()
                data.add_field('photo', open(photo, 'rb'), filename=os.path.basename(photo))
                data.add_field('chat_id', str(chat_id))
                if caption:
                    data.add_field('caption', caption)
                async with session.post(url, data=data, timeout=10) as resp:
                    if resp.status != 200:
                        body = await resp.text()
                        print(f'async_send_photo failed: status={resp.status} body={body}')
            else:
                payload = {'chat_id': chat_id, 'photo': photo}
                if caption:
                    payload['caption'] = caption
                async with session.post(url, data=payload, timeout=10) as resp:
                    if resp.status != 200:
                        body = await resp.text()
                        print(f'async_send_photo failed: status={resp.status} body={body}')
    except Exception as e:
        print(f'async_send_photo exception: {e}')

async def async_edit_message_text(chat_id: int, message_id: int, text: str, reply_markup: Dict = None):
    if not AIOHTTP_AVAILABLE:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, edit_message_text, chat_id, message_id, text, reply_markup)
    url = TELEGRAM_API + '/editMessageText'
    payload = {'chat_id': chat_id, 'message_id': message_id, 'text': text}
    if reply_markup:
        payload['reply_markup'] = json.dumps(reply_markup)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, data=payload, timeout=5) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    print(f'async_edit_message_text failed: status={resp.status} body={body}')
    except Exception as e:
        print(f'async_edit_message_text exception: {e}')

async def async_answer_callback_query(callback_query_id: str, text: str = None, show_alert: bool = False):
    if not AIOHTTP_AVAILABLE:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, answer_callback_query, callback_query_id, text, show_alert)
    url = TELEGRAM_API + '/answerCallbackQuery'
    payload = {'callback_query_id': callback_query_id}
    if text:
        payload['text'] = text
        payload['show_alert'] = json.dumps(show_alert)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, data=payload, timeout=3) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    print(f'async_answer_callback_query failed: status={resp.status} body={body}')
    except Exception as e:
        print(f'async_answer_callback_query exception: {e}')

def get_courses_from_schedules():
    schedules = load_schedules()
    if not schedules:
        return []
    # gather course labels from group names like 'TД-25-3 (1 курс)'
    courses = []
    for key in schedules.keys():
        groups = schedules[key].get('groups', {})
        for g in groups.keys():
            m = None
            # extract text in parentheses at end
            if '(' in g and g.strip().endswith(')'):
                m = g[g.rfind('(')+1:-1].strip()
            if m and m not in courses:
                courses.append(m)
    courses_sorted = sorted(courses, key=lambda s: s)
    return courses_sorted


def get_groups_by_course(course_label: str):
    schedules = load_schedules()
    if not schedules:
        return []
    key = sorted(schedules.keys(), key=_key_to_dt, reverse=True)[0]
    groups = schedules[key].get('groups', {})
    res = []
    for g in groups.keys():
        # match course label in parentheses
        if '(' in g and g.strip().endswith(')'):
            lbl = g[g.rfind('(')+1:-1].strip()
            if lbl == course_label:
                # short name without ' (X курс)'
                short = g.split(' (')[0]
                res.append(short)
    return res


def _make_callback(full_data: str):
    # ensure callback_data length <= 64, otherwise store mapping and return token
    if len(full_data) <= 64:
        return full_data
    token = hashlib.sha1(full_data.encode('utf-8')).hexdigest()[:12]
    mapping = load_callback_map()
    mapping[token] = full_data
    save_callback_map(mapping)
    print(f'stored callback token {token} for data len={len(full_data)}')
    return f'CBTOK:{token}'


def build_courses_keyboard(courses):
    # Build inline keyboard rows (2 per row)
    kb = {'inline_keyboard': []}
    row = []
    for i, c in enumerate(courses):
        data = _make_callback(f'course:{urllib.parse.quote_plus(c)}')
        row.append({'text': c, 'callback_data': data})
        if len(row) == 2:
            kb['inline_keyboard'].append(row)
            row = []
    if row:
        kb['inline_keyboard'].append(row)
    # add latest schedule and bell schedule button
    kb['inline_keyboard'].append([{'text': 'Последнее загруженное', 'callback_data': 'current:1'}, {'text': 'Расписание звонков', 'callback_data': 'bells'}])
    return kb


def build_groups_keyboard(course_label: str, page: int = 0, page_size: int = 4):
    groups = get_groups_by_course(course_label)
    total = len(groups)
    start = page * page_size
    end = start + page_size
    page_items = groups[start:end]
    kb = {'inline_keyboard': []}
    for name in page_items:
        cb = _make_callback(f'group:{urllib.parse.quote_plus(course_label)}:{urllib.parse.quote_plus(name)}')
        kb['inline_keyboard'].append([{'text': name, 'callback_data': cb}])
    nav = []
    if start > 0:
        nav.append({'text': '◀️ Назад', 'callback_data': _make_callback(f'groups:{urllib.parse.quote_plus(course_label)}:{page-1}')})
    if end < total:
        nav.append({'text': 'Вперёд ▶️', 'callback_data': _make_callback(f'groups:{urllib.parse.quote_plus(course_label)}:{page+1}')})
    if nav:
        kb['inline_keyboard'].append(nav)
    kb['inline_keyboard'].append([{'text': 'К курсам 🔙', 'callback_data': 'back:courses'}])
    return kb

# --- schedule store ---


def save_schedules(sch):
    save_json_file(SCHEDULE_FILE, sch)
    # upload to S3 (whole schedules file)
    if S3_ENABLED:
        try:
            upload_json(BUCKET, 'schedules/all.json', sch)
        except Exception:
            pass


async def notify_subscribers(parsed, key, owner_user_id=None):
    loop = asyncio.get_running_loop()
    # parsed: the parsed schedule dict for a single date/course key
    subs = await loop.run_in_executor(None, load_subscriptions)
    groups = parsed.get('groups', {})
    sent = 0
    # collect missing-group info for admin summary: {short_group: [uids...]}
    missing = {}
    for uid_str, user_groups in subs.items():
        try:
            uid = int(uid_str)
        except Exception:
            continue
        for g in user_groups:
            short_g = g.split(' (')[0]
            # if this subscribed group is present in the newly parsed groups
            if g in groups:
                rows = groups[g]
                text_out = f'Обновлено расписание {short_g} ({key}):\n' + '\n'.join(format_row(r) for r in rows if r)
                try:
                    await async_send_message(uid, text_out)
                    sent += 1
                except Exception as e:
                    print(f'notify send to {uid} failed: {e}')
            else:
                # уведомление подписчику о том, что для его группы расписания нет
                user_msg = (
                    f'В добавленном расписании нету группы {short_g} ' 
                    "либо же произошла ошибка на стороне бота, пожалуйста сообщите об ошибке если она произошла командой /rep сообщение"
                )
                try:
                    await async_send_message(uid, user_msg)
                    sent += 1
                    missing.setdefault(short_g, []).append(uid)
                except Exception as e:
                    print(f'notify (missing) send to {uid} failed: {e}')
            # always throttle between messages
            try:
                await asyncio.sleep(MESSAGE_DELAY)
            except Exception:
                pass
    # уведомить владельца о результате и приложить сводку по отсутствующим группам
    if owner_user_id:
        await async_send_message(owner_user_id, f'Авто-рассылка завершена. Сообщений отправлено: {sent}')
        if missing:
            parts = [f"{g} ({len(uids)} подпис.)" for g, uids in missing.items()]
            summary = 'Не найдено расписаний для групп: ' + ', '.join(parts)
            try:
                await async_send_message(owner_user_id, summary)
            except Exception:
                print('failed to send missing-groups summary to owner')
    return sent


def load_schedules():
    # try S3 first
    if S3_ENABLED:
        try:
            data = download_json(BUCKET, 'schedules/all.json')
            if data is not None:
                return data
        except Exception:
            pass
    # fallback to local
    return load_json(SCHEDULE_FILE)


def _key_to_dt(k: str) -> datetime.datetime:
    """Преобразовать ключ расписания в datetime для корректной сортировки.
    Поддерживает форматы: DD.MM.YYYY и ISO YYYY-MM-DD. Непарсибельные ключи -> минимальная дата.
    """
    if not k:
        return datetime.datetime.min
    # попытка формата дня.месяца.год
    try:
        return datetime.datetime.strptime(k, '%d.%m.%Y')
    except Exception:
        pass
    # попытка ISO-подобных форматов
    try:
        return datetime.datetime.fromisoformat(k)
    except Exception:
        pass
    # fallback
    return datetime.datetime.min

# --- originals (local cache + S3) ---

def upload_original_file(local_path: str) -> None:
    """Сохранить оригинал локально и загрузить на S3 (best-effort)."""
    if not S3_ENABLED:
        return
    key = f'originals/{os.path.basename(local_path)}'
    try:
        upload_file(BUCKET, key, local_path)
    except Exception as e:
        print(f'upload_original_file failed: {e}')


def download_original_file(basename: str) -> Optional[str]:
    """Скачать файл originals/<basename> из S3 в локальный кэш.
    Возвращает локальный путь или None.
    """
    if not S3_ENABLED:
        return None
    dest = os.path.join(ORIGINALS_DIR, basename)
    # если уже есть — вернуть
    if os.path.exists(dest):
        return dest
    key = f'originals/{basename}'
    try:
        from s3 import download_file as _dl
        ok = _dl(BUCKET, key, dest)
        if ok and os.path.exists(dest):
            return dest
    except Exception as e:
        print(f'download_original_file failed: {e}')
    return None


def get_latest_original_path() -> Optional[str]:
    """Вернуть путь к последнему оригиналу: локаль -> S3 (скачать и закешировать)."""
    # локаль
    try:
        files = sorted(os.listdir(ORIGINALS_DIR))
    except Exception:
        files = []
    if files:
        return os.path.join(ORIGINALS_DIR, files[-1])

    # попытаться взять с S3
    if S3_ENABLED:
        try:
            keys = list_keys(BUCKET, prefix='originals/')
            if not keys:
                return None
            key = sorted(keys)[-1]
            basename = os.path.basename(key)
            return download_original_file(basename)
        except Exception as e:
            print(f'get_latest_original_path s3 fallback failed: {e}')
    return None


# --- processing updates ---

async def handle_document_message(update: Dict[str, Any]):
    loop = asyncio.get_running_loop()
    message = update.get('message')
    if not message:
        return
    from_user = message.get('from', {})
    user_id = from_user.get('id')
    if user_id != OWNER_ID:
        await async_send_message(user_id, 'Только владелец может загружать расписание.')
        return
    doc = message.get('document')
    if not doc:
        await async_send_message(user_id, 'Документ не найден.')
        return
    file_id = doc['file_id']

    # get file path via aiohttp
    try:
        if AIOHTTP_AVAILABLE:
            async with aiohttp.ClientSession() as session:
                async with session.get(f'{TELEGRAM_API}/getFile', params={'file_id': file_id}, timeout=10) as resp:
                    data = await resp.json()
        else:
            import requests
            data = requests.get(f'{TELEGRAM_API}/getFile', params={'file_id': file_id}).json()
        file_path = data['result']['file_path']
        file_url = f'https://api.telegram.org/file/bot{TOKEN}/{file_path}'
        local_path = os.path.join(ORIGINALS_DIR, os.path.basename(file_path))
        # download file
        if AIOHTTP_AVAILABLE:
            async with aiohttp.ClientSession() as session:
                async with session.get(file_url, timeout=30) as fresp:
                    content = await fresp.read()
            await loop.run_in_executor(None, lambda: open(local_path, 'wb').write(content))
        else:
            import requests
            r2 = requests.get(file_url)
            with open(local_path, 'wb') as f:
                f.write(r2.content)
    except Exception as e:
        print(f'document download failed: {e}')
        await async_send_message(user_id, 'Не удалось скачать документ')
        return

    # parse (импортируем parser тут, чтобы не требовать pandas при инициализации функции)
    try:
        from parser import parse_schedule, save_json
    except Exception as e:
        print(f'parser import failed: {e}')
        await async_send_message(user_id, 'Не удалось распарсить файл: отсутствуют зависимости на сервисе. Попросите администратора задеплоить функцию с зависимостями.')
        return

    try:
        parsed = await loop.run_in_executor(None, lambda: __import__('parser').parse_schedule(local_path))
    except Exception as e:
        print(f'parse_schedule failed: {e}')
        await async_send_message(user_id, f'Ошибка при парсинге файла: {e}')
        return

    # сохраняем локально
    schedules = await loop.run_in_executor(None, load_schedules)
    # используем только дату как ключ, чтобы не дублировать курс (курсы указаны в названиях групп)
    key = f"{parsed.get('date')}"
    schedules[key] = parsed
    await loop.run_in_executor(None, save_schedules, schedules)

    # загрузить оригинал и JSON в bucket
    if S3_ENABLED:
        try:
            if S3_ASYNC_AVAILABLE:
                await upload_file_async(BUCKET, f'originals/{os.path.basename(local_path)}', local_path)
                await upload_json_async(BUCKET, f'schedules/{key}.json', parsed)
            else:
                await loop.run_in_executor(None, upload_file, BUCKET, f'originals/{os.path.basename(local_path)}', local_path)
                await loop.run_in_executor(None, upload_json, BUCKET, f'schedules/{key}.json', parsed)
        except Exception:
            pass

    await async_send_message(user_id, f'Файл принят и распарсен: {key}. Групп: {len(parsed.get("groups",{}))}')

    # автоматически уведомляем подписчиков для загруженных групп (best-effort)
    try:
        await notify_subscribers(parsed, key, user_id)
    except Exception as e:
        print(f'notify_subscribers failed: {e}')


async def handle_photo_message(update: Dict[str, Any]):
    """Owner-only: send photo to all known users by using incoming photo file_id and caption starting with /m"""
    loop = asyncio.get_running_loop()
    message = update.get('message')
    if not message:
        return
    from_user = message.get('from', {})
    user_id = from_user.get('id')
    if user_id != OWNER_ID:
        # ignore non-owner
        return
    caption = (message.get('caption') or '').strip()
    if not caption.startswith('/m'):
        return
    photos = message.get('photo', [])
    if not photos:
        await async_send_message(user_id, 'Фото не найдено.')
        return
    # take largest photo
    photo_obj = photos[-1]
    photo_id = photo_obj.get('file_id')
    parts = caption.split(maxsplit=1)
    msg_body = ''
    if len(parts) > 1:
        msg_body = parts[1].strip().strip('"')
    users = await loop.run_in_executor(None, load_users)
    if not users:
        await async_send_message(user_id, 'Нет известных пользователей для рассылки')
        return
    sent = 0
    failed = []
    total = len(users)
    for uid_str in list(users.keys()):
        try:
            uid = int(uid_str)
        except Exception:
            continue
        if uid == OWNER_ID:
            continue
        try:
            await async_send_photo(uid, photo_id, caption=msg_body)
            sent += 1
        except Exception as e:
            print(f'mass photo send to {uid} failed: {e}')
            failed.append(uid_str)
        try:
            await asyncio.sleep(MESSAGE_DELAY)
        except Exception:
            pass
    await async_send_message(user_id, f'Рассылка завершена. Отправлено: {sent}/{total}. Ошибки: {len(failed)}')


def find_group_in_schedules(group_query: str):
    schedules = load_schedules()
    # ищем в последнем датированном объекте (по ключам) — берём любой
    for key in sorted(schedules.keys(), key=_key_to_dt, reverse=True):
        groups = schedules[key].get('groups', {})
        # не точное совпадение - делаем нечёткий поиск
        q = group_query.strip().lower()
        for name in groups.keys():
            if q in name.lower() or name.lower() in q:
                return key, name, groups[name]
        # частичный поиск: начинается/содержит
        for name in groups.keys():
            if q.replace(' ', '') in name.lower().replace(' ', ''):
                return key, name, groups[name]
    return None, None, None


def format_row(row):
    if isinstance(row, dict):
        p = row.get('pair')
        # omit time (bell times) from user-visible output
        room = row.get('room') or ''
        subject = row.get('subject') or ''
        teacher = row.get('teacher') or ''
        parts = []
        if p:
            parts.append(f'{p}.')
        # time intentionally omitted
        if room:
            parts.append(f'[{room}]')
        if subject:
            parts.append(f'- {subject}')
        if teacher:
            parts.append(f'({teacher})')
        return ' '.join(parts).strip()
    return str(row)


async def handle_text_message(update: Dict[str, Any]):
    loop = asyncio.get_running_loop()

    message = update.get('message')
    if not message:
        return
    text = message.get('text', '').strip()
    chat_id = message['chat']['id']
    user_id = message['from']['id']

    if text.startswith('/start'):
        courses = await loop.run_in_executor(None, get_courses_from_schedules)
        if not courses:
            await async_send_message(chat_id, 'Расписаний нет. Попросите владельца загрузить файл.')
            return
        # build courses keyboard and prepend compact favorites rows (if any) so both appear in single message
        kb = await loop.run_in_executor(None, build_courses_keyboard, courses)
        fav_kb = await loop.run_in_executor(None, build_favorites_compact_for_user, user_id)
        if fav_kb:
            # prepend favorite rows before course rows
            try:
                kb['inline_keyboard'] = fav_kb['inline_keyboard'] + kb.get('inline_keyboard', [])
            except Exception:
                pass
        await async_send_message(chat_id, 'Здравствуйте! Этот бот предназначен для просмотра расписания занятий или же подписку на оповещение о новом расписании. Выберите курс ниже:', reply_markup=kb)
        return

    if text.startswith('/favorites'):
        favs = await loop.run_in_executor(None, list_favorites, user_id)
        if not favs:
            await async_send_message(chat_id, 'Избранное пусто')
            return
        kb = await loop.run_in_executor(None, build_favorites_keyboard_for_user, user_id)
        await async_send_message(chat_id, 'Избранное:', reply_markup=kb)
        return
    if text.startswith('/list'):
        groups = await loop.run_in_executor(None, get_available_groups)
        if not groups:
            await async_send_message(chat_id, 'Расписаний нет. Попросите владельца загрузить файл.')
            return
        await async_send_message(chat_id, 'Доступные группы:\n' + '\n'.join(groups))
        return
    if text.startswith('/subscribe'):
        parts = text.split(maxsplit=1)
        if len(parts) == 1:
            await async_send_message(chat_id, 'Использование: /subscribe <группа>')
            return
        group_q = parts[1]
        key, name, rows = await loop.run_in_executor(None, find_group_in_schedules, group_q)
        if not name:
            await async_send_message(chat_id, 'Группа не найдена. Отправим оригинал файла и сообщение.')
            # отправить оригинал (локаль -> S3-фоллбек)
            path = await loop.run_in_executor(None, get_latest_original_path)
            if path:
                await async_send_document(chat_id, path, caption='Оригинальный файл')
            await async_send_message(chat_id, 'Расписания вашей группы нету')
            return
        await loop.run_in_executor(None, subscribe, user_id, name)
        await async_send_message(chat_id, f'Подписка добавлена на {name}')
        return
    if text.startswith('/unsubscribe'):
        parts = text.split(maxsplit=1)
        if len(parts) == 1:
            await async_send_message(chat_id, 'Использование: /unsubscribe <группа>')
            return
        group_q = parts[1]
        key, name, rows = await loop.run_in_executor(None, find_group_in_schedules, group_q)
        if not name:
            await async_send_message(chat_id, 'Группа не найдена.')
            return
        await loop.run_in_executor(None, unsubscribe, user_id, name)
        await async_send_message(chat_id, f'Отписан от {name}')
        return
    if text.startswith('/get'):
        parts = text.split(maxsplit=1)
        if len(parts) == 1:
            await async_send_message(chat_id, 'Использование: /get <группа>')
            return
        group_q = parts[1]
        key, name, rows = await loop.run_in_executor(None, find_group_in_schedules, group_q)
        if not name:
            await async_send_message(chat_id, 'Расписания вашей группы нету')
            path = await loop.run_in_executor(None, get_latest_original_path)
            if path:
                await async_send_document(chat_id, path, caption='Оригинальный файл')
            return
        short_name = name.split(' (')[0]
        text_out = f'Расписание {short_name} ({key}):\n' + '\n'.join(format_row(r) for r in rows if r)
        await async_send_message(chat_id, text_out)
        return

    if text.startswith('/rep'):
        parts = text.split(maxsplit=1)
        if len(parts) == 1 or not parts[1].strip():
            await async_send_message(chat_id, 'Использование: /rep "ваше сообщение" — отправит репорт владельцу бота')
            return
        if OWNER_ID == 0:
            await async_send_message(chat_id, 'Невозможно отправить репорт — не задан OWNER_ID у бота.')
            return
        report_text = parts[1].strip().strip('"')
        from_user = message.get('from', {})
        sender_id = from_user.get('id')
        username = from_user.get('username') or (from_user.get('first_name') or '')
        ts = (datetime.datetime.utcnow() + datetime.timedelta(hours=3)).strftime('%d.%m.%Y %H:%M:%S')
        report_msg = f'Новый репорт от {username} (id={sender_id})\nВремя: {ts} (UTC+3)\nТекст: {report_text}'
        try:
            await async_send_message(OWNER_ID, report_msg)
            await async_send_message(chat_id, 'Спасибо — ваш репорт отправлен владельцу.')
        except Exception as e:
            print(f'report send failed: {e}')
            await async_send_message(chat_id, 'Не удалось отправить репорт — попробуйте позже.')
        return

    if text.startswith('/m'):
        # owner-only: send message to all users who ever wrote to bot
        if user_id != OWNER_ID:
            await async_send_message(chat_id, 'Только владелец может использовать эту команду')
            return
        parts = text.split(maxsplit=1)
        if len(parts) == 1 or not parts[1].strip():
            await async_send_message(chat_id, 'Использование: /m "ваше сообщение"')
            return
        msg_body = parts[1].strip().strip('"')
        users = await loop.run_in_executor(None, load_users)
        if not users:
            await async_send_message(chat_id, 'Нет известных пользователей для рассылки')
            return
        sent = 0
        failed = []
        total = len(users)
        for uid_str in list(users.keys()):
            try:
                uid = int(uid_str)
            except Exception:
                continue
            if uid == OWNER_ID:
                # skip owner to avoid duplicate
                continue
            try:
                await async_send_message(uid, msg_body)
                sent += 1
            except Exception as e:
                print(f'mass send to {uid_str} failed: {e}')
                failed.append(uid_str)
            # throttle between messages
            try:
                await asyncio.sleep(MESSAGE_DELAY)
            except Exception:
                pass
        await async_send_message(chat_id, f'Рассылка завершена. Отправлено: {sent}/{total}. Ошибки: {len(failed)}')
        return

    if text.startswith('/broadcast'):
        # only owner
        if user_id != OWNER_ID:
            await async_send_message(chat_id, 'Только владелец может запускать рассылку')
            return
        # собрать подписки и отправить
        subs = await loop.run_in_executor(None, load_subscriptions)
        schedules = await loop.run_in_executor(None, load_schedules)
        if not schedules:
            await async_send_message(chat_id, 'Нет расписаний для рассылки')
            return
        key = sorted(schedules.keys(), key=_key_to_dt, reverse=True)[0]
        groups = schedules[key].get('groups', {})
        sent = 0
        for uid_str, user_groups in subs.items():
            try:
                uid = int(uid_str)
            except Exception:
                continue
            for g in user_groups:
                if g in groups:
                    rows = groups[g]
                    short_g = g.split(' (')[0]
                    text_out = f'Расписание {short_g} ({key}):\n' + '\n'.join(format_row(r) for r in rows if r)
                    try:
                        await async_send_message(uid, text_out)
                        sent += 1
                    except Exception as e:
                        print(f'broadcast send to {uid} failed: {e}')
                else:
                    try:
                        await async_send_message(uid, f'Расписания вашей группы {g} нету')
                    except Exception as e:
                        print(f'broadcast missing group message to {uid} failed: {e}')
                    # отправляем оригинал (безопасно)
                    try:
                        path = await loop.run_in_executor(None, get_latest_original_path)
                    except Exception as e:
                        print(f'get_latest_original_path failed: {e}')
                        path = None
                    if path:
                        try:
                            await async_send_document(uid, path, caption='Оригинальный файл')
                            sent += 1
                        except Exception as e:
                            print(f'broadcast send document to {uid} failed: {e}')
                # throttle between messages
                try:
                    await asyncio.sleep(MESSAGE_DELAY)
                except Exception:
                    pass
        await async_send_message(chat_id, f'Рассылка завершена. Сообщений отправлено: {sent}')
        return

    # fallback
    await async_send_message(chat_id, 'Неизвестная команда. Доступно: /list, /get <группа>, /subscribe <группа>, /unsubscribe <группа>')


# --- entry point for Yandex Cloud Function ---

async def handle_callback_query(update: Dict[str, Any]):
    loop = asyncio.get_running_loop()
    cq = update.get('callback_query')
    if not cq:
        return
    data = cq.get('data','')
    # resolve tokenized callbacks if present
    callback_id = cq.get('id')
    from_user = cq.get('from', {})
    userid = from_user.get('id')
    message = cq.get('message', {})
    chat_id = message.get('chat', {}).get('id')
    message_id = message.get('message_id')

    if data.startswith('CBTOK:'):
        token = data.split(':',1)[1]
        mapping = await loop.run_in_executor(None, load_callback_map)
        mapped = mapping.get(token)
        if mapped:
            print(f'resolved CBTOK {token} -> {mapped}')
            data = mapped
        else:
            await async_answer_callback_query(callback_id, text='Ошибка callback: токен не найден')
            return

    print(f'handle_callback_query: user={userid} data={data} chat_id={chat_id} message_id={message_id}')
    try:
        if data.startswith('course:'):
            course = urllib.parse.unquote_plus(data.split(':',1)[1])
            kb = await loop.run_in_executor(None, build_groups_keyboard, course, 0)
            txt = f'Группы — {course}'
            if chat_id and message_id:
                await async_edit_message_text(chat_id, message_id, txt, reply_markup=kb)
            else:
                print(f'course callback: sending groups to user {userid} (no chat/message to edit)')
                await async_send_message(userid, txt, reply_markup=kb)
            await async_answer_callback_query(callback_id)
            return

        if data.startswith('current:'):
            # show date of the latest schedule
            schedules = await loop.run_in_executor(None, load_schedules)
            if not schedules:
                await async_answer_callback_query(callback_id, text='Нет загруженных расписаний')
                return
            latest_key = sorted(schedules.keys(), key=_key_to_dt, reverse=True)[0]
            # edit original message to show current schedule date and add button to go to courses
            txt = f'Последнее загруженное расписание: {latest_key}'
            kb = {'inline_keyboard': [[{'text': 'К курсам 🔙', 'callback_data': 'back:courses'}]]}
            if chat_id and message_id:
                await async_edit_message_text(chat_id, message_id, txt, reply_markup=kb)
            else:
                await async_send_message(userid, txt, reply_markup=kb)
            await async_answer_callback_query(callback_id, text=f'Последнее загруженное: {latest_key}')
            return

        if data == 'bells':
            # show bell schedule menu
            kb = {'inline_keyboard': [[{'text': 'Понедельник', 'callback_data': 'bell:mon'}], [{'text': 'Вт, Ср, Чт, Пт', 'callback_data': 'bell:wd'}], [{'text': 'Суббота', 'callback_data': 'bell:sat'}], [{'text': 'К курсам 🔙', 'callback_data': 'back:courses'}]]}
            txt = 'Расписание звонков:'
            if chat_id and message_id:
                await async_edit_message_text(chat_id, message_id, txt, reply_markup=kb)
            else:
                await async_send_message(userid, txt, reply_markup=kb)
            await async_answer_callback_query(callback_id)
            return

        if data.startswith('groups:'):
            parts = data.split(':')
            course = urllib.parse.unquote_plus(parts[1])
            page = int(parts[2])
            kb = await loop.run_in_executor(None, build_groups_keyboard, course, page)
            txt = f'Группы — {course} (страница {page+1})'
            if chat_id and message_id:
                await async_edit_message_text(chat_id, message_id, txt, reply_markup=kb)
            else:
                print(f'groups callback: sending page {page} to user {userid} (no chat/message to edit)')
                await async_send_message(userid, txt, reply_markup=kb)
            await async_answer_callback_query(callback_id)
            return

        if data.startswith('group:'):
            # Show last 3 schedule dates for this group and let user pick
            try:
                _, course_enc, group_enc = data.split(':',2)
                course = urllib.parse.unquote_plus(course_enc)
                group = urllib.parse.unquote_plus(group_enc)
            except Exception:
                await async_answer_callback_query(callback_id, text='Ошибка данных')
                return
            full_name = f"{group} ({course})"
            print(f'group callback: full_name={full_name}')
            schedules = await loop.run_in_executor(None, load_schedules)
            if not schedules:
                await async_answer_callback_query(callback_id, text='Нет загруженных расписаний')
                return
            # collect keys (dates) where this group exists
            keys = []
            for k in sorted(schedules.keys(), key=_key_to_dt, reverse=True):
                groups = schedules[k].get('groups', {})
                # match by short name or full name
                for gname in groups.keys():
                    short = gname.split(' (')[0]
                    if short == group or gname == full_name:
                        print(f'found group {gname} in schedule {k}')
                        keys.append(k)
                        break
            print(f'keys for group {group}: {keys}')
            if not keys:
                await async_answer_callback_query(callback_id, text='Группа не найдена в расписаниях')
                return
            # take up to 3 latest
            keys = keys[:3]
            kb = {'inline_keyboard': []}
            for d in keys:
                cb = _make_callback(f'group_show:{urllib.parse.quote_plus(course)}:{urllib.parse.quote_plus(group)}:{urllib.parse.quote_plus(d)}')
                kb['inline_keyboard'].append([{'text': d, 'callback_data': cb}])
            back_cb = _make_callback(f'groups:{urllib.parse.quote_plus(course)}:0')
            kb['inline_keyboard'].append([{'text': 'К группам курса 🔙', 'callback_data': back_cb}])
            txt = f'Выберите дату расписания для {group} ({course}):'
            if chat_id and message_id:
                await async_edit_message_text(chat_id, message_id, txt, reply_markup=kb)
            else:
                await async_send_message(userid, txt, reply_markup=kb)
            await async_answer_callback_query(callback_id)
            return

        if data.startswith('back:courses'):
            courses = await loop.run_in_executor(None, get_courses_from_schedules)
            kb = await loop.run_in_executor(None, build_courses_keyboard, courses)
            # prepend user's favorites (compact, no delete buttons) to courses keyboard if present
            try:
                fav_kb = await loop.run_in_executor(None, build_favorites_compact_for_user, userid)
                if fav_kb:
                    kb['inline_keyboard'] = fav_kb['inline_keyboard'] + kb.get('inline_keyboard', [])
            except Exception:
                pass
            txt = 'Выберите курс:'
            if chat_id and message_id:
                await async_edit_message_text(chat_id, message_id, txt, reply_markup=kb)
            else:
                # fallback: send as new message to user
                await async_send_message(userid, txt, reply_markup=kb)
            await async_answer_callback_query(callback_id)
            return

        if data.startswith('group_show:'):
            # send selected schedule for group
            try:
                _, course_enc, group_enc, date_enc = data.split(':',3)
                course = urllib.parse.unquote_plus(course_enc)
                group = urllib.parse.unquote_plus(group_enc)
                date_key = urllib.parse.unquote_plus(date_enc)
            except Exception:
                await async_answer_callback_query(callback_id, text='Ошибка данных')
                return
            schedules = await loop.run_in_executor(None, load_schedules)
            sched = schedules.get(date_key)
            if not sched:
                await async_answer_callback_query(callback_id, text='Расписание не найдено')
                return
            # find group full name
            groups = sched.get('groups', {})
            found_name = None
            for gname in groups.keys():
                short = gname.split(' (')[0]
                if short == group or gname == f"{group} ({course})":
                    found_name = gname
                    break
            if not found_name:
                await async_answer_callback_query(callback_id, text='Группа не найдена в выбранном расписании')
                return
            rows = groups[found_name]
            short_name = found_name.split(' (')[0]
            text_out = f'Расписание {short_name} ({date_key}):\n' + '\n'.join(format_row(r) for r in rows if r)
            # subscription + favorites buttons
            enc = urllib.parse.quote_plus(found_name)
            subs = await loop.run_in_executor(None, list_subscriptions, userid)
            is_sub = found_name in subs
            btn_text = 'Отписаться' if is_sub else 'Подписаться'
            cb_toggle = _make_callback(f'toggle_sub:{enc}')
            # favorite toggle
            favs = await loop.run_in_executor(None, list_favorites, userid)
            is_fav = found_name in favs
            btn_fav_text = 'Удалить из избранного' if is_fav else 'В избранное'
            cb_fav = _make_callback(f'fav_toggle:{enc}')
            back_cb = f'groups:{urllib.parse.quote_plus(course)}:0'
            kb = {'inline_keyboard': [[{'text': btn_text, 'callback_data': cb_toggle}, {'text': btn_fav_text, 'callback_data': cb_fav}], [{'text': 'К группам курса 🔙', 'callback_data': back_cb}]]}
            try:
                await async_send_message(userid, text_out, reply_markup=kb)
                await async_answer_callback_query(callback_id, text='Отправил расписание')
            except Exception as e:
                print(f'group_show: send_message failed: {e}')
                try:
                    await async_answer_callback_query(callback_id, text='Ошибка при отправке расписания')
                except Exception:
                    pass
            return

        if data.startswith('toggle_sub:'):
            try:
                encoded = data.split(':',1)[1]
                group_full = urllib.parse.unquote_plus(encoded)
            except Exception:
                await async_answer_callback_query(callback_id, text='Ошибка данных')
                return
            # toggle for user
            subs = await loop.run_in_executor(None, list_subscriptions, userid)
            if group_full in subs:
                await loop.run_in_executor(None, unsubscribe, userid, group_full)
                new_state = False
            else:
                await loop.run_in_executor(None, subscribe, userid, group_full)
                new_state = True
            # update button in place
            btn_text = 'Отписаться' if new_state else 'Подписаться'
            cb = _make_callback(f'toggle_sub:{urllib.parse.quote_plus(group_full)}')
            # try to extract course label from full group name to return to groups list
            course_label = None
            if '(' in group_full and group_full.strip().endswith(')'):
                course_label = group_full[group_full.rfind('(')+1:-1].strip()
            if course_label:
                back_cb = f'groups:{urllib.parse.quote_plus(course_label)}:0'
                back_text = 'К группам курса 🔙'
            else:
                back_cb = 'back:courses'
                back_text = 'К курсам 🔙'
            kb = {'inline_keyboard': [[{'text': btn_text, 'callback_data': cb}], [{'text': back_text, 'callback_data': back_cb}]]}
            if chat_id and message_id:
                # keep same message text
                msg_text = message.get('text') or ''
                await async_edit_message_text(chat_id, message_id, msg_text, reply_markup=kb)
            await async_answer_callback_query(callback_id, text='Статус подписки обновлён')
            return

        if data.startswith('fav_toggle:'):
            try:
                encoded = data.split(':',1)[1]
                group_full = urllib.parse.unquote_plus(encoded)
            except Exception:
                await async_answer_callback_query(callback_id, text='Ошибка данных')
                return
            favs = await loop.run_in_executor(None, list_favorites, userid)
            if group_full in favs:
                await loop.run_in_executor(None, remove_favorite, userid, group_full)
                new_state = False
            else:
                await loop.run_in_executor(None, add_favorite, userid, group_full)
                new_state = True
            # update buttons in place: keep subscribe button as-is and toggle favorite text
            # try to extract course label
            course_label = None
            if '(' in group_full and group_full.strip().endswith(')'):
                course_label = group_full[group_full.rfind('(')+1:-1].strip()
            if course_label:
                back_cb = f'groups:{urllib.parse.quote_plus(course_label)}:0'
                back_text = 'К группам курса 🔙'
            else:
                back_cb = 'back:courses'
                back_text = 'К курсам 🔙'
            subs = await loop.run_in_executor(None, list_subscriptions, userid)
            is_sub = group_full in subs
            btn_text = 'Отписаться' if is_sub else 'Подписаться'
            favs = await loop.run_in_executor(None, list_favorites, userid)
            is_fav = group_full in favs
            btn_fav_text = 'Удалить из избранного' if is_fav else 'В избранное'
            cb_sub = _make_callback(f'toggle_sub:{urllib.parse.quote_plus(group_full)}')
            cb_fav = _make_callback(f'fav_toggle:{urllib.parse.quote_plus(group_full)}')
            kb = {'inline_keyboard': [[{'text': btn_text, 'callback_data': cb_sub}, {'text': btn_fav_text, 'callback_data': cb_fav}], [{'text': back_text, 'callback_data': back_cb}]]}
            if chat_id and message_id:
                msg_text = message.get('text') or ''
                await async_edit_message_text(chat_id, message_id, msg_text, reply_markup=kb)
            await async_answer_callback_query(callback_id, text='Статус избранного обновлён')
            return

        if data.startswith('fav_manage:remove:'):
            try:
                _, _, encoded = data.split(':',2)
                group_full = urllib.parse.unquote_plus(encoded)
            except Exception:
                await async_answer_callback_query(callback_id, text='Ошибка данных')
                return
            await loop.run_in_executor(None, remove_favorite, userid, group_full)
            # try to update favorites keyboard in place
            if chat_id and message_id:
                kb = await loop.run_in_executor(None, build_favorites_keyboard_for_user, userid)
                txt = 'Избранное:'
                if kb:
                    await async_edit_message_text(chat_id, message_id, txt, reply_markup=kb)
                else:
                    await async_edit_message_text(chat_id, message_id, 'Избранное пусто', reply_markup=None)
            await async_answer_callback_query(callback_id, text='Группа удалена из избранного')
            return

        if data.startswith('refresh:'):
            await async_answer_callback_query(callback_id, text='Обновление...')
            await async_send_message(userid, 'Для обновления загрузите новый файл расписания (только владелец).')
            return

        if data.startswith('bell:'):
            # send the selected bell schedule
            try:
                _, which = data.split(':',1)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            bell_texts = {
                'mon': 'Расписание звонков — Понедельник:\n\nРазговор о важном: 08:30-09:00\n1-я пара: 09:10-09:50, 09:55-10:35\n2-я пара: 10:45-11:25 / 11:30-12:10 (для 1,3 курса) / 11:55-12:35 (для 2,4 курса)\n3-я пара: 12:45-13:25, 13:30-14:10\n4-я пара: 14:20-15:00, 15:05-15:45\n5-я пара: 15:55-16:55\n\nОбеды (по курсам): II, IV — 11:25-11:55; I, III — 12:10-12:45',
                'wd': 'Расписание звонков — Вт/Ср/Чт/Пт:\n\n1-я пара: 08:30-09:15, 09:20-10:05\n2-я пара: 10:15-11:00 / 11:05-11:50 (для 1,3 курса) / 11:30-12:15 (для 2,4 курса)\n3-я пара: 12:25-13:10, 13:15-14:00\n4-я пара: 14:10-14:50, 14:55-15:35\n5-я пара: 15:45-16:45\n\nОбеды (по курсам): II, IV — 11:00-11:30; I, III — 11:50-12:25',
                'sat': 'Расписание звонков — Суббота:\n\n1-я пара: 08:30-09:30\n2-я пара: 09:40-10:40\n3-я пара: 10:50-11:50 (для 1,3 курса) или 11:00-12:00 (для 2,4 курса)\n4-я пара: 12:10-13:10\n5-я пара: 13:20-14:20\n\nОбед (по курсам): II, IV — 10:40-11:00; I, III — 11:50-12:10'
            }
            txt = bell_texts.get(which, 'Расписание звонков не найдено')
            try:
                await async_send_message(userid, txt)
                await async_answer_callback_query(callback_id, text='Отправил расписание звонков')
            except Exception as e:
                print(f'failed to send bell schedule: {e}')
                await async_answer_callback_query(callback_id, text='Ошибка отправки')
            return

        if data == 'help':
            await async_answer_callback_query(callback_id)
            await async_send_message(userid, 'Выберите курс, затем группу. Можно подписаться на группу командой /subscribe <группа>.')
            return
    except Exception as e:
        print(f'handle_callback_query exception: {e}')
        try:
            answer_callback_query(callback_id, text='Ошибка сервера')
        except Exception as e2:
            print(f'Failed to answer callback: {e2}')
        return


def record_user_from_update(update: Dict[str, Any]):
    # record user info (id, username, name, last_seen)
    u = None
    if update.get('message'):
        u = update.get('message', {}).get('from')
    elif update.get('callback_query'):
        u = update.get('callback_query', {}).get('from')
    if not u:
        return
    uid = u.get('id')
    if not uid:
        return
    users = load_users()
    key = str(uid)
    now = (datetime.datetime.utcnow() + datetime.timedelta(hours=3)).strftime('%d.%m.%Y %H:%M:%S')
    users.setdefault(key, {})
    # keep basic metadata
    users[key]['username'] = u.get('username') or users[key].get('username')
    if u.get('first_name'):
        users[key]['first_name'] = u.get('first_name')
    if u.get('last_name'):
        users[key]['last_name'] = u.get('last_name')
    users[key]['last_seen'] = now
    save_users(users)


async def handle_update_async(update):
    loop = asyncio.get_running_loop()
    # callback? (process callbacks irrespective of message text)
    if update.get('callback_query'):
        try:
            await loop.run_in_executor(None, record_user_from_update, update)
        except Exception as e:
            print(f'record_user_from_update failed: {e}')
        await handle_callback_query(update)
        return

    # document? (owner uploads) — record user and handle
    if update.get('message', {}).get('document'):
        try:
            await loop.run_in_executor(None, record_user_from_update, update)
        except Exception as e:
            print(f'record_user_from_update failed: {e}')
        await handle_document_message(update)
        return

    # photo with caption command? (owner can send photo with caption starting with /m)
    if update.get('message', {}).get('photo') and (update.get('message', {}).get('caption') or '').strip().startswith('/'):
        try:
            await loop.run_in_executor(None, record_user_from_update, update)
        except Exception as e:
            print(f'record_user_from_update failed: {e}')
        await handle_photo_message(update)
        return

    # text message
    text = update.get('message', {}).get('text')
    if text is None:
        return
    # if it's not a command (doesn't start with '/'), ignore to save resources
    if not text.strip().startswith('/'):
        return
    # otherwise it's a command — record user and handle it
    try:
        await loop.run_in_executor(None, record_user_from_update, update)
    except Exception as e:
        print(f'record_user_from_update failed: {e}')
    await handle_text_message(update)


def handler(event, context):
    # event['body'] содержит JSON от Telegram
    body = event.get('body')
    if not body:
        return {'statusCode': 200, 'body': ''}
    update = json.loads(body)
    try:
        asyncio.run(handle_update_async(update))
    except Exception as e:
        print(f'handle_update_async failed: {e}')
    return {'statusCode': 200, 'body': ''}


if __name__ == '__main__':
    print('Этот модуль предназначен для запуска как Yandex Function. Тестируйте локально используя эмулятор или HTTP wrapper.')
