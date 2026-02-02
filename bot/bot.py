import os
import json
import tempfile
import requests
from typing import Dict, Any, Optional
import urllib.parse
import datetime
import time
import re
import uuid
# delay between individual messages in seconds (can be set via env MESSAGE_DELAY)
# по умолчанию 0 — сообщения отправляются без паузы (риск rate-limit у Telegram)
MESSAGE_DELAY = float(os.environ.get('MESSAGE_DELAY', '0.05'))
# how many recipients to process in one batch before persisting markers (can be set via env JOB_BATCH_SIZE)
JOB_BATCH_SIZE = int(os.environ.get('JOB_BATCH_SIZE', '10'))
# how many recipients to process per incoming webhook invocation (to limit time and leverage Telegram retries)
BATCH_PER_INVOCATION = int(os.environ.get('BATCH_PER_INVOCATION', '50'))
# how long (seconds) to wait for Telegram retry by keeping connection open (default ~65s)
TG_RETRY_WAIT = int(os.environ.get('TG_RETRY_WAIT', '65'))
# chunk size for chunked broadcast files (messages per chunk file)
CHUNK_SIZE = int(os.environ.get('CHUNK_SIZE', '50'))

def get_chunk_size():
    """Return current chunk size from environment (fallback to module default)."""
    try:
        v = int(os.environ.get('CHUNK_SIZE', str(CHUNK_SIZE)))
        if v <= 0:
            return CHUNK_SIZE
        return v
    except Exception:
        return CHUNK_SIZE
# chunk lock TTL (seconds) - how long a chunk lock is considered valid
CHUNK_LOCK_TTL = int(os.environ.get('CHUNK_LOCK_TTL', '3600'))
# parser импортируем только при необходимости (чтобы избежать ошибки при отсутствии pandas на старте)
# from parser import parse_schedule, save_json

TOKEN = os.environ.get('BOT_TOKEN')
OWNER_ID = int(os.environ.get('OWNER_ID', '0'))
DATA_DIR = os.environ.get('DATA_DIR', '/tmp/brpct_data')
SCHEDULE_FILE = os.path.join(DATA_DIR, 'schedules.json')
SUB_FILE = os.path.join(DATA_DIR, 'subscriptions.json')
CHAT_SUB_FILE = os.path.join(DATA_DIR, 'chat_subscriptions.json')
USERS_FILE = os.path.join(DATA_DIR, 'users.json')
ORIGINALS_DIR = os.path.join(DATA_DIR, 'originals')

BUCKET = os.environ.get('S3_BUCKET', 'brpct-schedules')

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(ORIGINALS_DIR, exist_ok=True)

TELEGRAM_API = f'https://api.telegram.org/bot{TOKEN}'
CB_MAP_FILE = os.path.join(DATA_DIR, 'callback_map.json')
import hashlib

# optional S3 integration
try:
    from s3 import ensure_bucket, upload_json, download_json, upload_file, list_keys
    S3_ENABLED = True
except Exception:
    S3_ENABLED = False

# try to ensure bucket exists (best-effort)
if S3_ENABLED:
    try:
        ensure_bucket(BUCKET)
    except Exception:
        S3_ENABLED = False

# --- bell schedules (structural representation) ---
BELL_SCHEDULES = {
    'mon': {
        'talk': '08:30-09:00',
        'pairs': {
            1: ('09:10-09:50', '09:55-10:35'),
            2: {'common': '10:45-11:25', 'by_course': {1: '11:30-12:10', 3: '11:30-12:10', 2: '11:55-12:35', 4: '11:55-12:35'}},
            3: ('12:45-13:25', '13:30-14:10'),
            4: ('14:20-15:00', '15:05-15:45'),
            5: ('15:55-16:55', None),
        },
        'lunch': {1: '12:10-12:45', 2: '11:25-11:55', 3: '12:10-12:45', 4: '11:25-11:55'}
    },
    'wd': {
        'pairs': {
            1: ('08:30-09:15', '09:20-10:05'),
            2: {'common': '10:15-11:00', 'by_course': {1: '11:05-11:50', 3: '11:05-11:50', 2: '11:30-12:15', 4: '11:30-12:15'}},
            3: ('12:25-13:10', '13:15-14:00'),
            4: ('14:10-14:50', '14:55-15:35'),
            5: ('15:45-16:45', None),
        },
        'lunch': {1: '11:50-12:25', 2: '11:00-11:30', 3: '11:50-12:25', 4: '11:00-11:30'}
    },
    'sat': {
        'pairs': {
            1: ('08:30-09:30', None),
            2: ('09:40-10:40', None),
            3: {'by_course': {1: '10:50-11:50', 3: '10:50-11:50', 2: '11:00-12:00', 4: '11:00-12:00'}},
            4: ('12:10-13:10', None),
            5: ('13:20-14:20', None),
        },
        'lunch': {1: '11:50-12:10', 2: '10:40-11:00', 3: '11:50-12:10', 4: '10:40-11:00'}
    }
}


def _course_num_from_group_name(name: str) -> Optional[int]:
    """Попытаться извлечь номер курса из строки типа 'Группа X (1 курс)' или '(I курс)'."""
    if not name or '(' not in name:
        return None
    inside = name[name.rfind('(')+1:name.rfind(')')]
    # try arabic
    m = re.search(r"(\d)", inside)
    if m:
        try:
            return int(m.group(1))
        except Exception:
            pass
    # try roman
    romans = {'i':1,'ii':2,'iii':3,'iv':4}
    tok = inside.strip().lower().split()[0]
    return romans.get(tok)


def build_bell_summary(parsed: Dict[str,Any], group_name: str) -> str:
    """Вернуть текст расписания звонков для заданного parsed-расписания и группы."""
    tag = (parsed or {}).get('bell_tag', 'wd')
    tag = tag if tag in BELL_SCHEDULES else 'wd'
    schedule = BELL_SCHEDULES.get(tag, {})
    name = {'mon': 'Понедельник', 'wd': 'Вт/Ср/Чт/Пт', 'sat': 'Суббота'}.get(tag, tag)
    lines = [f'Расписание звонков — {name}:']
    if schedule.get('talk'):
        lines.append(f'Разговор о важном: {schedule.get("talk")}')
    course_num = _course_num_from_group_name(group_name)
    for i in range(1,6):
        p = schedule.get('pairs', {}).get(i)
        if not p:
            continue
        if isinstance(p, tuple):
            if p[1]:
                lines.append(f'{i}-я пара: {p[0]}, {p[1]}')
            else:
                lines.append(f'{i}-я пара: {p[0]}')
        else:
            # dict with common/by_course or only by_course
            parts = []
            if p.get('common'):
                parts.append(p['common'])
            byc = p.get('by_course') or {}
            if course_num and byc.get(course_num):
                parts.append(byc.get(course_num))
            elif byc:
                # format all course-specific parts
                parts.extend([f"{v} (для {k} курса)" for k, v in sorted(byc.items())])
            lines.append(f'{i}-я пара: ' + ' / '.join(parts))
    # lunch
    lunch = None
    lunch_map = schedule.get('lunch', {})
    if course_num and lunch_map:
        lunch = lunch_map.get(course_num)
    if lunch:
        lines.append(f'Обед: {lunch}')
    return '\n'.join(lines)


def generate_schedule_image(parsed: Dict[str,Any], group_name: str) -> str:
    """Сгенерировать простую PNG-таблицу расписания для группы. Возвращает путь к временном файлу."""
    try:
        from PIL import Image, ImageDraw, ImageFont
    except Exception:
        raise ImportError('Pillow is required for image generation')

    rows = parsed.get('groups', {}).get(group_name, [])
    date = parsed.get('date', '')
    header = f'{group_name} ({date})'

    # try to find a TTF font with Cyrillic support
    font_path_candidates = [
        '/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf',
        '/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf',
        '/usr/share/fonts/truetype/freefont/FreeSans.ttf',
    ]
    font_path = None
    for p in font_path_candidates:
        if os.path.exists(p):
            font_path = p
            break

    # larger fonts so content fills area
    header_font_size = 36
    cell_font_size = 28
    try:
        if font_path:
            header_font = ImageFont.truetype(font_path, header_font_size)
            cell_font = ImageFont.truetype(font_path, cell_font_size)
        else:
            header_font = ImageFont.load_default()
            cell_font = ImageFont.load_default()
    except Exception:
        header_font = ImageFont.load_default()
        cell_font = ImageFont.load_default()

    # prepare table rows (columns: №, Время, Каб.+Предмет (преподаватель))
    data_rows = []
    for r in rows:
        num = r.get('pair') or ''
        time_txt = _get_pair_time_text(parsed, group_name, num)
        room = r.get('room') or ''
        subj = r.get('subject') or ''
        teacher = r.get('teacher') or ''
        subj_full = subj
        if teacher:
            subj_full = f'{subj} ({teacher})' if subj else f'({teacher})'
        data_rows.append((str(num), time_txt or '', room, subj_full))

    lunch = _get_lunch_text(parsed, group_name)

    # layout params (make image taller than wide)
    width = 700
    padding = 20
    col_no_w = 64
    col_time_w = 240
    # merge room into subject column
    col_rest_w = width - padding*2 - col_no_w - col_time_w

    # text wrapping helper
    def wrap_text(draw, text, font, max_width):
        if not text:
            return []
        words = text.split()
        lines = []
        cur = ''
        for w in words:
            test = cur + (' ' if cur else '') + w
            if draw.textlength(test, font=font) <= max_width:
                cur = test
            else:
                if cur:
                    lines.append(cur)
                cur = w
        if cur:
            lines.append(cur)
        return lines

    # measure line heights
    dummy_img = Image.new('RGB', (10, 10))
    draw = ImageDraw.Draw(dummy_img)
    lh = int(cell_font.getbbox('Hg')[3] - cell_font.getbbox('Hg')[1]) + 8
    header_h = int(header_font.getbbox('Hg')[3] - header_font.getbbox('Hg')[1]) + 12

    # compute heights
    row_heights = []
    wrapped_rows = []
    for cols in data_rows:
        num, time_txt, room, subj_full = cols
        subj_lines = wrap_text(draw, subj_full, cell_font, col_rest_w)
        room_lines = wrap_text(draw, room, cell_font, col_rest_w)
        time_lines = wrap_text(draw, time_txt, cell_font, col_time_w)
        total_cell_lines = len(room_lines) + len(subj_lines) if (room_lines or subj_lines) else 1
        h = max(total_cell_lines, len(time_lines), 1) * lh
        row_heights.append(h)
        wrapped_rows.append((num, time_lines, room_lines, subj_lines))

    total_table_h = sum(row_heights) + (len(row_heights)-1) * 2
    total_h = padding*2 + header_h + total_table_h + (lh + 30 if lunch else 0) + 40
    # let height automatically depend on content; enforce a small safe minimum so header has space
    min_h = padding*2 + header_h + 40
    if total_h < min_h:
        total_h = min_h

    img = Image.new('RGB', (width, total_h), 'white')
    draw = ImageDraw.Draw(img)

    # draw header (centered)
    x = padding
    y = padding
    title_w = draw.textlength(header, font=header_font)
    draw.text(((width - title_w) / 2, y), header, fill='black', font=header_font)
    y += header_h

    # draw table border
    table_x0 = padding
    table_x1 = width - padding
    table_y0 = y
    table_y1 = y + total_table_h
    draw.rectangle([table_x0-2, table_y0-2, table_x1+2, table_y1+2], outline='black', width=2)

    # draw column separators (more visible)
    sep_x1 = table_x0 + col_no_w
    sep_x2 = sep_x1 + col_time_w
    # vertical separators
    draw.line([(sep_x1, table_y0), (sep_x1, table_y1)], fill='black', width=2)
    draw.line([(sep_x2, table_y0), (sep_x2, table_y1)], fill='black', width=2)

    # iterate rows
    cur_y = table_y0
    for idx, (num, time_lines, room_lines, subj_lines) in enumerate(wrapped_rows):
        h = row_heights[idx]
        # draw horizontal separator (top of row)
        draw.line([(table_x0, cur_y), (table_x1, cur_y)], fill='black', width=2)
        # №
        draw.text((table_x0+8, cur_y + (h - lh) // 2), num, fill='black', font=cell_font)
        # time (center vertically)
        ty = cur_y + (h - (len(time_lines) * lh)) // 2
        for tl in time_lines:
            draw.text((sep_x1+8, ty), tl, fill='black', font=cell_font)
            ty += lh
        # room (render above subject inside the same cell, slightly dimmer)
        cell_x = sep_x2 + 8
        ry = cur_y + 6
        for rl in room_lines:
            draw.text((cell_x, ry), rl, fill='black', font=cell_font)
            ry += lh
        # subjects below room
        sy = ry
        for sl in subj_lines:
            draw.text((cell_x, sy), sl, fill='black', font=cell_font)
            sy += lh
        cur_y += h
    # bottom line of table
    draw.line([(table_x0, table_y1), (table_x1, table_y1)], fill='black', width=2)

    # lunch (placed a bit lower and centered)
    if lunch:
        cur_y = table_y1 + 18
        lunch_text = f'Обед: {lunch}'
        lw = draw.textlength(lunch_text, font=cell_font)
        draw.text(((width - lw) / 2, cur_y), lunch_text, fill='black', font=cell_font)
        cur_y += lh

    # save
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix='.png')
    img.save(tmp.name, format='PNG')
    tmp.close()
    return tmp.name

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


# --- chat (group) subscriptions ---

def load_chat_subscriptions():
    # structure: {"<chat_id>": ["Group A", "Group B"]}
    if S3_ENABLED:
        try:
            data = download_json(BUCKET, 'chat_subscriptions.json')
            if data is not None:
                try:
                    save_json_file(CHAT_SUB_FILE, data)
                except Exception as e:
                    print(f'failed to save chat_subscriptions locally after S3 load: {e}')
                return data
        except Exception as e:
            print(f'load_chat_subscriptions from S3 failed: {e}')
    return load_json(CHAT_SUB_FILE)


def save_chat_subscriptions(subs):
    save_json_file(CHAT_SUB_FILE, subs)
    if S3_ENABLED:
        try:
            upload_json(BUCKET, 'chat_subscriptions.json', subs)
        except Exception as e:
            print(f'upload_chat_subscriptions to S3 failed, retrying once: {e}')
            try:
                upload_json(BUCKET, 'chat_subscriptions.json', subs)
            except Exception as e2:
                print(f'upload_chat_subscriptions retry failed: {e2}')
                # leave local copy


def toggle_chat_subscription(chat_id: int, group_name: str) -> bool:
    """Toggle subscription for a chat. Returns True if now subscribed, False if unsubscribed."""
    subs = load_chat_subscriptions() or {}
    s = subs.get(str(chat_id), [])
    if group_name in s:
        s = [g for g in s if g != group_name]
        subs[str(chat_id)] = s
        save_chat_subscriptions(subs)
        return False
    else:
        s.append(group_name)
        subs[str(chat_id)] = s
        save_chat_subscriptions(subs)
        return True


def list_chat_subscriptions(chat_id: int):
    subs = load_chat_subscriptions() or {}
    return subs.get(str(chat_id), [])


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

def send_message(chat_id: int, text: str, reply_markup: Dict = None) -> bool:
    url = TELEGRAM_API + '/sendMessage'
    payload = {'chat_id': chat_id, 'text': text}
    if reply_markup:
        payload['reply_markup'] = json.dumps(reply_markup)
    try:
        r = requests.post(url, data=payload, timeout=5)
        if r.status_code != 200:
            print(f'send_message failed: status={r.status_code} body={r.text}')
            return False
        return True
    except Exception as e:
        print(f'send_message exception: {e}')
        return False


def send_document(chat_id: int, path: str, caption: str = '') -> bool:
    url = TELEGRAM_API + '/sendDocument'
    try:
        with open(path, 'rb') as f:
            files = {'document': f}
            data = {'chat_id': chat_id, 'caption': caption}
            r = requests.post(url, files=files, data=data, timeout=10)
            if r.status_code != 200:
                print(f'send_document failed: status={r.status_code} body={r.text}')
                return False
            return True
    except Exception as e:
        print(f'send_document exception: {e}')
        return False


def send_photo(chat_id: int, photo: str, caption: str = '', reply_markup: Dict = None) -> bool:
    """Send photo by file_id, URL or local path. Supports passing reply_markup for inline keyboard."""
    url = TELEGRAM_API + '/sendPhoto'
    # If looks like a local path, try sending as file; otherwise send by id/url
    try:
        if isinstance(photo, str) and os.path.exists(photo):
            with open(photo, 'rb') as f:
                files = {'photo': f}
                data = {'chat_id': chat_id}
                if caption:
                    data['caption'] = caption
                if reply_markup:
                    data['reply_markup'] = json.dumps(reply_markup)
                r = requests.post(url, files=files, data=data, timeout=10)
        else:
            data = {'chat_id': chat_id, 'photo': photo}
            if caption:
                data['caption'] = caption
            if reply_markup:
                data['reply_markup'] = json.dumps(reply_markup)
            r = requests.post(url, data=data, timeout=10)
        if r.status_code != 200:
            print(f'send_photo failed: status={r.status_code} body={r.text}')
            return False
        return True
    except Exception as e:
        print(f'send_photo exception: {e}')
        return False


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


def edit_message_caption(chat_id: int, message_id: int, caption: str, reply_markup: Dict = None):
    """Edit caption of media messages (photos, etc.)."""
    url = TELEGRAM_API + '/editMessageCaption'
    payload = {'chat_id': chat_id, 'message_id': message_id}
    if caption is not None:
        payload['caption'] = caption
    if reply_markup:
        payload['reply_markup'] = json.dumps(reply_markup)
    try:
        r = requests.post(url, data=payload, timeout=5)
        if r.status_code != 200:
            print(f'edit_message_caption failed: status={r.status_code} body={r.text}')
    except Exception as e:
        print(f'edit_message_caption exception: {e}')


def edit_message_reply_markup(chat_id: int, message_id: int, reply_markup: Dict):
    """Edit only the reply_markup (keyboard) of a message."""
    url = TELEGRAM_API + '/editMessageReplyMarkup'
    payload = {'chat_id': chat_id, 'message_id': message_id}
    if reply_markup:
        payload['reply_markup'] = json.dumps(reply_markup)
    try:
        r = requests.post(url, data=payload, timeout=5)
        if r.status_code != 200:
            print(f'edit_message_reply_markup failed: status={r.status_code} body={r.text}')
    except Exception as e:
        print(f'edit_message_reply_markup exception: {e}')


def delete_message(chat_id: int, message_id: int):
    url = TELEGRAM_API + '/deleteMessage'
    payload = {'chat_id': chat_id, 'message_id': message_id}
    try:
        r = requests.post(url, data=payload, timeout=5)
        if r.status_code != 200:
            print(f'delete_message failed: status={r.status_code} body={r.text}')
    except Exception as e:
        print(f'delete_message exception: {e}')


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


# --- chunk processing helpers ---

def _chunk_lock_key(job_id: str, idx: int) -> str:
    return f'jobs/{job_id}/chunks/{idx}.lock'


def _chunk_done_key(job_id: str, idx: int) -> str:
    return f'jobs/{job_id}/chunks/{idx}.done'


def _chunk_key(job_id: str, idx: int) -> str:
    return f'jobs/{job_id}/chunks/{idx}.json'


def _delete_chunk_file(job_id: str, idx: int):
    # try to delete from S3 if enabled, else remove local path
    key = _chunk_key(job_id, idx)
    if S3_ENABLED:
        try:
            from s3 import delete_key
            delete_key(BUCKET, key)
            return True
        except Exception as e:
            print(f'failed to delete chunk from s3: {e}')
            return False
    else:
        path = os.path.join(DATA_DIR, key)
        if os.path.exists(path):
            try:
                os.remove(path)
                return True
            except Exception as e:
                print(f'failed to delete local chunk file {path}: {e}')
                return False
    return False


def _delete_lock_file(job_id: str, idx: int):
    key = _chunk_lock_key(job_id, idx)
    if S3_ENABLED:
        try:
            from s3 import delete_key
            delete_key(BUCKET, key)
            return True
        except Exception as e:
            print(f'failed to delete lock from s3: {e}')
            return False
    else:
        path = os.path.join(DATA_DIR, key)
        if os.path.exists(path):
            try:
                os.remove(path)
                return True
            except Exception as e:
                print(f'failed to delete local lock file {path}: {e}')
                return False
    return False


def process_broadcast_chunk(job_id: str, idx: int, owner_chat_id: int):
    """Process chunk idx synchronously (Variant A). This is triggered by owner action.
    Ensures lock, idempotence and writes sent markers. Returns summary string.
    """
    # load job
    job = s3_get_json(f'jobs/{job_id}.json') or {}
    if not job:
        send_message(owner_chat_id, f'Job {job_id} не найден')
        return
    # only job owner may process the chunk
    try:
        job_owner = job.get('owner')
        if job_owner and int(job_owner) != int(owner_chat_id):
            send_message(owner_chat_id, 'Недостаточно прав для обработки этой пачки')
            return
    except Exception:
        # if comparison fails, be conservative and deny
        send_message(owner_chat_id, 'Недостаточно прав для обработки этой пачки')
        return
    # check done
    if s3_get_json(_chunk_done_key(job_id, idx)):
        send_message(owner_chat_id, f'Пачка {idx+1} уже обработана')
        return
    # attempt to acquire lock
    lock_key = _chunk_lock_key(job_id, idx)
    lock = s3_get_json(lock_key)
    now_dt = datetime.datetime.utcnow() + datetime.timedelta(hours=3)
    if lock:
        try:
            locked_at = lock.get('ts')
            locked_dt = datetime.datetime.strptime(locked_at, '%d.%m.%Y %H:%M:%S')
            elapsed = (now_dt - locked_dt).total_seconds()
            if elapsed < CHUNK_LOCK_TTL:
                send_message(owner_chat_id, f'Пачка {idx+1} уже в обработке (заблокирована {int(elapsed)}s назад)')
                return
            else:
                send_message(owner_chat_id, f'Пачка {idx+1} была заблокирована давно ({int(elapsed)}s), перехватываю')
        except Exception:
            send_message(owner_chat_id, f'Пачка {idx+1} уже в обработке')
            return
    try:
        s3_put_json(lock_key, {'locked_by': owner_chat_id, 'ts': _now_ts()})
    except Exception as e:
        print(f'failed to write chunk lock {lock_key}: {e}')
        send_message(owner_chat_id, 'Не удалось установить блокировку пачки — попробуйте позже')
        return

    # load chunk
    chunk = s3_get_json(_chunk_key(job_id, idx))
    if not chunk:
        send_message(owner_chat_id, f'Пачка {idx+1} не найдена')
        # release lock
        try:
            s3_put_json(_chunk_done_key(job_id, idx), {'ts': _now_ts()})
        except Exception:
            pass
        return

    tasks = chunk.get('tasks', [])
    sent = 0
    failed = 0
    parsed = None
    # process tasks (Plan B: collect per-chunk sent/failed, write one .done file)
    chunk_sent_ids = []
    chunk_failed = []  # list of {'id': tid, 'reason': str}

    for t in tasks:
        tid = t.get('id')
        # idempotence: skip if already recorded in any chunk .done
        if is_task_sent(job_id, tid):
            continue
        try:
            kind = t.get('kind')
            uid = t.get('uid')
            success = False
            if kind == 'group':
                g = t.get('group')
                date_key = t.get('date')
                schedules = load_schedules()
                parsed = schedules.get(date_key, {})
                groups = parsed.get('groups', {})
                if g in groups:
                    rows = groups[g]
                    short_g = g.split(' (')[0]
                    img = None
                    try:
                        img = generate_schedule_image(parsed, g)
                    except ImportError:
                        img = None
                    except Exception as e:
                        print(f'generate_schedule_image for broadcast group {g} failed: {e}')
                        img = None

                    # try send photo first, fallback to text
                    if img:
                        ok = send_photo(uid, img)
                        if ok:
                            success = True
                        else:
                            lines = '\n'.join(format_row(r, parsed, g) for r in rows if r)
                            lunch = _get_lunch_text(parsed, g)
                            text_out = f'Расписание {short_g} ({date_key}):\n' + lines
                            if lunch:
                                text_out += '\n\nОбед: ' + lunch
                            ok2 = send_message(uid, text_out)
                            if ok2:
                                success = True
                    else:
                        lines = '\n'.join(format_row(r, parsed, g) for r in rows if r)
                        lunch = _get_lunch_text(parsed, g)
                        text_out = f'Расписание {short_g} ({date_key}):\n' + lines
                        if lunch:
                            text_out += '\n\nОбед: ' + lunch
                        ok = send_message(uid, text_out)
                        if ok:
                            success = True

                    # cleanup image file
                    try:
                        if img and os.path.exists(img):
                            try:
                                os.remove(img)
                            except Exception:
                                pass
                    except Exception:
                        pass
                else:
                    ok = send_message(uid, f'Расписания вашей группы {g} нету')
                    if ok:
                        success = True
            elif kind == 'message':
                ok = send_message(t.get('uid'), t.get('body'))
                if ok:
                    success = True
            elif kind == 'photo':
                ok = send_photo(t.get('uid'), t.get('photo_id'), caption=t.get('caption'))
                if ok:
                    success = True
            else:
                print(f'unknown task kind {kind}')

            # collect per-chunk results
            if success:
                chunk_sent_ids.append(tid)
                sent += 1
            else:
                chunk_failed.append({'id': tid, 'reason': 'send_failed'})
                failed += 1
        except Exception as e:
            print(f'task {tid} failed: {e}')
            chunk_failed.append({'id': tid, 'reason': str(e)})
            failed += 1
        try:
            time.sleep(MESSAGE_DELAY)
        except Exception:
            pass

    # write chunk .done with sent/failed lists
    try:
        done_obj = {'ts': _now_ts(), 'sent': chunk_sent_ids, 'failed': chunk_failed}
        s3_put_json(_chunk_done_key(job_id, idx), done_obj)
    except Exception as e:
        print(f'failed to write chunk done for {job_id}/{idx}: {e}')

    # update job metadata: aggregate sent/failed and recompute remaining
    try:
        job.setdefault('sent', []).extend(chunk_sent_ids)
        job.setdefault('failed', []).extend([x.get('id') for x in chunk_failed])
        chunks_count = job.get('chunks_count', 0)
        rem = []
        for i in range(chunks_count):
            c = s3_get_json(_chunk_key(job_id, i)) or {}
            d = s3_get_json(_chunk_done_key(job_id, i)) or {}
            done_sent = set(d.get('sent', []))
            for tt in c.get('tasks', []):
                tid = tt.get('id')
                if tid not in done_sent and tid not in rem:
                    rem.append(tid)
        job['remaining_tasks'] = rem
        update_job(job_id, job)
    except Exception as e:
        print(f'failed to update job after chunk processing: {e}')

    # delete chunk file (we already wrote detailed .done earlier)
    try:
        _delete_chunk_file(job_id, idx)
    except Exception:
        pass
    # remove lock
    try:
        _delete_lock_file(job_id, idx)
    except Exception as e:
        print(f'failed to remove lock for chunk {job_id}/{idx}: {e}')
    send_message(owner_chat_id, f'Пачка {idx+1} обработана. Отправлено: {sent}. Ошибок: {failed}')
    return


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
    kb['inline_keyboard'].append([{'text': 'Рассылка для бесед', 'callback_data': 'bcast_chats'}, {'text': 'Последнее загруженное', 'callback_data': 'current:1'}])
    kb['inline_keyboard'].append([{'text': 'Расписание звонков', 'callback_data': 'bells'}])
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


def notify_subscribers(parsed, key, owner_user_id=None):
    # parsed: the parsed schedule dict for a single date/course key
    subs = load_subscriptions()
    groups = parsed.get('groups', {})
    sent = 0
    # collect missing-group info for admin summary: {short_group: [uids...]}
    missing = {}

    # cache generated images per group to avoid re-generating
    generated_images = {}
    pillow_missing = False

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
                # try to send image; generate once per group
                img_path = generated_images.get(g)
                if img_path is None and not pillow_missing:
                    try:
                        img_path = generate_schedule_image(parsed, g)
                        generated_images[g] = img_path
                    except ImportError:
                        pillow_missing = True
                        img_path = None
                    except Exception as e:
                        print(f'generate_schedule_image for {g} failed: {e}')
                        img_path = None

                if img_path:
                    try:
                        send_photo(uid, img_path)
                        sent += 1
                    except Exception as e:
                        print(f'notify send_photo to {uid} failed: {e}')
                        # fallback to text
                        try:
                            lines = '\n'.join(format_row(r, parsed, g) for r in rows if r)
                            lunch = _get_lunch_text(parsed, g)
                            text_out = f'Обновлено расписание {short_g} ({key}):\n' + lines
                            if lunch:
                                text_out += '\n\nОбед: ' + lunch
                            send_message(uid, text_out)
                            sent += 1
                        except Exception as e2:
                            print(f'notify (fallback) send to {uid} failed: {e2}')
                else:
                    # Pillow not available or generation failed — send text fallback
                    try:
                        lines = '\n'.join(format_row(r, parsed, g) for r in rows if r)
                        lunch = _get_lunch_text(parsed, g)
                        text_out = f'Обновлено расписание {short_g} ({key}):\n' + lines
                        if lunch:
                            text_out += '\n\nОбед: ' + lunch
                        send_message(uid, text_out)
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
                    send_message(uid, user_msg)
                    sent += 1
                    missing.setdefault(short_g, []).append(uid)
                except Exception as e:
                    print(f'notify (missing) send to {uid} failed: {e}')
            # always throttle between messages
            try:
                time.sleep(MESSAGE_DELAY)
            except Exception:
                pass

    # cleanup generated images
    for p in list(generated_images.values()):
        try:
            if p and os.path.exists(p):
                os.unlink(p)
        except Exception:
            pass

    # уведомить владельца о результате и приложить сводку по отсутствующим группам
    if owner_user_id:
        send_message(owner_user_id, f'Авто-рассылка завершена. Сообщений отправлено: {sent}')
        if missing:
            parts = [f"{g} ({len(uids)} подпис.)" for g, uids in missing.items()]
            summary = 'Не найдено расписаний для групп: ' + ', '.join(parts)
            try:
                send_message(owner_user_id, summary)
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

def handle_document_message(update: Dict[str, Any]):
    message = update.get('message')
    if not message:
        return
    from_user = message.get('from', {})
    user_id = from_user.get('id')
    if user_id != OWNER_ID:
        send_message(user_id, 'Только владелец может загружать расписание.')
        return
    doc = message.get('document')
    if not doc:
        send_message(user_id, 'Документ не найден.')
        return
    file_id = doc['file_id']
    # get file path
    r = requests.get(f'{TELEGRAM_API}/getFile', params={'file_id': file_id}).json()
    file_path = r['result']['file_path']
    file_url = f'https://api.telegram.org/file/bot{TOKEN}/{file_path}'
    local_path = os.path.join(ORIGINALS_DIR, os.path.basename(file_path))
    r2 = requests.get(file_url)
    with open(local_path, 'wb') as f:
        f.write(r2.content)

    # parse (импортируем parser тут, чтобы не требовать pandas при инициализации функции)
    try:
        from parser import parse_schedule, save_json
    except Exception as e:
        print(f'parser import failed: {e}')
        send_message(user_id, 'Не удалось распарсить файл: отсутствуют зависимости на сервисе. Попросите администратора задеплоить функцию с зависимостями.')
        return

    try:
        parsed = parse_schedule(local_path)
    except Exception as e:
        print(f'parse_schedule failed: {e}')
        send_message(user_id, f'Ошибка при парсинге файла: {e}')
        return

    # считываем подпись (caption) для определения набора звонков (пн/б/сб)
    caption = (message.get('caption') or '').strip().lower()
    m = re.search(r"\b(пн|б|сб)\b", caption or '')
    if m:
        tok = m.group(1)
        tag = 'mon' if tok == 'пн' else ('sat' if tok == 'сб' else 'wd')
    else:
        tag = 'wd'
    parsed['bell_tag'] = tag

    # сохраняем локально
    schedules = load_schedules()
    # используем только дату как ключ, чтобы не дублировать курс (курсы указаны в названиях групп)
    key = f"{parsed.get('date')}"
    schedules[key] = parsed
    save_schedules(schedules)

    # загрузить оригинал и JSON в bucket
    if S3_ENABLED:
        try:
            upload_file(BUCKET, f'originals/{os.path.basename(local_path)}', local_path)
            upload_json(BUCKET, f'schedules/{key}.json', parsed)
        except Exception:
            pass

    send_message(user_id, f'Файл принят и распарсен: {key}. Групп: {len(parsed.get("groups",{}))}')

    # create schedule broadcast job: build tasks per subscriber/group and write chunk files
    try:
        subs = load_subscriptions()
        groups = parsed.get('groups', {})
        recipients = []
        subs_snapshot = {}
        for uid_str, user_groups in subs.items():
            try:
                uid = int(uid_str)
            except Exception:
                continue
            interested = [g for g in user_groups if g in groups]
            missing = [g for g in user_groups if g not in groups]
            if interested or missing:
                recipients.append(uid)
                subs_snapshot[str(uid)] = {'interested': interested, 'missing': missing}
        if not recipients:
            send_message(user_id, 'Нет подписчиков для рассылки')
        else:
            job_id = str(uuid.uuid4())
            sig = _job_signature('schedule_broadcast', user_id, key)
            existing = None
            try:
                existing = find_running_job_by_signature(sig)
            except Exception as e:
                print(f'find_running_job_by_signature failed for schedule_broadcast: {e}')
            if existing:
                print(f'find_running_job_by_signature returned existing schedule_broadcast {existing}; ignoring duplicate request')
            else:
                tasks = []
                for uid in recipients:
                    entry = subs_snapshot.get(str(uid), {})
                    for g in entry.get('interested', []):
                        tid = str(uuid.uuid4())
                        tasks.append({'id': tid, 'uid': uid, 'kind': 'group', 'group': g, 'date': key})
                    # if some subscribed groups are missing — send one message per user listing them
                    missing = entry.get('missing', [])
                    if missing:
                        short_names = [m.split(' (')[0] for m in missing]
                        body = f'В добавленном расписании на {key} нет расписания для ваших групп: {", ".join(short_names)}. Возможно, произошёл сбой — проверьте.'
                        tid = str(uuid.uuid4())
                        tasks.append({'id': tid, 'uid': uid, 'kind': 'message', 'body': body})

                # include chat (group) subscriptions as group-kind tasks as well
                try:
                    chat_subs = load_chat_subscriptions() or {}
                    for chat_id_str, groups in chat_subs.items():
                        try:
                            chat_id = int(chat_id_str)
                        except Exception:
                            continue
                        for g in groups:
                            if g in groups:
                                # only include if this group exists in the parsed schedule
                                # g stored as 'Group (Course)'
                                tid = str(uuid.uuid4())
                                tasks.append({'id': tid, 'uid': chat_id, 'kind': 'group', 'group': g, 'date': key})
                except Exception as e:
                    print(f'failed to include chat subscriptions in schedule broadcast: {e}')

                total = len(tasks)
                # split tasks into chunk files (dynamic CHUNK_SIZE)
                chunk_size = get_chunk_size()
                chunks = []
                for i in range(0, len(tasks), chunk_size):
                    chunk_tasks = tasks[i:i+chunk_size]
                    chunk_meta = {'idx': len(chunks), 'tasks': chunk_tasks, 'count': len(chunk_tasks), 'created_at': _now_ts()}
                    chunks.append(chunk_meta)
                for c in chunks:
                    try:
                        s3_put_json(f'jobs/{job_id}/chunks/{c["idx"]}.json', c)
                    except Exception as e:
                        print(f'failed to write chunk file for schedule_broadcast {job_id} idx {c["idx"]}: {e}')
                job = {
                    'id': job_id,
                    'owner': user_id,
                    'type': 'schedule_broadcast',
                    'key': key,
                    'signature': sig,
                    'chunks_count': len(chunks),
                    'chunk_size': chunk_size,
                    'total': total,
                    'sent': [],
                    'failed': [],
                    'status': 'running',
                    'started_at': _now_ts()
                }
                try:
                    create_job(job)
                except Exception as e:
                    print(f'create_schedule_broadcast_job failed: {e}')

                try:
                    existing_after = find_running_job_by_signature(sig)
                except Exception as e:
                    print(f'find_running_job_by_signature (post-create) failed for schedule_broadcast: {e}')
                    existing_after = None
                if existing_after and existing_after != job_id:
                    job['status'] = 'cancelled'
                    job['cancelled_due_to_duplicate'] = existing_after
                    try:
                        update_job(job_id, job)
                    except Exception:
                        pass
                    print(f'schedule_broadcast job {job_id} cancelled due to existing job {existing_after}; aborting')
                else:
                    try:
                        chunks_count = job.get('chunks_count', 0)
                        if chunks_count == 0:
                            send_message(user_id, f'Пачки рассылки {job_id}: пусто')
                        else:
                            kb = {'inline_keyboard': []}
                            for i in range(chunks_count):
                                cobj = s3_get_json(f'jobs/{job_id}/chunks/{i}.json') or {}
                                cnt = cobj.get('count', '?')
                                cb = _make_callback(f'bcast_chunk:{job_id}:{i}')
                                kb['inline_keyboard'].append([{'text': f'Пачка {i+1} ({cnt})', 'callback_data': cb}])
                            # add clear button
                            clear_cb = _make_callback(f'bcast_clear:{job_id}')
                            kb['inline_keyboard'].append([{'text': 'Очистить', 'callback_data': clear_cb}])
                            send_message(user_id, f'Пачки рассылки {job_id}:', reply_markup=kb)
                    except Exception as e:
                        print(f'failed to send chunks keyboard for schedule_broadcast: {e}')
                    try:
                        update_job(job_id, job)
                    except Exception as e:
                        print(f'update_job failed after creating schedule chunks: {e}')
    except Exception as e:
        print(f'create schedule broadcast failed: {e}')


def handle_photo_message(update: Dict[str, Any]):
    """Owner-only: send photo to all known users by using incoming photo file_id and caption starting with /m"""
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
        send_message(user_id, 'Фото не найдено.')
        return
    # take largest photo
    photo_obj = photos[-1]
    photo_id = photo_obj.get('file_id')
    parts = caption.split(maxsplit=1)
    msg_body = ''
    if len(parts) > 1:
        msg_body = parts[1].strip().strip('"')
    users = load_users()
    if not users:
        send_message(user_id, 'Нет известных пользователей для рассылки')
        return

    # prepare job with flat tasks for photos
    job_id = str(uuid.uuid4())
    recipients = [int(k) for k in users.keys() if k and int(k) != OWNER_ID]
    tasks = []
    for uid in recipients:
        tid = str(uuid.uuid4())
        tasks.append({'id': tid, 'uid': uid, 'kind': 'photo', 'photo_id': photo_id, 'caption': msg_body})
    total = len(tasks)

    sig = _job_signature('m', user_id, f'photo:{photo_id}:{msg_body}')
    try:
        existing = find_running_job_by_signature(sig)
    except Exception as e:
        print(f'find_running_job_by_signature failed: {e}')
        existing = None
    if existing:
        print(f'find_running_job_by_signature returned existing job {existing}; ignoring duplicate /m photo request')
        return

    job = {
        'id': job_id,
        'owner': user_id,
        'type': 'm',
        'msg': msg_body,
        'signature': sig,
        'total': total,
        'tasks': tasks,
        'remaining': [t['id'] for t in tasks],
        'sent': [],
        'failed': [],
        'status': 'running',
        'started_at': _now_ts()
    }
    try:
        create_job(job)
    except Exception as e:
        print(f'create_job failed: {e}')

    # ensure owner gets ack
    try:
        send_message(user_id, f'Принял задачу рассылки {job_id}. Начинаю...')
    except Exception:
        pass

    # replace immediate batch processing with chunked flow: split tasks into chunks and show keyboard
    chunk_size = get_chunk_size()
    chunks = []
    for i in range(0, len(tasks), chunk_size):
        chunk_tasks = tasks[i:i+chunk_size]
        chunk_meta = {'idx': len(chunks), 'tasks': chunk_tasks, 'count': len(chunk_tasks), 'created_at': _now_ts()}
        chunks.append(chunk_meta)
    for c in chunks:
        try:
            s3_put_json(f'jobs/{job_id}/chunks/{c["idx"]}.json', c)
        except Exception as e:
            print(f'failed to write chunk file for photo {job_id} idx {c["idx"]}: {e}')

    job = {
        'id': job_id,
        'owner': user_id,
        'type': 'm_photo',
        'msg': msg_body,
        'photo_id': photo_id,
        'signature': sig,
        'chunk_size': chunk_size,
        'chunks_count': len(chunks),
        'total': len(tasks),
        'sent': [],
        'failed': [],
        'status': 'running',
        'started_at': _now_ts()
    }
    try:
        create_job(job)
    except Exception as e:
        print(f'create_photo_job failed: {e}')

    # ack and summary
    try:
        send_message(user_id, f'Принял задачу рассылки {job_id}. Пачек: {len(chunks)}. Всего задач: {len(tasks)}')
    except Exception:
        pass

    # send keyboard with chunks and clear button
    try:
        kb = {'inline_keyboard': []}
        for i in range(len(chunks)):
            cobj = s3_get_json(f'jobs/{job_id}/chunks/{i}.json') or {}
            cnt = cobj.get('count', '?')
            cb = _make_callback(f'bcast_chunk:{job_id}:{i}')
            kb['inline_keyboard'].append([{'text': f'Пачка {i+1} ({cnt})', 'callback_data': cb}])
        clear_cb = _make_callback(f'bcast_clear:{job_id}')
        kb['inline_keyboard'].append([{'text': 'Очистить', 'callback_data': clear_cb}])
        send_message(user_id, f'Пачки рассылки {job_id}:', reply_markup=kb)
    except Exception as e:
        print(f'failed to send chunks keyboard for photo: {e}')

    try:
        update_job(job_id, job)
    except Exception as e:
        print(f'update_job failed after creating photo chunks: {e}')

    return

    batch = remaining[:per_invocation]
    batch_key = f'jobs/{job_id}/batches/auto_photo.json'
    batch_meta = {'started_at': _now_ts(), 'tasks': [str(u) for u in batch], 'sent': [], 'failed': []}
    try:
        s3_put_json(batch_key, batch_meta)
    except Exception as e:
        print(f'failed to write batch marker: {e}')

    batch_sent = []
    batch_failed = []
    for tid in batch:
        try:
            # find task
            task = None
            for t in job.get('tasks', []):
                if t.get('id') == tid:
                    task = t
                    break
            if not task:
                continue
            uid = task.get('uid')
            # skip if already sent
            if is_task_sent(job_id, tid):
                job.setdefault('sent', []).append(tid)
                continue
            try:
                s3_put_json(f'jobs/{job_id}/attempts/{tid}.json', {'started_at': _now_ts()})
            except Exception:
                pass
            send_photo(uid, task.get('photo_id'), caption=task.get('caption'))
            try:
                # record as sent in chunk-level .done (or fallback)
                add_task_sent_to_chunk(job_id, tid)
                job.setdefault('sent', []).append(tid)
            except Exception as e:
                print(f'failed to write sent marker for task {tid}: {e}')
            batch_sent.append(tid)
        except Exception as e:
            print(f'mass photo send to task {tid} failed: {e}')
            batch_failed.append(tid)
            job.setdefault('failed', []).append(tid)
        try:
            time.sleep(MESSAGE_DELAY)
        except Exception:
            pass

    # update job metadata after batch
    try:
        batch_meta['sent'] = [str(u) for u in batch_sent]
        batch_meta['failed'] = [str(u) for u in batch_failed]
        batch_meta['finished_at'] = _now_ts()
        s3_put_json(batch_key, batch_meta)
        job['failed'] = job.get('failed', [])
        job['remaining'] = [str(u) for u in job.get('remaining', []) if str(u) not in job.get('sent', []) and str(u) not in job.get('failed', [])]
        update_job(job_id, job)
    except Exception as e:
        print(f'job update failed: {e}')

    # if there are still remaining tasks, do not wait for Telegram retry — update job and notify owner
    if job.get('remaining'):
        print(f'Partial photo send for job {job_id}, remaining: {len(job.get("remaining"))}; not waiting for Telegram retry')
        try:
            update_job(job_id, job)
        except Exception as e:
            print(f'failed to update job after partial photo send: {e}')
        try:
            send_message(user_id, f'Часть рассылки {job_id} отправлена. Отправлено: {len(job.get("sent", []))}. Осталось: {len(job.get("remaining"))}. Обработка остальных задач доступна через интерфейс (кнопки).')
        except Exception:
            pass
        return

    # finalize
    job['status'] = 'done'
    job['finished_at'] = _now_ts()
    try:
        update_job(job_id, job)
    except Exception:
        pass
    send_message(user_id, f'Рассылка завершена. Отправлено: {len(job.get("sent", []))}/{total}. Ошибки: {len(job.get("failed", []))}')


# --- job / dedup helpers ---

def _now_ts():
    return (datetime.datetime.utcnow() + datetime.timedelta(hours=3)).strftime('%d.%m.%Y %H:%M:%S')


def _local_write_json(relpath, obj):
    path = os.path.join(DATA_DIR, relpath)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False)


def _local_read_json(relpath):
    path = os.path.join(DATA_DIR, relpath)
    if not os.path.exists(path):
        return None
    with open(path, 'r', encoding='utf-8') as f:
        return json.load(f)


def s3_put_json(key, obj):
    if S3_ENABLED:
        upload_json(BUCKET, key, obj)
    else:
        _local_write_json(key, obj)


def s3_get_json(key):
    if S3_ENABLED:
        return download_json(BUCKET, key)
    else:
        return _local_read_json(key)


# --- helpers for Plan B (chunk-based done files) ---

def _find_task_chunk_index(job_id: str, tid: str) -> Optional[int]:
    """Find chunk index containing task tid. Returns None if not found."""
    job = s3_get_json(f'jobs/{job_id}.json') or {}
    chunks_count = job.get('chunks_count', 0)
    for i in range(chunks_count):
        c = s3_get_json(_chunk_key(job_id, i)) or {}
        for t in c.get('tasks', []):
            if t.get('id') == tid:
                return i
    return None


def is_task_sent(job_id: str, tid: str) -> bool:
    """Return True if task was recorded as sent in any chunk .done file."""
    job = s3_get_json(f'jobs/{job_id}.json') or {}
    chunks_count = job.get('chunks_count', 0)
    for i in range(chunks_count):
        d = s3_get_json(_chunk_done_key(job_id, i))
        if d and tid in d.get('sent', []):
            return True
    return False


def add_task_sent_to_chunk(job_id: str, tid: str, reason: str = None) -> bool:
    """Add tid to chunk .done record. If chunk not found, fall back to per-task marker for compatibility."""
    idx = _find_task_chunk_index(job_id, tid)
    if idx is None:
        try:
            # fallback legacy marker
            s3_put_json(f'jobs/{job_id}/task_sent/{tid}.json', {'ts': _now_ts(), 'note': 'fallback'})
            return True
        except Exception:
            return False
    key = _chunk_done_key(job_id, idx)
    d = s3_get_json(key) or {'ts': None, 'sent': [], 'failed': []}
    sent = d.get('sent', [])
    failed = d.get('failed', [])
    if reason:
        if not any(x.get('id') == tid for x in failed):
            failed.append({'id': tid, 'reason': reason})
    else:
        if tid not in sent:
            sent.append(tid)
    d['sent'] = sent
    d['failed'] = failed
    d['ts'] = _now_ts()
    try:
        s3_put_json(key, d)
        return True
    except Exception:
        return False


def create_job(job_obj):
    job_id = job_obj['id']
    s3_put_json(f'jobs/{job_id}.json', job_obj)


def update_job(job_id, job_obj):
    s3_put_json(f'jobs/{job_id}.json', job_obj)


def _job_signature(kind: str, owner: int, payload: str) -> str:
    import hashlib
    s = f"{kind}:{owner}:{payload}"
    return hashlib.sha256(s.encode('utf-8')).hexdigest()


def find_running_job_by_signature(signature: str):
    # scan jobs and return job id if running job with same signature exists
    if S3_ENABLED:
        try:
            keys = list_keys(BUCKET, prefix='jobs/')
            for k in keys:
                # only top-level job files
                parts = k.split('/')
                if len(parts) == 2 and parts[1].endswith('.json'):
                    job = s3_get_json(k)
                    if job and job.get('signature') == signature and job.get('status') == 'running':
                        return job.get('id')
        except Exception as e:
            print(f'find_running_job_by_signature s3 failed: {e}')
            return None
    else:
        jobs_dir = os.path.join(DATA_DIR, 'jobs')
        if not os.path.exists(jobs_dir):
            return None
        for fn in os.listdir(jobs_dir):
            if fn.endswith('.json'):
                job = _local_read_json(f'jobs/{fn}')
                if job and job.get('signature') == signature and job.get('status') == 'running':
                    return job.get('id')
    return None


def write_sent_markers(job_id, uids):
    now = _now_ts()
    for uid in uids:
        try:
            s3_put_json(f'jobs/{job_id}/sent/{uid}.json', {'ts': now})
        except Exception as e:
            print(f'write_sent_marker failed for {uid}: {e}')


def check_update_handled(update_id):
    return s3_get_json(f'updates/{update_id}.json') is not None


def mark_update_handled(update_id):
    s3_put_json(f'updates/{update_id}.json', {'ts': _now_ts()})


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


def _get_pair_time_text(parsed: Dict[str,Any], group_name: str, pair_num: Optional[int]) -> Optional[str]:
    if not pair_num:
        return None
    tag = (parsed or {}).get('bell_tag', 'wd')
    tag = tag if tag in BELL_SCHEDULES else 'wd'
    schedule = BELL_SCHEDULES.get(tag, {})
    p = schedule.get('pairs', {}).get(pair_num)
    if not p:
        return None
    if isinstance(p, tuple):
        if p[1]:
            return f"{p[0]}, {p[1]}"
        return p[0]
    # dict
    parts = []
    if p.get('common'):
        parts.append(p['common'])
    byc = p.get('by_course') or {}
    course_num = _course_num_from_group_name(group_name)
    if course_num and byc.get(course_num):
        parts.append(byc.get(course_num))
    elif byc:
        parts.extend([f"{v} (для {k} курса)" for k, v in sorted(byc.items())])
    return ' / '.join(parts) if parts else None


def _get_lunch_text(parsed: Dict[str,Any], group_name: str) -> Optional[str]:
    tag = (parsed or {}).get('bell_tag', 'wd')
    tag = tag if tag in BELL_SCHEDULES else 'wd'
    lunch_map = BELL_SCHEDULES.get(tag, {}).get('lunch', {})
    course_num = _course_num_from_group_name(group_name)
    if course_num and lunch_map:
        return lunch_map.get(course_num)
    return None


def format_row(row, parsed: Dict[str,Any]=None, group_name: str=None):
    if isinstance(row, dict):
        p = row.get('pair')
        # include time derived from bell schedules
        time_txt = _get_pair_time_text(parsed, group_name, p) if parsed and group_name else None
        room = row.get('room') or ''
        subject = row.get('subject') or ''
        teacher = row.get('teacher') or ''
        parts = []
        if p:
            parts.append(f'{p}.')
        if time_txt:
            parts.append(time_txt)
        # time placed before room
        if room:
            parts.append(f'[{room}]')
        if subject:
            parts.append(f'- {subject}')
        if teacher:
            parts.append(f'({teacher})')
        return ' '.join(parts).strip()
    return str(row)


def handle_text_message(update: Dict[str, Any]):

    message = update.get('message')
    if not message:
        return
    text = message.get('text', '').strip()
    chat_id = message['chat']['id']
    user_id = message['from']['id']

    if text.startswith('/start'):
        courses = get_courses_from_schedules()
        if not courses:
            send_message(chat_id, 'Расписаний нет. Попросите владельца загрузить файл.')
            return
        # build courses keyboard and prepend compact favorites rows (if any) so both appear in single message
        kb = build_courses_keyboard(courses)
        fav_kb = build_favorites_compact_for_user(user_id)
        if fav_kb:
            # prepend favorite rows before course rows
            try:
                kb['inline_keyboard'] = fav_kb['inline_keyboard'] + kb.get('inline_keyboard', [])
            except Exception:
                pass
        send_message(chat_id, 'Здравствуйте! Этот бот предназначен для просмотра расписания занятий или же подписку на оповещение о новом расписании. Выберите курс ниже:', reply_markup=kb)
        return

    if text.startswith('/favorites'):
        favs = list_favorites(user_id)
        if not favs:
            send_message(chat_id, 'Избранное пусто')
            return
        kb = build_favorites_keyboard_for_user(user_id)
        send_message(chat_id, 'Избранное:', reply_markup=kb)
        return
    if text.startswith('/list'):
        groups = get_available_groups()
        if not groups:
            send_message(chat_id, 'Расписаний нет. Попросите владельца загрузить файл.')
            return
        send_message(chat_id, 'Доступные группы:\n' + '\n'.join(groups))
        return
    if text.startswith('/subscribe'):
        parts = text.split(maxsplit=1)
        if len(parts) == 1:
            send_message(chat_id, 'Использование: /subscribe <группа>')
            return
        group_q = parts[1]
        key, name, rows = find_group_in_schedules(group_q)
        if not name:
            send_message(chat_id, 'Группа не найдена. Отправим оригинал файла и сообщение.')
            # отправить оригинал (локаль -> S3-фоллбек)
            path = get_latest_original_path()
            if path:
                send_document(chat_id, path, caption='Оригинальный файл')
            send_message(chat_id, 'Расписания вашей группы нету')
            return
        subscribe(user_id, name)
        send_message(chat_id, f'Подписка добавлена на {name}')
        return
    if text.startswith('/unsubscribe'):
        parts = text.split(maxsplit=1)
        if len(parts) == 1:
            send_message(chat_id, 'Использование: /unsubscribe <группа>')
            return
        group_q = parts[1]
        key, name, rows = find_group_in_schedules(group_q)
        if not name:
            send_message(chat_id, 'Группа не найдена.')
            return
        unsubscribe(user_id, name)
        send_message(chat_id, f'Отписан от {name}')
        return
    if text.startswith('/get'):
        parts = text.split(maxsplit=1)
        if len(parts) == 1:
            send_message(chat_id, 'Использование: /get <группа>')
            return
        group_q = parts[1]
        key, name, rows = find_group_in_schedules(group_q)
        if not name:
            send_message(chat_id, 'Расписания вашей группы нету')
            path = get_latest_original_path()
            if path:
                send_document(chat_id, path, caption='Оригинальный файл')
            return
        short_name = name.split(' (')[0]
        schedules = load_schedules()
        parsed = schedules.get(key, {})
        bell = build_bell_summary(parsed, name)
        text_out = f'Расписание {short_name} ({key}):\n' + bell + '\n' + '\n'.join(format_row(r) for r in rows if r)
        send_message(chat_id, text_out)
        return

    if text.startswith('/rep'):
        parts = text.split(maxsplit=1)
        if len(parts) == 1 or not parts[1].strip():
            send_message(chat_id, 'Использование: /rep "ваше сообщение" — отправит репорт владельцу бота')
            return
        if OWNER_ID == 0:
            send_message(chat_id, 'Невозможно отправить репорт — не задан OWNER_ID у бота.')
            return
        report_text = parts[1].strip().strip('"')
        from_user = message.get('from', {})
        sender_id = from_user.get('id')
        username = from_user.get('username') or (from_user.get('first_name') or '')
        ts = (datetime.datetime.utcnow() + datetime.timedelta(hours=3)).strftime('%d.%m.%Y %H:%M:%S')
        report_msg = f'Новый репорт от {username} (id={sender_id})\nВремя: {ts} (UTC+3)\nТекст: {report_text}'
        try:
            send_message(OWNER_ID, report_msg)
            send_message(chat_id, 'Спасибо — ваш репорт отправлен владельцу.')
        except Exception as e:
            print(f'report send failed: {e}')
            send_message(chat_id, 'Не удалось отправить репорт — попробуйте позже.')
        return

    if text.startswith('/m'):
        # owner-only: create job, ack and send in batches with S3 markers
        if user_id != OWNER_ID:
            send_message(chat_id, 'Только владелец может использовать эту команду')
            return
        parts = text.split(maxsplit=1)
        if len(parts) == 1 or not parts[1].strip():
            send_message(chat_id, 'Использование: /m "ваше сообщение"')
            return
        msg_body = parts[1].strip().strip('"')
        # compute signature and check for running job first to avoid race with retries
        sig = _job_signature('m', user_id, msg_body)
        try:
            existing = find_running_job_by_signature(sig)
        except Exception as e:
            print(f'find_running_job_by_signature failed: {e}')
            existing = None
        if existing:
            # running job exists — return silently
            print(f'find_running_job_by_signature returned existing job {existing}; ignoring duplicate /m request')
            return

        # dedup by update_id (avoid reprocessing retries)
        update_id = update.get('update_id')
        if update_id:
            try:
                if check_update_handled(update_id):
                    # duplicate update — return silently
                    print(f'update {update_id} already handled; ignoring duplicate')
                    return
            except Exception:
                # if check failed, be conservative: abort
                send_message(user_id, 'Временно не могу проверить дубликаты — попробуйте позже')
                return

        # re-check signature after marking update to reduce race where another worker started in the meantime
        try:
            existing_after = find_running_job_by_signature(sig)
        except Exception as e:
            print(f'find_running_job_by_signature (post-mark) failed: {e}')
            existing_after = None
        if existing_after:
            print(f'find_running_job_by_signature returned existing job {existing_after} after marking update; aborting /m')
            return

        users = load_users()
        if not users:
            send_message(user_id, 'Нет известных пользователей для рассылки')
            return
        # prepare job
        job_id = str(uuid.uuid4())
        recipients = [int(k) for k in users.keys() if k and int(k) != OWNER_ID]
        total = len(recipients)
        # signature to avoid duplicate concurrent jobs
        sig = _job_signature('m', user_id, msg_body)
        existing = None
        try:
            existing = find_running_job_by_signature(sig)
        except Exception as e:
            print(f'find_running_job_by_signature failed: {e}')
        if existing:
            # found running job — return silently to avoid interrupting it
            print(f'find_running_job_by_signature returned existing job {existing}; ignoring duplicate request')
            return

        # create flat tasks (one message per recipient) and split into chunks
        tasks = []
        for uid in recipients:
            tid = str(uuid.uuid4())
            tasks.append({'id': tid, 'uid': uid, 'kind': 'message', 'body': msg_body})
        total = len(tasks)

        # split tasks into chunk files (dynamic CHUNK_SIZE)
        chunk_size = get_chunk_size()
        chunks = []
        for i in range(0, len(tasks), chunk_size):
            chunk_tasks = tasks[i:i+chunk_size]
            chunk_meta = {'idx': len(chunks), 'tasks': chunk_tasks, 'count': len(chunk_tasks), 'created_at': _now_ts()}
            chunks.append(chunk_meta)
        for c in chunks:
            try:
                s3_put_json(f'jobs/{job_id}/chunks/{c["idx"]}.json', c)
            except Exception as e:
                print(f'failed to write chunk file for m {job_id} idx {c["idx"]}: {e}')

        job = {
            'id': job_id,
            'owner': user_id,
            'type': 'm',
            'msg': msg_body,
            'signature': sig,
            'chunks_count': len(chunks),
            'chunk_size': chunk_size,
            'total': total,
            'sent': [],
            'failed': [],
            'status': 'running',
            'started_at': _now_ts()
        }
        try:
            create_job(job)
        except Exception as e:
            print(f'create_job failed: {e}')

        # ensure owner gets ack
        try:
            send_message(user_id, f'Принял задачу рассылки {job_id}. Пачек: {len(chunks)}. Всего задач: {total}')
        except Exception:
            pass

        # send keyboard with chunks and clear button
        try:
            kb = {'inline_keyboard': []}
            for i in range(len(chunks)):
                cobj = s3_get_json(f'jobs/{job_id}/chunks/{i}.json') or {}
                cnt = cobj.get('count', '?')
                cb = _make_callback(f'bcast_chunk:{job_id}:{i}')
                kb['inline_keyboard'].append([{'text': f'Пачка {i+1} ({cnt})', 'callback_data': cb}])
            clear_cb = _make_callback(f'bcast_clear:{job_id}')
            kb['inline_keyboard'].append([{'text': 'Очистить', 'callback_data': clear_cb}])
            send_message(user_id, f'Пачки рассылки {job_id}:', reply_markup=kb)
        except Exception as e:
            print(f'failed to send chunks keyboard for m: {e}')

        try:
            update_job(job_id, job)
        except Exception as e:
            print(f'update_job failed after creating chunks for m: {e}')

        return


    if text.startswith('/broadcast'):
        # only owner
        if user_id != OWNER_ID:
            send_message(chat_id, 'Только владелец может запускать рассылку')
            return
        # собрать подписки и отправить
        subs = load_subscriptions()
        schedules = load_schedules()
        if not schedules:
            send_message(chat_id, 'Нет расписаний для рассылки')
            return
        key = sorted(schedules.keys(), key=_key_to_dt, reverse=True)[0]
        parsed = schedules.get(key, {})
        # build recipients list (only numeric uids)
        recipients = []
        subs_snapshot = {}
        for uid_str, user_groups in subs.items():
            try:
                uid = int(uid_str)
            except Exception:
                continue
            recipients.append(uid)
            subs_snapshot[str(uid)] = user_groups
        if not recipients:
            send_message(chat_id, 'Нет подписчиков для рассылки')
            return

        job_id = str(uuid.uuid4())
        total = len(recipients)
        # signature to avoid duplicate concurrent broadcast jobs
        sig = _job_signature('broadcast', user_id, key)
        existing = None
        try:
            existing = find_running_job_by_signature(sig)
        except Exception as e:
            print(f'find_running_job_by_signature failed for broadcast: {e}')
        if existing:
            # found running broadcast job — return silently
            print(f'find_running_job_by_signature returned existing broadcast job {existing}; ignoring duplicate request')
            return

        # expand tasks: one task per user-group combination (each message is a task)
        tasks = []
        for uid in recipients:
            user_groups = subs_snapshot.get(str(uid), [])
            for g in user_groups:
                tid = str(uuid.uuid4())
                tasks.append({'id': tid, 'uid': uid, 'kind': 'group', 'group': g, 'date': key})
        # include chat (group) subscriptions
        try:
            chat_subs = load_chat_subscriptions() or {}
            for chat_id_str, groups in chat_subs.items():
                try:
                    chat_id = int(chat_id_str)
                except Exception:
                    continue
                for g in groups:
                    # g stored as 'Group (Course)' — match exact
                    if g in parsed.get('groups', {}):
                        tid = str(uuid.uuid4())
                        tasks.append({'id': tid, 'uid': chat_id, 'kind': 'group', 'group': g, 'date': key})
        except Exception as e:
            print(f'failed to include chat subscriptions in schedule broadcast: {e}')
        total = len(tasks)
        # split tasks into chunk files (dynamic CHUNK_SIZE)
        chunk_size = get_chunk_size()
        chunks = []
        for i in range(0, len(tasks), chunk_size):
            chunk_tasks = tasks[i:i+chunk_size]
            chunk_meta = {'idx': len(chunks), 'tasks': chunk_tasks, 'count': len(chunk_tasks), 'created_at': _now_ts()}
            chunks.append(chunk_meta)

        # store chunk files
        for c in chunks:
            try:
                s3_put_json(f'jobs/{job_id}/chunks/{c["idx"]}.json', c)
            except Exception as e:
                print(f'failed to write chunk file for broadcast {job_id} idx {c["idx"]}: {e}')

        total = len(tasks)
        job = {
            'id': job_id,
            'owner': user_id,
            'type': 'broadcast',
            'key': key,
            'signature': sig,
            'chunks_count': len(chunks),
            'chunk_size': chunk_size,
            'total': total,
            'sent': [],
            'failed': [],
            'status': 'running',
            'started_at': _now_ts()
        }
        try:
            create_job(job)
        except Exception as e:
            print(f'create_broadcast_job failed: {e}')

        # re-check signature after job creation to avoid race where another process started an equivalent job
        try:
            existing_after = find_running_job_by_signature(sig)
        except Exception as e:
            print(f'find_running_job_by_signature (post-create) failed for broadcast: {e}')
            existing_after = None
        if existing_after and existing_after != job_id:
            job['status'] = 'cancelled'
            job['cancelled_due_to_duplicate'] = existing_after
            try:
                update_job(job_id, job)
            except Exception:
                pass
            print(f'broadcast job {job_id} cancelled due to existing broadcast job {existing_after}; aborting')
            return

        # send owner a keyboard to choose chunk if more than 1 chunk exists
        try:
            chunks_count = job.get('chunks_count', 0)
            if chunks_count == 0:
                send_message(user_id, f'Пачки рассылки {job_id}: пусто')
            else:
                kb = {'inline_keyboard': []}
                for i in range(chunks_count):
                    # label includes chunk index and count
                    cobj = s3_get_json(f'jobs/{job_id}/chunks/{i}.json') or {}
                    cnt = cobj.get('count', '?')
                    cb = _make_callback(f'bcast_chunk:{job_id}:{i}')
                    kb['inline_keyboard'].append([{'text': f'Пачка {i+1} ({cnt})', 'callback_data': cb}])
                # add clear button
                clear_cb = _make_callback(f'bcast_clear:{job_id}')
                kb['inline_keyboard'].append([{'text': 'Очистить', 'callback_data': clear_cb}])
                send_message(user_id, f'Пачки рассылки {job_id}:', reply_markup=kb)
        except Exception as e:
            print(f'failed to send chunks keyboard: {e}')

        # final: save job metadata
        try:
            update_job(job_id, job)
        except Exception as e:
            print(f'update_job failed after creating chunks: {e}')

        return

        batch = remaining[:per_invocation]
        batch_key = f'jobs/{job_id}/batches/auto_broadcast.json'
        batch_meta = {'started_at': _now_ts(), 'tasks': [str(u) for u in batch], 'sent': [], 'failed': []}
        try:
            s3_put_json(batch_key, batch_meta)
        except Exception as e:
            print(f'failed to write batch marker: {e}')

        batch_sent = []
        batch_failed = []
        # cache generated images per group across batch
        generated_images = {}
        pillow_missing = False
        parsed = schedules.get(key, {})

        for tid in batch:
            try:
                # find task
                task = None
                for t in job.get('tasks', []):
                    if t.get('id') == tid:
                        task = t
                        break
                if not task:
                    continue
                uid = task.get('uid')
                # skip if already sent
                if is_task_sent(job_id, tid):
                    job.setdefault('sent', []).append(tid)
                    continue
                # write attempt marker
                try:
                    s3_put_json(f'jobs/{job_id}/attempts/{tid}.json', {'started_at': _now_ts()})
                except Exception:
                    pass
                g = task.get('group')
                groups = schedules.get(key, {}).get('groups', {})
                if g in groups:
                    rows = groups[g]
                    short_g = g.split(' (')[0]
                    img_path = generated_images.get(g)
                    if img_path is None and not pillow_missing:
                        try:
                            img_path = generate_schedule_image(parsed, g)
                            generated_images[g] = img_path
                        except ImportError:
                            pillow_missing = True
                            img_path = None
                        except Exception as e:
                            print(f'generate_schedule_image for broadcast group {g} failed: {e}')
                            img_path = None
                    if img_path:
                        try:
                            send_photo(uid, img_path)
                        except Exception as e:
                            print(f'broadcast send_photo to {uid} failed: {e}')
                            # fallback to text
                            lines = '\n'.join(format_row(r, parsed, g) for r in rows if r)
                            lunch = _get_lunch_text(parsed, g)
                            text_out = f'Расписание {short_g} ({key}):\n' + lines
                            if lunch:
                                text_out += '\n\nОбед: ' + lunch
                            send_message(uid, text_out)
                    else:
                        lines = '\n'.join(format_row(r, parsed, g) for r in rows if r)
                        lunch = _get_lunch_text(parsed, g)
                        text_out = f'Расписание {short_g} ({key}):\n' + lines
                        if lunch:
                            text_out += '\n\nОбед: ' + lunch
                        send_message(uid, text_out)
                else:
                    try:
                        send_message(uid, f'Расписания вашей группы {g} нету')
                    except Exception as e:
                        print(f'broadcast missing group message to {uid} failed: {e}')
                    # send original file
                    try:
                        path = get_latest_original_path()
                    except Exception as e:
                        print(f'get_latest_original_path failed: {e}')
                        path = None
                    if path:
                        try:
                            send_document(uid, path, caption='Оригинальный файл')
                        except Exception as e:
                            print(f'broadcast send document to {uid} failed: {e}')
                # mark task sent (record in chunk-level .done or fallback)
                try:
                    add_task_sent_to_chunk(job_id, tid)
                    job.setdefault('sent', []).append(tid)
                    batch_sent.append(tid)
                    sent_count += 1
                except Exception as e:
                    print(f'failed to write sent marker for task {tid}: {e}')
                    batch_failed.append(tid)
                    job.setdefault('failed', []).append(str(tid))
            except Exception as e:
                print(f'broadcast task {tid} failed: {e}')
                batch_failed.append(tid)
                job.setdefault('failed', []).append(str(tid))
            try:
                time.sleep(MESSAGE_DELAY)
            except Exception:
                pass

        # update batch meta and job
        try:
            batch_meta['sent'] = [str(u) for u in batch_sent]
            batch_meta['failed'] = [str(u) for u in batch_failed]
            batch_meta['finished_at'] = _now_ts()
            s3_put_json(batch_key, batch_meta)
            job['failed'] = job.get('failed', [])
            job['remaining'] = [str(u) for u in job.get('remaining', []) if str(u) not in job.get('sent', []) and str(u) not in job.get('failed', [])]
            update_job(job_id, job)
        except Exception as e:
            print(f'job update failed: {e}')

        # if there are still remaining recipients, do not wait for Telegram retry — update job and notify owner
        if job.get('remaining'):
            print(f'Partial broadcast send for job {job_id}, remaining: {len(job.get("remaining"))}; not waiting for Telegram retry')
            try:
                update_job(job_id, job)
            except Exception as e:
                print(f'failed to update broadcast job after partial send: {e}')
            try:
                send_message(chat_id, f'Часть рассылки {job_id} отправлена. Отправлено: {len(job.get("sent", []))}. Осталось: {len(job.get("remaining"))}. Используйте кнопки для обработки пачек.')
            except Exception:
                pass
            return

        job['status'] = 'done'
        job['finished_at'] = _now_ts()
        try:
            update_job(job_id, job)
        except Exception:
            pass

        send_message(chat_id, f'Broadcast завершён. Обработано: {len(job.get("sent", []))}/{total}. Ошибок: {len(job.get("failed", []))}')
        # mark update handled if present
        update_id = update.get('update_id')
        if update_id:
            try:
                mark_update_handled(update_id)
            except Exception:
                pass
        return

    # fallback
    send_message(chat_id, 'Неизвестная команда. Доступно: /list, /get <группа>, /subscribe <группа>, /unsubscribe <группа>')


# --- entry point for Yandex Cloud Function ---

def handle_callback_query(update: Dict[str, Any]):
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
        mapping = load_callback_map()
        mapped = mapping.get(token)
        if mapped:
            print(f'resolved CBTOK {token} -> {mapped}')
            data = mapped
        else:
            answer_callback_query(callback_id, text='Ошибка callback: токен не найден')
            return

    print(f'handle_callback_query: user={userid} data={data} chat_id={chat_id} message_id={message_id}')
    try:
        if data.startswith('course:'):
            course = urllib.parse.unquote_plus(data.split(':',1)[1])
            kb = build_groups_keyboard(course, page=0)
            txt = f'Группы — {course}'
            if chat_id and message_id:
                edit_message_text(chat_id, message_id, txt, reply_markup=kb)
            else:
                print(f'course callback: sending groups to user {userid} (no chat/message to edit)')
                send_message(userid, txt, reply_markup=kb)
            answer_callback_query(callback_id)
            return

        if data.startswith('current:'):
            # show date of the latest schedule
            schedules = load_schedules()
            if not schedules:
                answer_callback_query(callback_id, text='Нет загруженных расписаний')
                return
            latest_key = sorted(schedules.keys(), key=_key_to_dt, reverse=True)[0]
            # edit original message to show current schedule date and add button to go to courses
            txt = f'Последнее загруженное расписание: {latest_key}'
            kb = {'inline_keyboard': [[{'text': 'К курсам 🔙', 'callback_data': 'back:courses'}]]}
            try:
                if chat_id and message_id:
                    if message.get('photo'):
                        try:
                            delete_message(chat_id, message_id)
                        except Exception:
                            pass
                        send_message(userid, txt, reply_markup=kb)
                    else:
                        edit_message_text(chat_id, message_id, txt, reply_markup=kb)
                else:
                    send_message(userid, txt, reply_markup=kb)
            except Exception as e:
                print(f'update latest loaded schedule failed: {e}')
            answer_callback_query(callback_id, text=f'Последнее загруженное: {latest_key}')
            return

        if data == 'bells':
            # show bell schedule menu
            kb = {'inline_keyboard': [[{'text': 'Понедельник', 'callback_data': 'bell:mon'}], [{'text': 'Вт, Ср, Чт, Пт', 'callback_data': 'bell:wd'}], [{'text': 'Суббота', 'callback_data': 'bell:sat'}], [{'text': 'К курсам 🔙', 'callback_data': 'back:courses'}]]}
            txt = 'Расписание звонков:'
            try:
                if chat_id and message_id:
                    if message.get('photo'):
                        try:
                            delete_message(chat_id, message_id)
                        except Exception:
                            pass
                        send_message(userid, txt, reply_markup=kb)
                    else:
                        edit_message_text(chat_id, message_id, txt, reply_markup=kb)
                else:
                    send_message(userid, txt, reply_markup=kb)
            except Exception as e:
                print(f'bells update failed: {e}')
            answer_callback_query(callback_id)
            return

        if data.startswith('groups:'):
            parts = data.split(':')
            course = urllib.parse.unquote_plus(parts[1])
            page = int(parts[2])
            kb = build_groups_keyboard(course, page)
            txt = f'Группы — {course} (страница {page+1})'
            try:
                if chat_id and message_id:
                    if message.get('photo'):
                        try:
                            delete_message(chat_id, message_id)
                        except Exception:
                            pass
                        send_message(userid, txt, reply_markup=kb)
                    else:
                        edit_message_text(chat_id, message_id, txt, reply_markup=kb)
                else:
                    print(f'groups callback: sending page {page} to user {userid} (no chat/message to edit)')
                    send_message(userid, txt, reply_markup=kb)
            except Exception as e:
                print(f'groups update failed: {e}')
            answer_callback_query(callback_id)
            return

        if data.startswith('group:'):
            try:
                _, course_enc, group_enc = data.split(':',2)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return

        if data.startswith('select_schedule:'):
            # select a specific date for a group and show schedule
            try:
                _, date_enc, course_enc, short_enc = data.split(':',3)
                date_key = urllib.parse.unquote_plus(date_enc)
                course = urllib.parse.unquote_plus(course_enc)
                short = urllib.parse.unquote_plus(short_enc)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            full_group = f"{short} ({course})" if course else short
            schedules = load_schedules()
            if not schedules:
                answer_callback_query(callback_id, text='Нет загруженных расписаний')
                return
            parsed = schedules.get(date_key)
            if not parsed or full_group not in parsed.get('groups', {}):
                answer_callback_query(callback_id, text='Расписание для выбранной даты не найдено')
                return
            rows = parsed.get('groups', {}).get(full_group, [])
            # keyboard: only back button (no subscribe/favorite on selected schedule view)
            kb = {'inline_keyboard': [[{'text': 'К группам курса 🔙', 'callback_data': _make_callback(f'groups:{urllib.parse.quote_plus(course)}:0')}]]}
            try:
                img_path = None
                try:
                    img_path = generate_schedule_image(parsed, full_group)
                except ImportError:
                    img_path = None
                except Exception as e:
                    print(f'generate_schedule_image for {full_group} failed: {e}')
                    img_path = None

                # send schedule in a new message to the same chat where the callback was pressed (or to user)
                target_chat = chat_id if chat_id else userid
                if img_path:
                    try:
                        send_photo(target_chat, img_path, reply_markup=kb)
                    except Exception as e:
                        print(f'select_schedule: send_photo failed: {e}')
                        # fallback to text
                        try:
                            lines = '\n'.join(format_row(r, parsed, full_group) for r in rows if r)
                            lunch = _get_lunch_text(parsed, full_group)
                            text_out = f'Расписание {short} ({date_key}):\n' + lines
                            if lunch:
                                text_out += '\n\nОбед: ' + lunch
                            send_message(target_chat, text_out, reply_markup=kb)
                        except Exception as e2:
                            print(f'select_schedule: send_message fallback failed: {e2}')
                else:
                    lines = '\n'.join(format_row(r, parsed, full_group) for r in rows if r)
                    lunch = _get_lunch_text(parsed, full_group)
                    text_out = f'Расписание {short} ({date_key}):\n' + lines
                    if lunch:
                        text_out += '\n\nОбед: ' + lunch
                    try:
                        send_message(target_chat, text_out, reply_markup=kb)
                    except Exception as e:
                        print(f'select_schedule: send_message failed: {e}')
                # cleanup generated image file if any
                try:
                    if img_path:
                        os.unlink(img_path)
                except Exception:
                    pass
            except Exception as e:
                print(f'select_schedule callback failed: {e}')
            answer_callback_query(callback_id)
            return

        if data.startswith('group:'):
            try:
                _, course_enc, group_enc = data.split(':',2)
                course = urllib.parse.unquote_plus(course_enc)
                short = urllib.parse.unquote_plus(group_enc)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            full_group = f"{short} ({course})" if course else short
            schedules = load_schedules()
            if not schedules:
                answer_callback_query(callback_id, text='Нет загруженных расписаний')
                return
            # collect keys that contain this group and sort by date desc
            keys_with = [k for k,v in schedules.items() if full_group in v.get('groups', {})]
            if not keys_with:
                answer_callback_query(callback_id, text=f'В расписаниях нет группы {short}')
                return
            keys_sorted = sorted(keys_with, key=_key_to_dt, reverse=True)
            # show up to 3 latest dates as buttons
            kb = {'inline_keyboard': []}
            for k in keys_sorted[:3]:
                cb = _make_callback(f'select_schedule:{urllib.parse.quote_plus(k)}:{urllib.parse.quote_plus(course)}:{urllib.parse.quote_plus(short)}')
                kb['inline_keyboard'].append([{'text': k, 'callback_data': cb}])
            # add subscribe / favorite buttons for this group
            group_full = full_group
            subs = list_subscriptions(userid)
            is_sub = group_full in subs
            btn_sub_text = 'Отписаться' if is_sub else 'Подписаться'
            cb_sub = _make_callback(f'toggle_sub:{urllib.parse.quote_plus(group_full)}')
            favs = list_favorites(userid)
            is_fav = group_full in favs
            btn_fav_text = 'Удалить из избранного' if is_fav else 'В избранное'
            cb_fav = _make_callback(f'fav_toggle:{urllib.parse.quote_plus(group_full)}')
            kb['inline_keyboard'].append([{'text': btn_sub_text, 'callback_data': cb_sub}, {'text': btn_fav_text, 'callback_data': cb_fav}])
            # back button
            kb['inline_keyboard'].append([{'text': 'К группам курса 🔙', 'callback_data': _make_callback(f'groups:{urllib.parse.quote_plus(course)}:0')}])
            txt = f'Выберите дату расписания для {short} ({course}):'
            try:
                if chat_id and message_id:
                    if message.get('photo'):
                        try:
                            delete_message(chat_id, message_id)
                        except Exception:
                            pass
                        send_message(userid, txt, reply_markup=kb)
                    else:
                        edit_message_text(chat_id, message_id, txt, reply_markup=kb)
                else:
                    send_message(userid, txt, reply_markup=kb)
            except Exception as e:
                print(f'group callback failed: {e}')
            answer_callback_query(callback_id)
            return

        if data == 'bcast_chats':
            # show courses keyboard for chat broadcast flow
            courses = get_courses_from_schedules()
            if not courses:
                answer_callback_query(callback_id, text='Нет курсов')
                return
            kb = {'inline_keyboard': []}
            row = []
            for i, c in enumerate(courses):
                data_cb = _make_callback(f'bcast_chat_course:{urllib.parse.quote_plus(c)}')
                row.append({'text': c, 'callback_data': data_cb})
                if len(row) == 2:
                    kb['inline_keyboard'].append(row)
                    row = []
            if row:
                kb['inline_keyboard'].append(row)
            kb['inline_keyboard'].append([{'text': 'Кнопка назад', 'callback_data': 'back:courses'}])
            # send or edit
            try:
                if chat_id and message_id:
                    edit_message_text(chat_id, message_id, 'Выберите курс для рассылок в беседах:', reply_markup=kb)
                else:
                    send_message(userid, 'Выберите курс для рассылок в беседах:', reply_markup=kb)
            except Exception as e:
                print(f'bcast_chats course list failed: {e}')
            answer_callback_query(callback_id)
            return

        if data.startswith('bcast_chat_course:'):
            try:
                _, course_enc = data.split(':',1)
                course = urllib.parse.unquote_plus(course_enc)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            # show groups for this course but with chat-subscribe callbacks
            kb = {'inline_keyboard': []}
            groups = get_groups_by_course(course)
            for name in groups:
                cb = _make_callback(f'bcast_chat_group:{urllib.parse.quote_plus(course)}:{urllib.parse.quote_plus(name)}')
                kb['inline_keyboard'].append([{'text': name, 'callback_data': cb}])
            back_cb = _make_callback('bcast_chats')
            kb['inline_keyboard'].append([{'text': 'К курсам 🔙', 'callback_data': back_cb}])
            try:
                if chat_id and message_id:
                    edit_message_text(chat_id, message_id, f'Выберите группу для подписки в беседах ({course}):', reply_markup=kb)
                else:
                    send_message(userid, f'Выберите группу для подписки в беседах ({course}):', reply_markup=kb)
            except Exception as e:
                print(f'bcast_chat_course failed: {e}')
            answer_callback_query(callback_id)
            return

        if data.startswith('bcast_chat_group:'):
            try:
                _, course_enc, group_enc = data.split(':',2)
                course = urllib.parse.unquote_plus(course_enc)
                group = urllib.parse.unquote_plus(group_enc)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            # present subscribe/unsubscribe button for chat context
            cb_toggle = _make_callback(f'bcast_chat_toggle:{urllib.parse.quote_plus(course)}:{urllib.parse.quote_plus(group)}')
            kb = {'inline_keyboard': [[{'text': 'Подписаться / Отписаться для этой беседы', 'callback_data': cb_toggle}, {'text': 'К группам курса 🔙', 'callback_data': _make_callback(f'bcast_chat_course:{urllib.parse.quote_plus(course)}')}]]}
            txt = f'Подписка на рассылки для бесед — группа: {group} ({course})\nНажмите кнопку внутри беседы, чтобы подписать эту беседу.'
            try:
                if chat_id and message_id:
                    edit_message_text(chat_id, message_id, txt, reply_markup=kb)
                else:
                    send_message(userid, txt, reply_markup=kb)
            except Exception as e:
                print(f'bcast_chat_group failed: {e}')
            answer_callback_query(callback_id)
            return

        if data.startswith('bcast_chat_toggle:'):
            try:
                _, course_enc, group_enc = data.split(':',2)
                course = urllib.parse.unquote_plus(course_enc)
                group = urllib.parse.unquote_plus(group_enc)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            # must be pressed in a group chat
            msg_chat = message.get('chat', {})
            msg_chat_id = msg_chat.get('id')
            if not msg_chat_id or msg_chat.get('type') not in ('group', 'supergroup'):
                answer_callback_query(callback_id, text='Нажмите эту кнопку внутри беседы, которую хотите подписать/отписать')
                return
            try:
                now_subscribed = toggle_chat_subscription(msg_chat_id, f"{group} ({course})")
                text = 'Беседа подписана на рассылки данной группы' if now_subscribed else 'Подписка беседы отменена'
                answer_callback_query(callback_id, text=text)
            except Exception as e:
                print(f'bcast_chat_toggle failed: {e}')
                answer_callback_query(callback_id, text='Ошибка при сохранении подписки')
            return

        # 'img:' callback removed — image is generated and sent immediately when a schedule is selected

        if data.startswith('back:courses'):
            courses = get_courses_from_schedules()
            kb = build_courses_keyboard(courses)
            # prepend user's favorites (compact, no delete buttons) to courses keyboard if present
            try:
                fav_kb = build_favorites_compact_for_user(userid)
                if fav_kb:
                    kb['inline_keyboard'] = fav_kb['inline_keyboard'] + kb.get('inline_keyboard', [])
            except Exception:
                pass
            txt = 'Выберите курс:'
            try:
                if chat_id and message_id:
                    # if current message is a photo, delete it and send a fresh text message
                    if message.get('photo'):
                        try:
                            delete_message(chat_id, message_id)
                        except Exception:
                            pass
                        send_message(userid, txt, reply_markup=kb)
                    else:
                        edit_message_text(chat_id, message_id, txt, reply_markup=kb)
                else:
                    # fallback: send as new message to user
                    send_message(userid, txt, reply_markup=kb)
            except Exception as e:
                print(f'back:courses update failed: {e}')
            answer_callback_query(callback_id)
            return

        if data.startswith('group_show:'):
            # generate and send image for selected schedule
            try:
                _, course_enc, group_enc, date_enc = data.split(':',3)
                course = urllib.parse.unquote_plus(course_enc)
                group = urllib.parse.unquote_plus(group_enc)
                date_key = urllib.parse.unquote_plus(date_enc)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            schedules = load_schedules()
            sched = schedules.get(date_key)
            if not sched:
                answer_callback_query(callback_id, text='Расписание не найдено')
                return
            # find group full name
            groups = sched.get('groups', {})
            found_name = None
            for gname in groups.keys():
                short = gname.split(' (')[0]
                if short == group or gname == f"{group} ({course})":
                    found_name = gname
                    break

        if data.startswith('bcast_clear:'):
            # owner pressed clear button — remove chunks and cancel job
            try:
                _, jobid = data.split(':',1)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            if userid != OWNER_ID:
                answer_callback_query(callback_id, text='Только владелец может очищать эту рассылку')
                return
            job = s3_get_json(f'jobs/{jobid}.json') or {}
            if not job:
                answer_callback_query(callback_id, text='Job не найден')
                return
            chunks_count = job.get('chunks_count', 0)
            deleted = 0
            failed = 0
            for i in range(chunks_count):
                try:
                    _delete_chunk_file(jobid, i)
                    _delete_lock_file(jobid, i)
                    # delete done marker if present
                    try:
                        if S3_ENABLED:
                            from s3 import delete_key
                            delete_key(BUCKET, _chunk_done_key(jobid, i))
                        else:
                            path = os.path.join(DATA_DIR, _chunk_done_key(jobid, i))
                            if os.path.exists(path):
                                os.remove(path)
                    except Exception:
                        pass
                    deleted += 1
                except Exception as e:
                    print(f'failed to delete chunk {i} for job {jobid}: {e}')
                    failed += 1
            job['status'] = 'cancelled'
            job['cancelled_by'] = userid
            job['cancelled_at'] = _now_ts()
            try:
                update_job(jobid, job)
            except Exception as e:
                print(f'failed to update job {jobid} after clear: {e}')
            answer_callback_query(callback_id, text=f'Удалено {deleted} чанков, ошибок: {failed}')
            send_message(userid, f'Рассылка {jobid} очищена. Можно снова использовать /broadcast')
            return

        if data.startswith('bcast_chunk:'):
            # owner pressed chunk button
            try:
                _, jobid, idx_s = data.split(':',2)
                idx = int(idx_s)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            # only owner
            if userid != OWNER_ID:
                answer_callback_query(callback_id, text='Только владелец может запускать эту рассылку')
                return
            # attempt to acquire lock and process chunk
            try:
                answer_callback_query(callback_id, text='Запускаю пачку...')
                process_broadcast_chunk(jobid, idx, userid)
            except Exception as e:
                print(f'chunk processing failed: {e}')
                answer_callback_query(callback_id, text=f'Ошибка при обработке: {e}')
            return
            if not found_name:
                answer_callback_query(callback_id, text='Группа не найдена в выбранном расписании')
                return

            # prepare buttons (subscription / favorite / back)
            enc = urllib.parse.quote_plus(found_name)
            subs = list_subscriptions(userid)
            is_sub = found_name in subs
            btn_text = 'Отписаться' if is_sub else 'Подписаться'
            cb_toggle = _make_callback(f'toggle_sub:{enc}')
            favs = list_favorites(userid)
            is_fav = found_name in favs
            btn_fav_text = 'Удалить из избранного' if is_fav else 'В избранное'
            cb_fav = _make_callback(f'fav_toggle:{enc}')
            back_cb = f'groups:{urllib.parse.quote_plus(course)}:0'
            kb = {'inline_keyboard': [[{'text': btn_text, 'callback_data': cb_toggle}, {'text': btn_fav_text, 'callback_data': cb_fav}], [{'text': 'К группам курса 🔙', 'callback_data': back_cb}]]}

            # try generating image and send it; fallback to text if generation or sending fails
            rows = groups[found_name]
            short_name = found_name.split(' (')[0]
            try:
                path = generate_schedule_image(sched, found_name)
                try:
                    send_photo(userid, path, caption='', reply_markup=kb)
                    answer_callback_query(callback_id, text='Отправил расписание')
                except Exception as e:
                    print(f'group_show: send_photo failed: {e}')
                    # fallback to text
                    lines = '\n'.join(format_row(r, sched, found_name) for r in rows if r)
                    lunch = _get_lunch_text(sched, found_name)
                    text_out = f'Расписание {short_name} ({date_key}):\n' + lines
                    if lunch:
                        text_out += '\n\nОбед: ' + lunch
                    try:
                        send_message(userid, text_out, reply_markup=kb)
                        answer_callback_query(callback_id, text='Отправил расписание (в текстовом виде)')
                    except Exception as e2:
                        print(f'group_show: send_message fallback failed: {e2}')
                        try:
                            answer_callback_query(callback_id, text='Ошибка при отправке расписания')
                        except Exception:
                            pass
                finally:
                    try:
                        os.unlink(path)
                    except Exception:
                        pass
            except ImportError:
                # Pillow not available — send text instead
                lines = '\n'.join(format_row(r, sched, found_name) for r in rows if r)
                lunch = _get_lunch_text(sched, found_name)
                text_out = f'Расписание {short_name} ({date_key}):\n' + lines
                if lunch:
                    text_out += '\n\nОбед: ' + lunch
                try:
                    send_message(userid, text_out, reply_markup=kb)
                    answer_callback_query(callback_id, text='Генерация изображений недоступна, отправил текст')
                except Exception as e:
                    print(f'group_show: send_message failed: {e}')
                    try:
                        answer_callback_query(callback_id, text='Ошибка при отправке расписания')
                    except Exception:
                        pass
            except Exception as e:
                print(f'generate_schedule_image failed: {e}')
                lines = '\n'.join(format_row(r, sched, found_name) for r in rows if r)
                lunch = _get_lunch_text(sched, found_name)
                text_out = f'Расписание {short_name} ({date_key}):\n' + lines
                if lunch:
                    text_out += '\n\nОбед: ' + lunch
                try:
                    send_message(userid, text_out, reply_markup=kb)
                    answer_callback_query(callback_id, text='Ошибка при генерации картинки, отправил текст')
                except Exception as e2:
                    print(f'group_show: send_message failed: {e2}')
                    try:
                        answer_callback_query(callback_id, text='Ошибка при отправке расписания')
                    except Exception:
                        pass
            return

        if data.startswith('toggle_sub:'):
            try:
                encoded = data.split(':',1)[1]
                group_full = urllib.parse.unquote_plus(encoded)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            # toggle for user
            subs = list_subscriptions(userid)
            if group_full in subs:
                unsubscribe(userid, group_full)
                new_state = False
            else:
                subscribe(userid, group_full)
                new_state = True
            # update button in place; try to preserve date buttons if this message shows dates
            btn_text = 'Отписаться' if new_state else 'Подписаться'
            cb = _make_callback(f'toggle_sub:{urllib.parse.quote_plus(group_full)}')
            # try to extract course label from full group name to return to groups list
            course_label = None
            if '(' in group_full and group_full.strip().endswith(')'):
                course_label = group_full[group_full.rfind('(')+1:-1].strip()
            # choose back target: if pressing inside a group chat, return to bcast chat-course list
            if course_label:
                msg_chat = message.get('chat', {})
                if msg_chat and msg_chat.get('type') in ('group', 'supergroup'):
                    back_cb = _make_callback(f'bcast_chat_course:{urllib.parse.quote_plus(course_label)}')
                else:
                    back_cb = f'groups:{urllib.parse.quote_plus(course_label)}:0'
                back_text = 'К группам курса 🔙'
            else:
                back_cb = 'back:courses'
                back_text = 'К курсам 🔙'

            # attempt to rebuild the original keyboard: up to 3 latest dates + sub/fav row + back
            kb = {'inline_keyboard': []}
            try:
                schedules = load_schedules()
                if schedules:
                    keys_with = [k for k,v in schedules.items() if group_full in v.get('groups', {})]
                else:
                    keys_with = []
            except Exception:
                keys_with = []

            if keys_with:
                keys_sorted = sorted(keys_with, key=_key_to_dt, reverse=True)
                for k in keys_sorted[:3]:
                    cbk = _make_callback(f'select_schedule:{urllib.parse.quote_plus(k)}:{urllib.parse.quote_plus(course_label or '')}:{urllib.parse.quote_plus(group_full.split(" (")[0])}')
                    kb['inline_keyboard'].append([{'text': k, 'callback_data': cbk}])
                # add row with subscription and favorite toggles
                favs = list_favorites(userid)
                is_fav = group_full in favs
                btn_fav_text = 'Удалить из избранного' if is_fav else 'В избранное'
                cb_fav = _make_callback(f'fav_toggle:{urllib.parse.quote_plus(group_full)}')
                kb['inline_keyboard'].append([{'text': btn_text, 'callback_data': cb}, {'text': btn_fav_text, 'callback_data': cb_fav}])
                kb['inline_keyboard'].append([{'text': back_text, 'callback_data': back_cb}])
            else:
                # fallback: simple single-button kb
                kb = {'inline_keyboard': [[{'text': btn_text, 'callback_data': cb}], [{'text': back_text, 'callback_data': back_cb}]]}

            if chat_id and message_id:
                # try to update keyboard in place (works for photos and text messages)
                try:
                    edit_message_reply_markup(chat_id, message_id, kb)
                except Exception:
                    # fallback: try edit caption (for photos) or edit text
                    try:
                        edit_message_caption(chat_id, message_id, message.get('caption') or message.get('text') or '', reply_markup=kb)
                    except Exception:
                        try:
                            edit_message_text(chat_id, message_id, message.get('text') or '', reply_markup=kb)
                        except Exception:
                            pass
            answer_callback_query(callback_id, text='Статус подписки обновлён')
            return

        if data.startswith('fav_toggle:'):
            try:
                encoded = data.split(':',1)[1]
                group_full = urllib.parse.unquote_plus(encoded)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            favs = list_favorites(userid)
            if group_full in favs:
                remove_favorite(userid, group_full)
                new_state = False
            else:
                add_favorite(userid, group_full)
                new_state = True
            # update buttons in place: keep subscribe button as-is and toggle favorite text
            # try to extract course label
            course_label = None
            if '(' in group_full and group_full.strip().endswith(')'):
                course_label = group_full[group_full.rfind('(')+1:-1].strip()
            # choose back target: if pressing inside a group chat, return to bcast chat-course list
            if course_label:
                msg_chat = message.get('chat', {})
                if msg_chat and msg_chat.get('type') in ('group', 'supergroup'):
                    back_cb = _make_callback(f'bcast_chat_course:{urllib.parse.quote_plus(course_label)}')
                else:
                    back_cb = f'groups:{urllib.parse.quote_plus(course_label)}:0'
                back_text = 'К группам курса 🔙'
            else:
                back_cb = 'back:courses'
                back_text = 'К курсам 🔙'
            subs = list_subscriptions(userid)
            is_sub = group_full in subs
            btn_text = 'Отписаться' if is_sub else 'Подписаться'
            favs = list_favorites(userid)
            is_fav = group_full in favs
            btn_fav_text = 'Удалить из избранного' if is_fav else 'В избранное'
            cb_sub = _make_callback(f'toggle_sub:{urllib.parse.quote_plus(group_full)}')
            cb_fav = _make_callback(f'fav_toggle:{urllib.parse.quote_plus(group_full)}')

            # attempt to rebuild keyboard with dates if available
            kb = {'inline_keyboard': []}
            try:
                schedules = load_schedules()
                if schedules:
                    keys_with = [k for k,v in schedules.items() if group_full in v.get('groups', {})]
                else:
                    keys_with = []
            except Exception:
                keys_with = []

            if keys_with:
                keys_sorted = sorted(keys_with, key=_key_to_dt, reverse=True)
                for k in keys_sorted[:3]:
                    cbk = _make_callback(f'select_schedule:{urllib.parse.quote_plus(k)}:{urllib.parse.quote_plus(course_label or '')}:{urllib.parse.quote_plus(group_full.split(" (")[0])}')
                    kb['inline_keyboard'].append([{'text': k, 'callback_data': cbk}])
                # add row with subscription and favorite toggles
                kb['inline_keyboard'].append([{'text': btn_text, 'callback_data': cb_sub}, {'text': btn_fav_text, 'callback_data': cb_fav}])
                kb['inline_keyboard'].append([{'text': back_text, 'callback_data': back_cb}])
            else:
                kb = {'inline_keyboard': [[{'text': btn_text, 'callback_data': cb_sub}, {'text': btn_fav_text, 'callback_data': cb_fav}], [{'text': back_text, 'callback_data': back_cb}]]}

            if chat_id and message_id:
                try:
                    edit_message_reply_markup(chat_id, message_id, kb)
                except Exception:
                    try:
                        edit_message_caption(chat_id, message_id, message.get('caption') or message.get('text') or '', reply_markup=kb)
                    except Exception:
                        try:
                            edit_message_text(chat_id, message_id, message.get('text') or '', reply_markup=kb)
                        except Exception:
                            pass
            answer_callback_query(callback_id, text='Статус избранного обновлён')
            return

        if data.startswith('fav_manage:remove:'):
            try:
                _, _, encoded = data.split(':',2)
                group_full = urllib.parse.unquote_plus(encoded)
            except Exception:
                answer_callback_query(callback_id, text='Ошибка данных')
                return
            remove_favorite(userid, group_full)
            # try to update favorites keyboard in place
            if chat_id and message_id:
                kb = build_favorites_keyboard_for_user(userid)
                txt = 'Избранное:'
                # if this message is a photo, replace it with a new text message (delete old + send new)
                try:
                    if message.get('photo'):
                        try:
                            delete_message(chat_id, message_id)
                        except Exception:
                            pass
                        if kb:
                            send_message(userid, txt, reply_markup=kb)
                        else:
                            send_message(userid, 'Избранное пусто')
                    else:
                        if kb:
                            edit_message_text(chat_id, message_id, txt, reply_markup=kb)
                        else:
                            edit_message_text(chat_id, message_id, 'Избранное пусто', reply_markup=None)
                except Exception as e:
                    print(f'fav_manage remove update failed: {e}')
            answer_callback_query(callback_id, text='Группа удалена из избранного')
            return

        if data.startswith('refresh:'):
            answer_callback_query(callback_id, text='Обновление...')
            send_message(userid, 'Для обновления загрузите новый файл расписания (только владелец).')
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
                target_chat = chat_id if chat_id else userid
                send_message(target_chat, txt)
                answer_callback_query(callback_id, text='Отправил расписание звонков')
            except Exception as e:
                print(f'failed to send bell schedule: {e}')
                answer_callback_query(callback_id, text='Ошибка отправки')
            return

        if data == 'help':
            answer_callback_query(callback_id)
            send_message(userid, 'Выберите курс, затем группу. Можно подписаться на группу командой /subscribe <группа>.')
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


def handler(event, context):
    # event['body'] содержит JSON от Telegram
    body = event.get('body')
    if not body:
        return {'statusCode': 200, 'body': ''}
    update = json.loads(body)
    # callback? (process callbacks irrespective of message text)
    if update.get('callback_query'):
        try:
            record_user_from_update(update)
        except Exception as e:
            print(f'record_user_from_update failed: {e}')
        handle_callback_query(update)
        return {'statusCode': 200, 'body': ''}

    # document? (owner uploads) — record user and handle
    if update.get('message', {}).get('document'):
        try:
            record_user_from_update(update)
        except Exception as e:
            print(f'record_user_from_update failed: {e}')
        handle_document_message(update)
        return {'statusCode': 200, 'body': ''}

    # photo with caption command? (owner can send photo with caption starting with /m)
    if update.get('message', {}).get('photo') and (update.get('message', {}).get('caption') or '').strip().startswith('/'):
        try:
            record_user_from_update(update)
        except Exception as e:
            print(f'record_user_from_update failed: {e}')
        handle_photo_message(update)
        return {'statusCode': 200, 'body': ''}

    # text message
    text = update.get('message', {}).get('text')
    if text is None:
        return {'statusCode': 200, 'body': ''}
    # if it's not a command (doesn't start with '/'), ignore to save resources
    if not text.strip().startswith('/'):
        return {'statusCode': 200, 'body': ''}
    # otherwise it's a command — record user and handle it
    try:
        record_user_from_update(update)
    except Exception as e:
        print(f'record_user_from_update failed: {e}')
    handle_text_message(update)
    return {'statusCode': 200, 'body': ''}


if __name__ == '__main__':
    print('Этот модуль предназначен для запуска как Yandex Function. Тестируйте локально используя эмулятор или HTTP wrapper.')
