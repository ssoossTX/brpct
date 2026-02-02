import re
import json
from typing import Dict, Any
import pandas as pd


def parse_schedule(xlsx_path: str) -> Dict[str, Any]:
    """Парсер для файлов с парами в блоках.

    Логика:
    - строка с датой/курс ищутся, как раньше
    - строка с группами определяется автоматически (строка, где есть дефис в названии группы)
    - для каждой пары (строка, содержащая 'пара') берём последующие строки:
        rooms = row (текущая)
        subject = row+1
        teacher = row+2
      и время ищем в строке пары (шаблон времени).
    Возвращаем структуру:
      {date, course, groups: {name: [ {pair:1, time, room, subject, teacher}, ... ]}}
    """
    df = pd.read_excel(xlsx_path, sheet_name=0, header=None)
    df = df.fillna("")

    # найти дату
    date = None
    date_re = re.compile(r"(\d{1,2}\.\d{1,2}\.\d{4})")
    for r in range(min(6, df.shape[0])):
        for c in range(df.shape[1]):
            s = str(df.iat[r, c])
            m = date_re.search(s)
            if m:
                date = m.group(1)
                break
        if date:
            break

    # курс
    course = ""
    for r in [1, 0, 2]:
        if r < df.shape[0]:
            row = df.iloc[r]
            for cell in row:
                s = str(cell).strip()
                if s and "курс" in s.lower():
                    course = s
                    break
            if course:
                break

    # Разделим таблицу на блоки по строкам с указанием курса (например, '1 курс') и распарсим
    course_rows = []
    for r in range(0, df.shape[0]):
        for c in range(df.shape[1]):
            v = str(df.iat[r, c]).strip()
            if v and 'курс' in v.lower():
                course_rows.append((r, v))
                break

    pair_re = re.compile(r"(\d+)\s*пара", re.I)
    time_re = re.compile(r"(\d{1,2}[\.:]\d{2}\s*-\s*\d{1,2}[\.:]\d{2})")

    groups = {}

    if course_rows:
        # добавим sentinel
        course_indices = [r for r, _ in course_rows] + [df.shape[0]]
        for idx in range(len(course_rows)):
            course_row = course_rows[idx][0]
            course_label = course_rows[idx][1]
            next_course_row = course_indices[idx + 1]

            # найти строку заголовков групп непосредственно после строки курса
            groups_row_idx = None
            for r in range(course_row + 1, min(next_course_row, course_row + 6)):
                row_vals = [str(x) for x in df.iloc[r].tolist()]
                if any('-' in v for v in row_vals if v and v.lower() != 'звонки'):
                    groups_row_idx = r
                    break
            if groups_row_idx is None:
                continue

            # определить колонки групп в этом блоке
            local_groups_cols = {}
            for c, cell in enumerate(df.iloc[groups_row_idx]):
                s = str(cell).strip()
                if not s:
                    continue
                low = s.lower()
                if 'звон' in low or 'пара' in low:
                    continue
                local_groups_cols[c] = s
                key = f"{s} ({course_label})"
                groups.setdefault(key, [])

            # найти строки пар в блоке (между groups_row_idx и next_course_row)
            pair_rows = []
            for r in range(groups_row_idx + 1, next_course_row):
                row_text = ' '.join(str(x) for x in df.iloc[r].tolist()).lower()
                if 'пара' in row_text or pair_re.search(row_text):
                    pair_rows.append(r)
            if not pair_rows:
                pair_rows = list(range(groups_row_idx + 1, min(groups_row_idx + 1 + 20, next_course_row), 4))

            # для каждой колонки собираем первую непрерывную секцию пар
            for c, name in local_groups_cols.items():
                key = f"{name} ({course_label})"
                last_pair = None
                for r in pair_rows:
                    # номер пары
                    pair_num = None
                    m = pair_re.search(str(df.iloc[r].tolist()))
                    if m:
                        pair_num = int(m.group(1))
                    # время
                    time = None
                    for cell in df.iloc[r].tolist():
                        if not cell:
                            continue
                        t = str(cell)
                        mt = time_re.search(t)
                        if mt:
                            time = mt.group(1)
                            break
                    if not time:
                        for cell in df.iloc[r].tolist()[-5:]:
                            if not cell:
                                continue
                            t = str(cell)
                            mt = time_re.search(t)
                            if mt:
                                time = mt.group(1)
                                break

                    room_row = r
                    subject_row = r + 1 if r + 1 < df.shape[0] else None
                    teacher_row = r + 2 if r + 2 < df.shape[0] else None

                    room = str(df.iat[room_row, c]).strip() if room_row is not None else ''
                    subj = str(df.iat[subject_row, c]).strip() if subject_row is not None else ''
                    teacher = str(df.iat[teacher_row, c]).strip() if teacher_row is not None else ''

                    if not any([room, subj, teacher]):
                        continue

                    if last_pair is not None and pair_num is not None and pair_num <= last_pair:
                        break

                    entry = {
                        'pair': pair_num,
                        'time': time,
                        'room': room,
                        'subject': subj,
                        'teacher': teacher,
                    }
                    groups[key].append(entry)
                    if pair_num is not None:
                        last_pair = pair_num
    else:
        # fallback — старая логика (если не нашли строки с курсом)
        groups_row_idx = None
        for r in range(0, min(10, df.shape[0])):
            row_vals = [str(x) for x in df.iloc[r].tolist()]
            if any('-' in v for v in row_vals if v and v.lower() != 'звонки'):
                groups_row_idx = r
                break
        if groups_row_idx is None:
            groups_row_idx = 2

        # определить колонки групп
        groups_cols = {}
        for c, cell in enumerate(df.iloc[groups_row_idx]):
            s = str(cell).strip()
            if not s:
                continue
            low = s.lower()
            if 'звон' in low or 'пара' in low:
                continue
            groups_cols[c] = s

        # найти строки начала пар (те, где содержится 'пара')
        pair_start_rows = []
        for r in range(groups_row_idx + 1, df.shape[0]):
            row_text = ' '.join(str(x) for x in df.iloc[r].tolist()).lower()
            if 'пара' in row_text:
                pair_start_rows.append(r)

        if not pair_start_rows:
            pair_start_rows = list(range(groups_row_idx + 1, min(df.shape[0], groups_row_idx + 1 + 20), 4))[:5]

        groups = {name: [] for name in groups_cols.values()}

        for r in pair_start_rows:
            pair_num = None
            m = pair_re.search(str(df.iloc[r].tolist()))
            if m:
                pair_num = int(m.group(1))
            time = None
            row_cells = df.iloc[r].tolist()
            for cell in row_cells:
                if not cell:
                    continue
                t = str(cell)
                mt = time_re.search(t)
                if mt:
                    time = mt.group(1)
                    break
            if not time:
                for cell in df.iloc[r].tolist()[-5:]:
                    if not cell:
                        continue
                    t = str(cell)
                    mt = time_re.search(t)
                    if mt:
                        time = mt.group(1)
                        break
            room_row = r
            subject_row = r + 1 if r + 1 < df.shape[0] else None
            teacher_row = r + 2 if r + 2 < df.shape[0] else None

            for c, name in groups_cols.items():
                room = str(df.iat[room_row, c]).strip() if room_row is not None else ''
                subj = str(df.iat[subject_row, c]).strip() if subject_row is not None else ''
                teacher = str(df.iat[teacher_row, c]).strip() if teacher_row is not None else ''
                if not any([room, subj, teacher]):
                    continue
                entry = {
                    'pair': pair_num,
                    'time': time,
                    'room': room,
                    'subject': subj,
                    'teacher': teacher,
                }
                groups[name].append(entry)
            if pair_num is not None:
                last_pair = pair_num

    # преобразуем groups в список курсов с звонками
    courses = []
    if course_rows:
        # построим курсы из course_rows order
        course_indices = [r for r, _ in course_rows] + [df.shape[0]]
        for idx in range(len(course_rows)):
            course_row = course_rows[idx][0]
            course_label = course_rows[idx][1]
            next_course_row = course_indices[idx + 1]
            # выбрать группы для этого курса
            course_groups = {k: v for k, v in groups.items() if k.endswith(f"({course_label})")}
            # найти колонку звонков для курса
            bells = []
            bells_col = None
            for c in range(df.shape[1]-1, -1, -1):
                for r in range(course_row, min(next_course_row, course_row + 6)):
                    v = str(df.iat[r, c]).strip()
                    if v and 'звон' in v.lower():
                        bells_col = c
                        break
                if bells_col is not None:
                    break
            # собрать звонки по парам (по тем же строкам, что и pair_rows)
            # повторим логику поиска pair_rows для этого блока
            pair_rows = []
            groups_row_idx = None
            for r in range(course_row + 1, min(next_course_row, course_row + 6)):
                row_vals = [str(x) for x in df.iloc[r].tolist()]
                if any('-' in v for v in row_vals if v and v.lower() != 'звонки'):
                    groups_row_idx = r
                    break
            if groups_row_idx is not None:
                for r in range(groups_row_idx + 1, next_course_row):
                    row_text = ' '.join(str(x) for x in df.iloc[r].tolist()).lower()
                    if 'пара' in row_text or pair_re.search(row_text):
                        pair_rows.append(r)
            # если нет, пропустим bells
            if bells_col is not None and pair_rows:
                for r in pair_rows:
                    pair_num = None
                    m = pair_re.search(str(df.iloc[r].tolist()))
                    if m:
                        pair_num = int(m.group(1))
                    cell = str(df.iat[r, bells_col]).strip() if r < df.shape[0] else ''
                    if not cell and r+1 < df.shape[0]:
                        cell = str(df.iat[r+1, bells_col]).strip()
                    times = []
                    if cell:
                        times = time_re.findall(cell)
                    if pair_num is not None and times:
                        bells.append({'pair': pair_num, 'times': times})
            courses.append({'label': course_label, 'bells': bells, 'groups': course_groups})
    else:
        # fallback single-course
        bells = []
        bells_col = None
        for c in range(df.shape[1]-1, -1, -1):
            for r in range(0, min(10, df.shape[0])):
                v = str(df.iat[r, c]).strip()
                if v and 'звон' in v.lower():
                    bells_col = c
                    break
            if bells_col is not None:
                break
        # pair_start_rows found earlier
        for r in pair_start_rows:
            pair_num = None
            m = pair_re.search(str(df.iloc[r].tolist()))
            if m:
                pair_num = int(m.group(1))
            cell = str(df.iat[r, bells_col]).strip() if bells_col is not None and r < df.shape[0] else ''
            if not cell and bells_col is not None and r+1 < df.shape[0]:
                cell = str(df.iat[r+1, bells_col]).strip()
            times = []
            if cell:
                times = time_re.findall(cell)
            if pair_num is not None and times:
                bells.append({'pair': pair_num, 'times': times})
        courses.append({'label': course or 'default', 'bells': bells, 'groups': groups})

    result = {"date": date, "courses": courses}
    return result


def save_json(obj: Dict[str, Any], path: str):
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)


if __name__ == '__main__':
    import sys
    if len(sys.argv) < 2:
        print('Usage: parser.py <file.xlsx>')
        sys.exit(1)
    out = parse_schedule(sys.argv[1])
    print(json.dumps(out, ensure_ascii=False, indent=2))
