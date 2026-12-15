"""Deterministic selection and a small, explainable regex decision backend."""
import re

MODEL = 'regex-ru-en-v1'
ANSWER_FIELDS = ['vacancy_id', 'grade', 'work_format', 'model', 'answered_at']


def select_vacancies(rows, count=150):
    if count < 150:
        raise ValueError('The assignment requires at least 150 vacancies')
    # Numeric tie-breaking is essential: IDs in Silver are stored as strings.
    ordered = sorted(rows, key=lambda r: (r['published_at'], int(r['vacancy_id'])), reverse=True)
    seen, selected, ids = set(), [], set()
    for row in ordered:
        description = row['description']
        if not isinstance(description, str) or not description.strip():
            raise ValueError('Silver has an empty description; fix the source explicitly')
        if description in seen:
            continue
        seen.add(description)  # Exact source text, without normalization.
        identifier = int(row['vacancy_id'])
        if identifier in ids:
            raise ValueError(f'Conflicting descriptions for vacancy_id={identifier}')
        ids.add(identifier)
        selected.append({**row, 'vacancy_id': identifier, 'published_at': row['published_at'].isoformat()})
        if len(selected) == count:
            break
    if len(selected) < count:
        raise ValueError(f'Only {len(selected)} distinct descriptions, need {count}')
    return selected


def normalize(text):
    return text.casefold().replace('ё', 'е')


# Explicit stems cover Russian inflection without downloading a language model.
GRADE_RULES = [
    ('lead', r'\b(?:lead|team\s*lead|тимлид\w*|техлид\w*|лид\w*|ведущ\w*|руководител\w*)\b'),
    ('senior', r'\b(?:senior|sr\.?|сеньор\w*|сениор\w*|старш\w*)\b'),
    ('middle', r'\b(?:middle|mid|мидл\w*|миддл\w*)\b'),
    ('junior', r'\b(?:junior|jr\.?|джун\w*|начинающ\w*|младш\w*|стажер\w*|intern\w*)\b'),
]
FORMAT_RULES = [
    ('гибрид', r'\b(?:гибрид\w*|hybrid\w*)\b|\b(?:офис\w*\s*(?:/|и|или|\+)\s*удален\w*|удален\w*\s*(?:/|и|или|\+)\s*офис\w*)'),
    ('удалённо', r'\b(?:удален\w*|дистанцион\w*|remote\w*|remotely|work\s+from\s+home)\b'),
    ('офис', r'\b(?:офис\w*|office|on[ -]?site)\b'),
]


def decide(name, description):
    title, body = normalize(name), normalize(description)
    # Prefer the job title over incidental mentions of colleagues in the body.
    grade = next((value for text in (title, body) for value, pattern in GRADE_RULES
                  if re.search(pattern, text)), 'unknown')
    text = title + '\n' + body
    # Remove common negative phrases before matching positive remote evidence.
    text = re.sub(r'\b(?:не\s+(?:предусмотрен\w*|предлага\w*)\s+удален\w*|без\s+удален\w*|удален\w*\s+(?:(?:работ\w*|формат\w*)\s+)?не\s+(?:предусмотрен\w*|рассматрива\w*|возмож\w*)|не\s+удален\w*|no\s+remote)\b', '', text)
    work_format = next((value for value, pattern in FORMAT_RULES if re.search(pattern, text)), 'не указано')
    return {'grade': grade, 'work_format': work_format}


def unseen_answers(rows, existing_ids):
    """One writer: replay after append-before-offset-commit cannot add duplicates."""
    seen = set(existing_ids)
    result = []
    for row in rows:
        if row['vacancy_id'] not in seen:
            result.append(row)
            seen.add(row['vacancy_id'])
    return result
