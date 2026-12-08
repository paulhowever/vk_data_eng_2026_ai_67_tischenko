import json
import re
import time

import requests

from . import config

GRADES = ["junior", "middle", "senior", "lead"]
FORMATS = ["офис", "гибрид", "удалённо", "не указано"]
SYSTEM = "Ты анализируешь вакансии IT-специалистов с hh.ru и отвечаешь строго в формате JSON по заданной схеме."
GRADE_SCHEMA = {
    "type": "object",
    "properties": {
        "grade": {"type": "string", "enum": GRADES},
        "confidence": {"type": "number", "minimum": 0, "maximum": 1},
    },
    "required": ["grade", "confidence"],
}
FORMAT_SCHEMA = {
    "type": "object",
    "properties": {"work_format": {"type": "string", "enum": FORMATS}},
    "required": ["work_format"],
}


def chunks(text, size=config.CHUNK_CHARS):
    pieces = []
    for sentence in re.split(r"(?<=[.!?;:])\s+", text.strip()):
        while len(sentence) > size:
            pieces.append(sentence[:size])
            sentence = sentence[size:]
        if sentence:
            pieces.append(sentence)
    parts, current = [], ""
    for piece in pieces:
        if current and len(current) + 1 + len(piece) > size:
            parts.append(current)
            current = piece
        else:
            current = f"{current} {piece}".strip()
    if current:
        parts.append(current)
    return parts or [""]


def ask(prompt, schema):
    response = requests.post(
        f"{config.OLLAMA_URL}/api/chat",
        json={
            "model": config.MODEL,
            "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": prompt}],
            "format": schema,
            "stream": False,
            "options": {"temperature": 0, "num_ctx": 8192},
        },
        timeout=600,
    )
    response.raise_for_status()
    return json.loads(response.json()["message"]["content"])


def grade_prompt(name, part, index, total):
    return (
        f"Название вакансии: {name}\n"
        f"Фрагмент описания ({index} из {total}):\n{part}\n\n"
        "Вопрос: специалиста какого грейда ищут — junior, middle, senior или lead? "
        "Если прямого указания нет, оцени по требуемому опыту и обязанностям. "
        "confidence — уверенность от 0 до 1; если во фрагменте нет ничего о грейде и опыте, ставь не больше 0.3."
    )


def format_prompt(name, part, index, total):
    return (
        f"Название вакансии: {name}\n"
        f"Фрагмент описания ({index} из {total}):\n{part}\n\n"
        "Вопрос: какой формат работы указан в этом фрагменте — офис, гибрид, удалённо или не указано? "
        "Гибрид — часть дней в офисе, часть из дома. Если во фрагменте нет сведений о месте работы, ответь «не указано»."
    )


def merge_grade(answers):
    scores = {grade: 0.0 for grade in GRADES}
    for answer in answers:
        scores[answer["grade"]] += max(float(answer["confidence"]), 0.01)
    return max(GRADES, key=lambda grade: (scores[grade], -GRADES.index(grade)))


def merge_format(answers):
    found = {answer["work_format"] for answer in answers}
    for work_format in ("гибрид", "удалённо", "офис"):
        if work_format in found:
            return work_format
    return "не указано"


def decide(name, description, chunked=True):
    parts = chunks(description) if chunked else [description]
    started = time.perf_counter()
    grades, formats = [], []
    for index, part in enumerate(parts, 1):
        grades.append(ask(grade_prompt(name, part, index, len(parts)), GRADE_SCHEMA))
        formats.append(ask(format_prompt(name, part, index, len(parts)), FORMAT_SCHEMA))
    return {
        "grade": merge_grade(grades),
        "work_format": merge_format(formats),
        "chunks": len(parts),
        "latency_ms": round((time.perf_counter() - started) * 1000),
        "grade_answers": grades,
        "format_answers": formats,
    }
