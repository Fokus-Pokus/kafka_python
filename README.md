# Kafka Python Stub App

Пример приложения на Python 3.10+ для двух независимых Kafka-потоков с MessagePack, извлечением GUID и двумя методами отправки.

## Структура проекта

```text
.
├── config.py
├── main.py
├── consumers/
│   └── consumer.py
├── producers/
│   └── producer.py
├── services/
│   ├── messagepack_service.py
│   └── template_service.py
├── utils/
│   └── guid_extractor.py
├── templates/
│   ├── template1.mpack
│   └── template2.json
├── requirements.txt
└── .env.example
```

## Что делает приложение

- Поток 1: `topic-1` (`group-1`) → `topic-2`
- Поток 2: `topic-3` (`group-2`) → `topic-4`
- Входящие сообщения ожидаются в формате MessagePack (`bytes`).
- GUID ищется регуляркой в любом месте десериализованного payload.
- Отправка в output-топики:
  - `mpack_template`: из `template1.mpack` c заменой `{{guid}}`
  - `json_template`: из `template2.json` c заменой `{{guid}}`, затем в MessagePack

## Mpack template (структура)

`templates/template1.mpack` содержит следующую логическую структуру:

```python
{
    "event": "response_from_mpack_template",
    "guid": "{{guid}}",
    "meta": {
        "source": "kafka-python-stub",
        "tags": ["demo", "mpack-template"]
    },
    "payload": {
        "status": "ok",
        "message": "Template GUID is {{guid}}"
    }
}
```

## Запуск

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# экспортируйте переменные из .env (или задайте в окружении)
python main.py
```
