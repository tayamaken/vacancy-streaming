# ДЗ 7. Потоковая обработка Java-вакансий

[Открытый репозиторий проекта](https://github.com/tayamaken/vacancy-streaming)

Потоковый конвейер **Silver Iceberg → Kafka → regex Decision Service → Kafka → Iceberg**.
Использован собственный Java-сегмент из ДЗ 6 и тот же SQLite-каталог `lake`.
Вариант regex прямо разрешён заданием; искусственная задержка — **1,5 секунды на вакансию**.

## Результат собственного запуска

| Показатель | Результат |
|---|---:|
| Отправлено / записано в Iceberg | 150 / 150 |
| Пропуски / повторяющиеся ID | 0 / 0 |
| Проверки целостности / тесты | 12 / 12 и 6 / 6 |
| Скорость Decision во время обработки | 39,26 вакансии/мин |
| Скорость всего прогона с остановкой | 21,06 вакансии/мин |
| Принудительный простой | 123,55 с |
| Сохранённый / первый offset после перезапуска | 75 / 75 |
| Финальный лаг обеих групп | 0 |
| Повторное чтение ответов / новых строк | 150 / 0 |

## Артефакты сдачи

- [PDF-отчёт](output/pdf/hw7_streaming_report.pdf) и [текстовый отчёт](report/REPORT.md).
- [Ответы CSV](results/answers.csv) и [ответы JSON](results/answers.json), выгруженные из Iceberg.
- [Результаты сверки](results/verification.json), [тест остановки](results/failure_test.json), [скорость](results/timing.json).
- [Наблюдения лага](results/metrics.jsonl) и [сводка измерений](results/report_summary.json).
- [Выборка 150 вакансий](data/selected_vacancies.json) и [происхождение данных](results/run_config.json).
- `logs/` — команды, создание топиков, вывод сервисов, offsets до и после SIGKILL, повторное чтение и проверки.
- `output/hw7_streaming_submission.zip` — локальный архив для сдачи; `output/SHA256SUMS.txt` — контрольные суммы файлов.

Файл с ответами сохранён для следующего ДЗ. Выводы в отчёте основаны на собственном запуске.

## Структура

| Файл | Назначение |
|---|---|
| `streamlab/app.py prepare` | Отбор из Silver и создание новой таблицы ответов |
| `streamlab/app.py producer` | Последовательная отправка вакансий в Kafka |
| `streamlab/app.py decision` | Чтение группой, regex-классификация, отправка ответов, commit |
| `streamlab/app.py sink` | Пакетная запись с защитой от повторных vacancy_id |
| `streamlab/app.py metrics` | Лаг обеих групп и backlog до Iceberg |
| `streamlab/app.py verify` | Независимая SQL-сверка выбора из Silver, контроль ID и экспорт |
| `schemas/` | JSON Schema обоих топиков с проверкой допустимых значений |
| `scripts/run_lab.py` | Полный эксперимент, SIGKILL после 75 ответов, пауза ≥120 с, восстановление |
| `tests/test_core.py` | Числовая сортировка ID, точная дедупликация, правила, повторная доставка |

Команды выполняются как `python -m streamlab.app <подкоманда>`, а не запуском файла напрямую.

## Данные и выборка

Нужен соседний каталог `../iceberg-salary-lakehouse/lakehouse` из собственного ДЗ 6.
Источник — `silver.vacancies`: 6 907 вакансий, название содержит `java`, роль
`Программист, разработчик`. Kafka получает только данные, прочитанные из этой таблицы.

Сначала сортируем все записи по `published_at DESC`, затем по **числовому** `vacancy_id DESC`.
После сортировки оставляем первое вхождение каждого абсолютно одинакового `description`,
потом берём первые 150. Пустые описания и конфликтующие ID считаются ошибкой, данные не придумываются.
Сохранены ID snapshot Silver и SHA-256 выборки. Финальный верификатор проверяет отбор через
независимый SQL-запрос с `ROW_NUMBER() OVER (PARTITION BY description ...)`.

## Воспроизведение

Требуются Docker Desktop с Linux-контейнерами и Compose v2, Python 3.10+ на Windows.
На хосте сторонние Python-зависимости не нужны; сервисы работают в контейнерах с Python 3.12.

```powershell
cd D:\ITMO\DataEng\vacancy-streaming
python scripts/run_lab.py
```

Для ускорения первой сборки при наличии образа предыдущей работы:

```powershell
python scripts/run_lab.py --base-image de-hw6-iceberg:1
```

Полный сценарий предназначен для **нового** эксперимента: он отказывается перезаписывать
`results/run_config.json`, а команды создания топиков не удаляют прежние данные.
Для нового запуска сохраните сданные артефакты и используйте отдельную копию проекта с
новым Compose project name, пустыми `results/`, `logs/`, `data/`, `.runtime/` и новыми именами
контейнеров в скрипте. Существующий эксперимент можно проверять без повторной отправки:

```powershell
docker compose up -d --wait kafka
docker compose --profile lab run --rm --no-deps tools -m streamlab.app verify
docker compose --profile lab run --rm --no-deps tools -m unittest discover -s tests -v
docker compose --profile lab run --rm --no-deps tools report/build_report.py
```

Для PDF нужны DejaVu Sans и Poppler; они установлены Dockerfile. Пакеты закреплены
в `requirements.txt`; фактически установленное окружение записано в `requirements.lock`.

Iceberg ДЗ 6 подключается **в `/app`**, новый проект — в `/work`: это сохраняет абсолютные URI
исходных файлов. Запись идёт в новую таблицу `streaming.answers_<run_id>` того же каталога,
а Bronze/Silver/Gold не перезаписываются. Имя таблицы и групп — в `results/run_config.json`.

## Доставка и восстановление

Kafka: один контейнер `confluentinc/cp-kafka:7.6.1`, KRaft, два пользовательских топика
`vacancies` и `answers`, одна партиция в каждом, replication factor 1, retention 7 суток.
Отдельный Compose-проект не публикует порты хоста и не изменяет другие контейнеры.
Kafka хранит данные и offsets в именованном томе `kafka-data`.

Отправка использует `acks=all` и idempotent producer. В обоих потребителях автокоммит
отключён. Decision подтверждает входной offset после подтверждения ответа брокером.
Sink подтверждает offset после сохранения в Iceberg. При повторном получении ID,
который уже есть в таблице, новая строка не добавляется. Внутри пакета повторы также отбрасываются.
Гарантия — at least once с идемпотентной записью **при одном sink**; несколько параллельных
писателей с проверкой существования ID не поддерживаются.

Тест остановки использует барьер сразу после commit 75-го ответа, затем внешний
`docker kill --signal KILL`. Через минимум две минуты запускается новый процесс с тем же
group.id. Проверяется совпадение первого нового offset с сохранённым. Это остановка
на границе сообщения; отдельно новая группа повторно читает все 150 ответов и проверяет,
что sink не добавил дубликаты.

Нативная проверка лага (подставьте группу из run_config.json):

```powershell
docker compose exec -T kafka kafka-consumer-groups --bootstrap-server kafka:9092 --describe --group <decision_group>
```

В образе Confluent утилита называется `kafka-consumer-groups` без `.sh`.
Лаг Decision равен `end offset vacancies - committed offset Decision`.
`end_to_end_backlog` равен `end offset vacancies - число строк Iceberg`; он дополнительно
учитывает отставание sink. Метрики снимаются последовательными запросами к брокеру и каталогу,
поэтому снимок движущегося потока не является общей атомарной транзакцией.

## Решение regex

Регистр и `ё/е` нормализуются, русские словоформы учитываются стемами, английские и русские
синонимы перечислены в коде. Грейд сначала определяется по названию, затем по описанию;
при нескольких признаках выбирается `lead > senior > middle > junior`, иначе `unknown`.
Для формата приоритет — явно указанный гибрид, затем удалёнка, затем офис; без признаков
`не указано`. Частые отрицания удалёнки исключаются. Это эвристики, их точность по ручной
разметке не измерялась. Упоминания коллег и сложные отрицания остаются ограничением.
Проверка на 20 длинных вакансиях для этого варианта не требуется по условию.

## Завершение работы

После эксперимента рабочие процессы остановлены; Kafka можно остановить без удаления тома:

```powershell
docker compose stop kafka
```

Не удаляйте каталог Lakehouse ДЗ 6: он теперь содержит также таблицу ответов.
Проект подготовлен как локальный Git-репозиторий. Публикация на GitHub выполняется отдельно.

## Официальная документация

- [KRaft и параметры Docker Confluent](https://docs.confluent.io/platform/7.6/installation/docker/config-reference.html).
- [Python Kafka client и подтверждение offsets](https://docs.confluent.io/kafka-clients/python/current/overview.html).
- [PyIceberg API](https://py.iceberg.apache.org/api/).
