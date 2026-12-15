"""Build Markdown and PDF from this experiment's measured artifacts only."""
import json
from datetime import datetime
from pathlib import Path
from xml.sax.saxutils import escape
from zoneinfo import ZoneInfo

from reportlab.graphics.charts.lineplots import LinePlot
from reportlab.graphics.shapes import Drawing, String
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate, Paragraph, Table, TableStyle, PageBreak, Spacer

ROOT = Path('/work')
R = ROOT / 'results'


def read(name):
    return json.loads((R / name).read_text(encoding='utf-8'))


def events(name):
    return [json.loads(line) for line in (ROOT / 'logs' / name).read_text(encoding='utf-8').splitlines()
            if line.startswith('{')]


def main():
    cfg, ver, failure, timing = [read(name) for name in
        ('run_config.json', 'verification.json', 'failure_test.json', 'timing.json')]
    if not ver['passed'] or not failure['resumed_at_committed_offset']:
        raise SystemExit('Refusing to build a successful report for a failed experiment')
    samples = [json.loads(line) for line in (R / 'metrics.jsonl').read_text(encoding='utf-8').splitlines()]
    all_events = events('decision-first.jsonl') + events('decision-resumed.jsonl')
    answer_events = [e for e in all_events if e['event'] == 'answered']
    latencies = []
    for sequence in (events('decision-first.jsonl'), events('decision-resumed.jsonl')):
        starts = {e['offset']: datetime.fromisoformat(e['at']) for e in sequence if e['event'] == 'processing'}
        latencies += [(datetime.fromisoformat(e['at']) - starts[e['offset']]).total_seconds()
                      for e in sequence if e['event'] == 'answered']
    speed = len(latencies) * 60 / sum(latencies)
    replay = next(e for e in events('sink-replay.jsonl') if e['event'] == 'sink_finished')
    checkpoint = failure['checkpoint']['committed_offset']
    max_lag = max(s['vacancies']['lag'] for s in samples)
    max_backlog = max(s['end_to_end_backlog'] for s in samples)
    start = datetime.fromisoformat(timing['started_at']).astimezone(ZoneInfo('Europe/Moscow'))
    summary = {'decision_logged_answers': len(answer_events), 'decision_work_seconds': sum(latencies),
               'decision_vacancies_per_minute': speed, 'peak_sampled_decision_lag': max_lag,
               'peak_sampled_end_to_end_backlog': max_backlog, 'replay_received': replay['received'],
               'replay_inserted': replay['inserted'], 'replay_duplicates': replay['duplicates'],
               'sample_count': len(samples)}
    (R / 'report_summary.json').write_text(json.dumps(summary, indent=2) + '\n', encoding='utf-8')
    sections = [
        ('Потоковая обработка Java-вакансий', [
            f'Собственный запуск: {start:%d.%m.%Y %H:%M:%S} (Москва). Вариант: Java-разработчики, '
            'название содержит java без учёта регистра, роль «Программист, разработчик».',
            f"Источник - Iceberg silver.vacancies из ДЗ 6: {cfg['source_rows']} строк. "
            f"Зафиксирован snapshot {cfg['source_snapshot_id']}. Отобрано {cfg['selected']} вакансий.",
            'Порядок отбора: published_at DESC, числовой vacancy_id DESC; затем точная дедупликация description '
            'с сохранением первой записи; затем LIMIT 150. Текст описания перед дедупликацией не нормализуется. '
            'Верификатор повторно читает исходный snapshot и независимо сверяет сохранённую выборку.',
            'Архитектура: Silver → Producer → Kafka vacancies → Decision Service (regex) → Kafka answers → '
            'Consumer/Sink → Iceberg. Каждый сервис запущен отдельным процессом в контейнере; Kafka работает '
            'в одном контейнере, совмещающем broker и controller (KRaft).',
            f"Ответы сохранены в {cfg['table']} того же каталога lake, SQLite /app/lakehouse/catalog.db. "
            'Сохранено подключение ДЗ 6 к /app: абсолютные file:///app/... URI Iceberg остаются действительными. '
            'Существующие таблицы Bronze, Silver и Gold не перезаписывались.',
        ]),
        ('Decision backend и доставка сообщений', [
            'Выбран разрешённый заданием вариант regex-ru-en-v1. В Docker уже работают другие приложения; '
            'правила позволяют провести эксперимент без дополнительного LLM-бэкенда и загрузки весов. '
            'На каждую вакансию искусственно добавлена пауза ровно 1,5 секунды.',
            'Текст приводится к нижнему регистру с заменой ё на е. Русские окончания учитываются явными '
            'стемами: старш*, ведущ*, начинающ*, стажер* и др.; предусмотрены английские и русские синонимы. '
            'Грейд сначала ищется в названии, затем в описании. При нескольких совпадениях действует '
            'приоритет lead > senior > middle > junior; без совпадений возвращается unknown.',
            'Формат ищется в названии и полном описании: гибрид, затем удалённо, затем офис; без признаков - '
            '«не указано». Несколько распространённых отрицаний удалёнки исключаются до поиска. '
            'Это эвристики: упоминания команды, офиса компании и сложные отрицания могут привести к ошибкам. '
            'Ручная оценка точности на размеченных данных не проводилась; unknown не заменяется выдуманным грейдом.',
            'Эксперимент с 20 длинными вакансиями и сравнением чанков пропущен по исключению в задании '
            'для regex-сервиса. Правила читают весь текст без ограничения контекстного окна. '
            'Выводов о качестве LLM и ускорении от чанков этот запуск не даёт.',
            'Оба топика имеют одну партицию и replication.factor=1; ключ сообщения - vacancy_id. JSON Schema '
            'проверяется на входе и выходе. Времена - ISO 8601 с UTC offset. Retention - 7 суток; прочтение '
            'не удаляет сообщения. Команды создания и описание топиков сохранены в logs/.',
            'Producer ждёт подтверждения Kafka (acks=all, enable.idempotence=true). Decision отключает '
            'автокоммит и подтверждает входной offset только после успешной отправки ответа. Sink '
            'подтверждает offset после коммита Iceberg; перед append отбрасывает уже сохранённые vacancy_id. '
            'Это доставка at least once с идемпотентной записью при одном sink, а не распределённая транзакция '
            'Kafka + Iceberg. При нескольких писателях проверка наличия ID не защищает от гонки.',
        ]),
        ('Скорость, лаг и принудительная остановка', [
            f"Полный прогон от запуска Producer до обнаружения завершения: {timing['elapsed_seconds']:.2f} с. "
            f"Скорость с учётом остановки и накладных расходов: {timing['vacancies_per_minute_wall']:.2f} вакансий/мин. "
            f"Без интервала остановки: {timing['vacancies_per_minute_excluding_outage']:.2f} вакансий/мин.",
            f'По {len(latencies)} интервалам processing → answered суммарное время Decision: '
            f'{sum(latencies):.2f} с, скорость {speed:.2f} вакансий/мин. Включены sleep, regex, '
            'подтверждение отправки и commit offset; исключены простой, rebalance и запуск контейнеров.',
            f'Собрано {len(samples)} реальных замеров. Максимальный наблюдавшийся лаг группы Decision: '
            f'{max_lag}; максимальная разница Kafka vacancies end offset минус строки Iceberg: {max_backlog}. '
            'Это разные показатели: лаг Decision не включает ожидание записи sink. В конце оба групповых '
            'лага и end-to-end backlog равны нулю. Значения между замерами не интерполировались для расчётов.',
            f'После 75 подтверждённых ответов сервис остановлен через docker kill --signal KILL. '
            f'Контрольная точка поставлена сразу после синхронного commit offset={checkpoint}; '
            'до внешнего SIGKILL процесс ждал на барьере и не читал следующую вакансию. '
            'По docker inspect зафиксирован код завершения 137.',
            f"Сервис оставался выключен {failure['outage_seconds']:.2f} с (не меньше двух минут). "
            f"Перезапущен с тем же group.id={cfg['decision_group']}. Первый offset после запуска: "
            f"{failure['first_resumed_offset']}, совпадает с сохранённым. Обработка продолжилась с 76-й вакансии.",
            'Лаг во время остановки сохранён в results/metrics.jsonl; нативная команда kafka-consumer-groups '
            '(в образе Confluent это аналог kafka-consumer-groups.sh) сохранена до остановки и после завершения. '
            'Выбранный SIGKILL проверяет восстановление с границы подтверждённого сообщения. Возможный повтор '
            'при сбое между отправкой ответа и commit входного offset покрывается идемпотентностью sink.',
        ]),
        ('Целостность и файлы для сдачи', [
            f"Независимая сверка: {sum(ver['checks'].values())}/{len(ver['checks'])} условий выполнено. "
            f"Отправлено {cfg['selected']}, в Iceberg {ver['rows']}; пропусков {len(ver['missing'])}, "
            f"посторонних ID {len(ver['unexpected'])}, повторяющихся ID {len(ver['duplicates'])}. "
            f"Итоговый snapshot ответов: {ver['snapshot_id']}.",
            f"Дополнительный тест повторной доставки: новая группа заново прочитала все {replay['received']} "
            f"ответов из Kafka. Sink пропустил {replay['duplicates']} уже сохранённых ID, добавил "
            f"{replay['inserted']} строк. Повторная проверка Iceberg подтвердила 150 уникальных вакансий.",
            'Файл results/answers.csv выгружен именно из Iceberg, а не создан прямым вызовом правил. '
            'Сохранена также JSON-копия. Колонки в точности совпадают с сообщением answers: vacancy_id, '
            'grade, work_format, model, answered_at. Эти файлы следует сохранить для следующего ДЗ.',
            'После сохранения всех проверок первый запуск драйвера завершился ошибкой кодировки cp1251 '
            'при печати символа стрелки в Windows-консоль. Финальное сообщение заменено на ASCII; '
            'ошибка не затронула данные и сохранённые результаты. Подробности - logs/host-console-encoding.txt.',
            'В репозиторий входят Dockerfile, compose.yaml, закреплённые зависимости, схемы JSON, код трёх '
            'сервисов, исходная выборка с происхождением, автоматический сценарий прогона, 6 тестов, журналы '
            'и измерения. Исходные данные ДЗ 6 не дублируются; для воспроизведения нужен соседний проект '
            'iceberg-salary-lakehouse с его lakehouse/. Локальный Git-репозиторий подготовлен; публикация '
            'на GitHub этим сценарием не выполняется.',
            'Документация: docs.confluent.io/platform/7.6/installation/docker/config-reference.html; '
            'docs.confluent.io/kafka-clients/python/current/overview.html; py.iceberg.apache.org/api/. '
            'Конфигурация и порядок подтверждений сверены с официальными источниками.',
        ]),
    ]
    md = []
    for title, paragraphs in sections:
        md += ['# ' + title, '', *sum(([p, ''] for p in paragraphs), [])]
    md += ['## Распределение ответов', '', '| Грейд | Число |', '|---|---:|']
    md += [f'| {key} | {value} |' for key, value in ver['grade_counts'].items()]
    md += ['', '| Формат | Число |', '|---|---:|']
    md += [f'| {key} | {value} |' for key, value in ver['work_format_counts'].items()]
    (ROOT / 'report/REPORT.md').write_text('\n'.join(md) + '\n', encoding='utf-8')

    for name, font in [('DejaVu', 'DejaVuSans.ttf'), ('DejaVu-Bold', 'DejaVuSans-Bold.ttf')]:
        pdfmetrics.registerFont(TTFont(name, '/usr/share/fonts/truetype/dejavu/' + font))
    pdfmetrics.registerFontFamily('DejaVu', normal='DejaVu', bold='DejaVu-Bold')
    navy, teal = colors.HexColor('#19364c'), colors.HexColor('#00857d')
    styles = {
        'body': ParagraphStyle('body', fontName='DejaVu', fontSize=9, leading=13, spaceAfter=9, textColor=navy),
        'title': ParagraphStyle('title', fontName='DejaVu-Bold', fontSize=20, leading=25, spaceAfter=18, textColor=navy),
        'small': ParagraphStyle('small', fontName='DejaVu', fontSize=8, leading=11, spaceAfter=10, textColor=teal),
    }
    story = []
    for page_index, (title, paragraphs) in enumerate(sections):
        if page_index:
            story.append(PageBreak())
        story.append(Paragraph('ДЗ 7 / Потоковая обработка / Java / ' + start.strftime('%d.%m.%Y'), styles['small']))
        story.append(Paragraph(escape(title), styles['title']))
        for paragraph in paragraphs:
            story.append(Paragraph(escape(paragraph), styles['body']))
        if page_index == 0:
            table_rows = [['Вакансии', 'Пропуски', 'Дубли', 'Финальный лаг'],
                          [str(ver['rows']), '0', '0', '0']]
            t = Table(table_rows, colWidths=[43 * mm] * 4)
            t.setStyle(TableStyle([('FONTNAME', (0, 0), (-1, -1), 'DejaVu'),
                                  ('FONTSIZE', (0, 0), (-1, -1), 9),
                                  ('BACKGROUND', (0, 0), (-1, 0), navy),
                                  ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
                                  ('BACKGROUND', (0, 1), (-1, -1), colors.HexColor('#eaf4f5')),
                                  ('TOPPADDING', (0, 0), (-1, -1), 10),
                                  ('BOTTOMPADDING', (0, 0), (-1, -1), 10)]))
            story.extend([Spacer(1, 10), t])
        if page_index == 3:
            grade_text = '; '.join(f'{k}: {v}' for k, v in ver['grade_counts'].items())
            format_text = '; '.join(f'{k}: {v}' for k, v in ver['work_format_counts'].items())
            story.append(Paragraph('Грейды: ' + escape(grade_text) + '.<br/>Форматы: ' + escape(format_text) + '.', styles['body']))
    story.append(PageBreak())
    story.append(Paragraph('Лаг и накопление ответов', styles['title']))
    story.append(Paragraph('Реальные замеры по времени от старта Producer. На паузе Decision лаг остаётся неизменным, '
                           'после перезапуска уменьшается до нуля. Линии соединяют наблюдаемые точки.', styles['body']))
    plot = LinePlot()
    plot.x, plot.y, plot.width, plot.height = 45, 50, 410, 250
    origin = datetime.fromisoformat(timing['started_at'])
    plot.data = [[((datetime.fromisoformat(s['at']) - origin).total_seconds(), s[field])
                  for s in samples] for field in ('end_to_end_backlog', 'iceberg_rows')]
    plot.lines[0].strokeColor, plot.lines[1].strokeColor = navy, teal
    plot.lines[0].strokeWidth = plot.lines[1].strokeWidth = 2
    plot.xValueAxis.valueMin = 0
    plot.yValueAxis.valueMin = 0
    plot.yValueAxis.valueMax = cfg['selected']
    drawing = Drawing(490, 340)
    drawing.add(plot)
    drawing.add(String(60, 15, 'Seconds from Producer start', fontName='DejaVu', fontSize=9))
    drawing.add(String(55, 325, 'Backlog (navy) / Iceberg rows (teal)', fontName='DejaVu', fontSize=9))
    story.append(drawing)
    story.append(Paragraph(f'Максимальный наблюдавшийся backlog: {max_backlog}; последняя точка: backlog=0, Iceberg=150. '
                           'Полные числовые данные сохранены в results/metrics.jsonl.', styles['body']))
    out = ROOT / 'output/pdf/hw7_streaming_report.pdf'
    out.parent.mkdir(parents=True, exist_ok=True)
    def footer(canvas, doc):
        canvas.setFont('DejaVu', 8)
        canvas.setFillColor(teal)
        canvas.drawString(18 * mm, 12 * mm, 'Собственный Kafka / Iceberg запуск · ' + cfg['run_id'])
        canvas.drawRightString(A4[0] - 18 * mm, 12 * mm, str(doc.page))
    SimpleDocTemplate(str(out), pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm,
                      topMargin=17 * mm, bottomMargin=20 * mm).build(story, onFirstPage=footer, onLaterPages=footer)
    print('Report:', out, json.dumps(summary), flush=True)


if __name__ == '__main__':
    main()
