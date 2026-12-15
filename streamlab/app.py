import argparse
import csv
import hashlib
import json
import os
import signal
import sqlite3
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from jsonschema import Draft202012Validator, FormatChecker
from pyiceberg.catalog import load_catalog

from .core import ANSWER_FIELDS, MODEL, decide, select_vacancies, unseen_answers

ROOT = Path('/work') if Path('/work').exists() else Path(__file__).resolve().parents[1]
BOOTSTRAP = os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9092')
ARROW_SCHEMA = pa.schema([pa.field('vacancy_id', pa.int64())] +
                         [pa.field(name, pa.string()) for name in ANSWER_FIELDS[1:]])
STOP = False


def now():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')
    temporary.replace(path)


def event(kind, **fields):
    print(json.dumps({'at': now(), 'event': kind, **fields}, ensure_ascii=False), flush=True)


def config():
    return json.loads((ROOT / 'results/run_config.json').read_text(encoding='utf-8'))


def catalog():
    return load_catalog('lake', type='sql', uri='sqlite:////app/lakehouse/catalog.db?timeout=60',
                        warehouse='file:///app/lakehouse/warehouse')


def validator(topic):
    schema = json.loads((ROOT / f'schemas/{topic}.schema.json').read_text(encoding='utf-8'))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def consumer(group):
    return Consumer({'bootstrap.servers': BOOTSTRAP, 'group.id': group,
                     'auto.offset.reset': 'earliest', 'enable.auto.commit': False,
                     'enable.auto.offset.store': False, 'max.poll.interval.ms': 300000,
                     'session.timeout.ms': 10000})


def producer_client():
    return Producer({'bootstrap.servers': BOOTSTRAP, 'enable.idempotence': True,
                     'acks': 'all', 'delivery.timeout.ms': 60000})


def send(client, topic, row):
    errors = []
    client.produce(topic, key=str(row['vacancy_id']), value=json.dumps(row, ensure_ascii=False).encode(),
                   on_delivery=lambda error, message: errors.append(error) if error else None)
    if client.flush(65) or errors:
        raise RuntimeError(f'Kafka delivery failed: {errors}')


def prepare(args):
    c = catalog()
    silver = c.load_table('silver.vacancies')
    rows = silver.scan(selected_fields=('vacancy_id', 'name', 'description', 'published_at')).to_arrow().to_pylist()
    selected = select_vacancies(rows, args.count)
    run = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    cfg = {'run_id': run, 'decision_group': f'hw7-decision-{run}', 'sink_group': f'hw7-sink-{run}',
           'table': f'streaming.answers_{run.lower()}', 'source_table': 'silver.vacancies',
           'source_snapshot_id': silver.current_snapshot().snapshot_id,
           'source_rows': len(rows), 'selected': len(selected), 'regex_delay_seconds': 1.5,
           'selected_at': now(), 'source_catalog': 'lake', 'model': MODEL}
    save(ROOT / 'data/selected_vacancies.json', selected)
    cfg['selection_sha256'] = hashlib.sha256((ROOT / 'data/selected_vacancies.json').read_bytes()).hexdigest()
    c.create_namespace_if_not_exists('streaming')
    c.create_table(cfg['table'], schema=ARROW_SCHEMA, properties={'format-version': '2'})
    save(ROOT / 'results/run_config.json', cfg)
    event('prepared', **cfg)


def produce(args):
    cfg = config()
    rows = json.loads((ROOT / 'data/selected_vacancies.json').read_text(encoding='utf-8'))
    check, client = validator('vacancies'), producer_client()
    started = time.monotonic()
    for index, row in enumerate(rows, 1):
        message = {key: row[key] for key in ('vacancy_id', 'name', 'description')}
        message['sent_at'] = now()
        check.validate(message)
        send(client, 'vacancies', message)
        event('sent', count=index, vacancy_id=row['vacancy_id'])
    save(ROOT / 'results/producer.json', {'sent': len(rows), 'elapsed_seconds': time.monotonic() - started,
                                         'finished_at': now(), 'run_id': cfg['run_id']})


def decision(args):
    cfg = config()
    c, p = consumer(cfg['decision_group']), producer_client()
    check_in, check_out = validator('vacancies'), validator('answers')
    processed = 0

    def assigned(client, partitions):
        event('assigned', committed=[{'partition': x.partition, 'offset': x.offset}
                                     for x in client.committed(partitions, timeout=15)])

    c.subscribe(['vacancies'], on_assign=assigned)
    event('decision_started', group=cfg['decision_group'], delay_seconds=cfg['regex_delay_seconds'])
    try:
        while not STOP:
            message = c.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            row = json.loads(message.value())
            check_in.validate(row)
            event('processing', vacancy_id=row['vacancy_id'], offset=message.offset())
            time.sleep(cfg['regex_delay_seconds'])
            answer = {'vacancy_id': row['vacancy_id'], **decide(row['name'], row['description']),
                      'model': MODEL, 'answered_at': now()}
            check_out.validate(answer)
            send(p, 'answers', answer)
            # Acknowledged output first, input commit second: at least once.
            c.commit(message=message, asynchronous=False)
            processed += 1
            event('answered', count=processed, offset=message.offset(), next_offset=message.offset() + 1,
                  **answer)
            if processed == args.checkpoint_after:
                save(ROOT / '.runtime/checkpoint.json', {'committed_offset': message.offset() + 1,
                     'processed': processed, 'at': now(), 'partition': message.partition()})
                event('checkpoint_waiting', committed_offset=message.offset() + 1)
                # The lab driver sends SIGKILL here, then waits 120 seconds.
                while not STOP:
                    time.sleep(1)
    finally:
        c.close()


def append_unique(table, answers):
    table.refresh()
    existing = table.scan(selected_fields=('vacancy_id',)).to_arrow().column('vacancy_id').to_pylist()
    fresh = unseen_answers(answers, existing)
    if fresh:
        table.append(pa.Table.from_pylist(fresh, schema=ARROW_SCHEMA))
    return len(fresh)


def sink(args):
    cfg = config()
    group = args.group or cfg['sink_group']
    c, table, check = consumer(group), catalog().load_table(cfg['table']), validator('answers')
    c.subscribe(['answers'])
    pending, received, inserted = [], 0, 0
    last_flush = time.monotonic()

    def flush():
        nonlocal pending, inserted, last_flush
        if pending:
            rows = [row for message, row in pending]
            added = append_unique(table, rows)
            inserted += added
            # Single partition, sequential processing; commit only after Iceberg commit.
            c.commit(message=pending[-1][0], asynchronous=False)
            event('sink_committed', received=received, inserted_total=inserted, inserted=added,
                  duplicates=len(rows) - added, next_offset=pending[-1][0].offset() + 1)
            pending = []
        last_flush = time.monotonic()

    event('sink_started', group=group, table=cfg['table'])
    try:
        while not STOP:
            message = c.poll(0.5)
            if message is not None:
                if message.error():
                    raise KafkaException(message.error())
                row = json.loads(message.value())
                check.validate(row)
                pending.append((message, row))
                received += 1
            if len(pending) >= 10 or time.monotonic() - last_flush >= 5:
                flush()
            if args.max_messages and received >= args.max_messages:
                flush()
                break
        flush()
    finally:
        c.close()
    event('sink_finished', received=received, inserted=inserted, duplicates=received - inserted)


def snapshot():
    cfg = config()
    c = consumer(f"hw7-monitor-{cfg['run_id']}")
    try:
        states = {}
        for topic, group in [('vacancies', cfg['decision_group']), ('answers', cfg['sink_group'])]:
            reader = consumer(group)
            try:
                partition = TopicPartition(topic, 0)
                low, high = c.get_watermark_offsets(partition, timeout=15, cached=False)
                committed = reader.committed([partition], timeout=15)[0].offset
                committed = max(0, committed)
                states[topic] = {'end_offset': high, 'committed_offset': committed, 'lag': high - committed}
            finally:
                reader.close()
        table = catalog().load_table(cfg['table'])
        rows = table.scan(selected_fields=('vacancy_id',)).to_arrow().num_rows
        return {'at': now(), 'vacancies': states['vacancies'], 'answers': states['answers'],
                'iceberg_rows': rows, 'end_to_end_backlog': states['vacancies']['end_offset'] - rows}
    finally:
        c.close()


def metrics(args):
    result = snapshot()
    with (ROOT / 'results/metrics.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(json.dumps(result, ensure_ascii=False) + '\n')
    event('metrics', **result)


def verify(args):
    cfg = config()
    c = catalog()
    table = c.load_table(cfg['table'])
    rows = table.scan().to_arrow().to_pylist()
    selected = json.loads((ROOT / 'data/selected_vacancies.json').read_text(encoding='utf-8'))
    source = c.load_table('silver.vacancies')
    source_rows = source.scan(snapshot_id=cfg['source_snapshot_id'],
                              selected_fields=('vacancy_id', 'name', 'description', 'published_at')).to_arrow().to_pylist()
    # Independent SQL oracle for the selection rules (not a call to the selector).
    with sqlite3.connect(':memory:') as oracle:
        oracle.execute('CREATE TABLE vacancies(vacancy_id INTEGER, name TEXT, description TEXT, published_at TEXT)')
        oracle.executemany('INSERT INTO vacancies VALUES (?, ?, ?, ?)',
                           [(int(r['vacancy_id']), r['name'], r['description'], r['published_at'].isoformat())
                            for r in source_rows])
        oracle.row_factory = sqlite3.Row
        expected = [dict(r) for r in oracle.execute('''
            SELECT vacancy_id, name, description, published_at FROM (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY description ORDER BY published_at DESC, vacancy_id DESC) AS position
                FROM vacancies
            ) WHERE position = 1 ORDER BY published_at DESC, vacancy_id DESC LIMIT ?
        ''', (cfg['selected'],))]
    wanted = {r['vacancy_id'] for r in selected}
    counts = Counter(r['vacancy_id'] for r in rows)
    check = validator('answers')
    for row in rows:
        check.validate(row)
    final = snapshot()
    checks = {'selection_matches_silver': selected == expected,
              'selection_hash_matches': cfg['selection_sha256'] == hashlib.sha256((ROOT / 'data/selected_vacancies.json').read_bytes()).hexdigest(),
              'minimum_150': len(rows) >= 150, 'count_matches': len(rows) == len(selected),
              'no_missing': not (wanted - counts.keys()), 'no_unexpected': not (counts.keys() - wanted),
              'no_duplicates': all(n == 1 for n in counts.values()),
              'matching_columns': table.schema().column_names == ANSWER_FIELDS,
              'valid_answer_schemas': True,
              'decision_lag_zero': final['vacancies']['lag'] == 0,
              'sink_lag_zero': final['answers']['lag'] == 0,
              'source_snapshot_unchanged': source.current_snapshot().snapshot_id == cfg['source_snapshot_id']}
    with (ROOT / 'results/answers.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=ANSWER_FIELDS)
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda row: row['vacancy_id'], reverse=True))
    save(ROOT / 'results/answers.json', sorted(rows, key=lambda row: row['vacancy_id'], reverse=True))
    result = {'passed': all(checks.values()), 'checks': checks, 'rows': len(rows),
              'missing': sorted(wanted - counts.keys()), 'unexpected': sorted(counts.keys() - wanted),
              'duplicates': {str(k): v for k, v in counts.items() if v > 1}, 'final_metrics': final,
              'grade_counts': dict(Counter(r['grade'] for r in rows)),
              'work_format_counts': dict(Counter(r['work_format'] for r in rows)),
              'table': cfg['table'], 'snapshot_id': table.current_snapshot().snapshot_id}
    save(ROOT / 'results/verification.json', result)
    event('verification', **result)
    if not result['passed']:
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description='HW7 Kafka → regex → Iceberg')
    sub = parser.add_subparsers(dest='command', required=True)
    p = sub.add_parser('prepare')
    p.add_argument('--count', type=int, default=150)
    sub.add_parser('producer')
    d = sub.add_parser('decision')
    d.add_argument('--checkpoint-after', type=int, default=0)
    s = sub.add_parser('sink')
    s.add_argument('--max-messages', type=int, default=0)
    s.add_argument('--group')
    sub.add_parser('metrics')
    sub.add_parser('verify')
    args = parser.parse_args()
    def stop(signum, frame):
        global STOP
        STOP = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    {'prepare': prepare, 'producer': produce, 'decision': decision, 'sink': sink,
     'metrics': metrics, 'verify': verify}[args.command](args)


if __name__ == '__main__':
    main()
