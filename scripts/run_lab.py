"""Run actual Docker services and preserve commands, metrics and failure evidence.

Run once in a fresh project broker. Refuses to overwrite a completed experiment.
Only the de-hw7-streaming Compose project and its named workers are controlled.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / 'logs'
COMPOSE = ['docker', 'compose', '--profile', 'lab']


def now():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def run(command, log=None, check=True):
    print('>', ' '.join(command), flush=True)
    result = subprocess.run(command, cwd=ROOT, capture_output=True, encoding='utf-8', errors='replace')
    with (LOGS / 'commands.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(json.dumps({'at': now(), 'command': command, 'returncode': result.returncode}) + '\n')
    if log:
        (LOGS / log).write_text(result.stdout + result.stderr, encoding='utf-8')
    if result.returncode and check:
        print(result.stdout + result.stderr, flush=True)
        raise RuntimeError(f'Command failed ({result.returncode}): {command}')
    return result


def tool(*args, log=None):
    return run(COMPOSE + ['run', '--rm', '--no-deps', 'tools', '-m', 'streamlab.app', *args], log=log)


def sample(label):
    tool('metrics', log=f'metrics-{label}.log')
    samples = (ROOT / 'results/metrics.jsonl').read_text(encoding='utf-8').splitlines()
    data = json.loads(samples[-1])
    print('METRICS', label, json.dumps(data), flush=True)
    return data


def save(name, value):
    (ROOT / 'results' / name).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--base-image', default='python:3.12.12-slim-bookworm')
    args = parser.parse_args()
    if (ROOT / 'results/run_config.json').exists():
        raise SystemExit('Existing run found. Preserve its artifacts; use a fresh directory/broker for a new run.')
    for folder in ('logs', 'results', 'data', '.runtime'):
        (ROOT / folder).mkdir(exist_ok=True)
    os.environ['BASE_IMAGE'] = args.base_image
    run(COMPOSE + ['config'], log='compose-resolved.yaml')
    run(COMPOSE + ['build', 'tools'], log='build.log')
    run(COMPOSE + ['run', '--rm', '--no-deps', 'tools', '-m', 'unittest', 'discover', '-s', 'tests', '-v'], log='tests.log')
    run(COMPOSE + ['up', '-d', '--wait', 'kafka'], log='kafka-start.log')
    for topic in ('vacancies', 'answers'):
        run(COMPOSE + ['exec', '-T', 'kafka', 'kafka-topics', '--bootstrap-server', 'kafka:9092',
                       '--create', '--topic', topic, '--partitions', '1', '--replication-factor', '1',
                       '--config', 'retention.ms=604800000'], log=f'topic-{topic}.log')
    run(COMPOSE + ['exec', '-T', 'kafka', 'kafka-topics', '--bootstrap-server', 'kafka:9092', '--describe'],
        log='topics-describe.log')
    tool('prepare', log='prepare.log')
    cfg = json.loads((ROOT / 'results/run_config.json').read_text(encoding='utf-8'))
    run(COMPOSE + ['run', '-d', '--no-deps', '--name', 'de-hw7-sink', 'sink'], log='sink-start.log')
    run(COMPOSE + ['run', '-d', '--no-deps', '--name', 'de-hw7-decision-first', 'decision',
                   '-m', 'streamlab.app', 'decision', '--checkpoint-after', '75'], log='decision-first-start.log')
    started = now()
    start_clock = time.monotonic()
    tool('producer', log='producer.log')
    sample('after-producer')
    deadline = time.monotonic() + 600
    while not (ROOT / '.runtime/checkpoint.json').exists():
        if time.monotonic() > deadline:
            raise RuntimeError('Decision checkpoint timeout; inspect service logs')
        time.sleep(10)
        sample('progress')
    before = sample('before-kill')
    checkpoint = json.loads((ROOT / '.runtime/checkpoint.json').read_text(encoding='utf-8'))
    run(COMPOSE + ['exec', '-T', 'kafka', 'kafka-consumer-groups', '--bootstrap-server', 'kafka:9092',
                   '--describe', '--group', cfg['decision_group']], log='group-before-kill.log')
    run(['docker', 'kill', '--signal', 'KILL', 'de-hw7-decision-first'], log='decision-kill.log')
    stopped_at, stopped_clock = now(), time.monotonic()
    run(['docker', 'inspect', '--format', '{{json .State}}', 'de-hw7-decision-first'], log='decision-killed-state.json')
    run(['docker', 'logs', 'de-hw7-decision-first'], log='decision-first.jsonl')
    # Sample during the mandatory two-minute outage; no generated/estimated metrics.
    while time.monotonic() - stopped_clock < 120:
        time.sleep(min(20, max(0, 120 - (time.monotonic() - stopped_clock))))
        sample('outage')
    outage_seconds = time.monotonic() - stopped_clock
    restarted_at = now()
    run(COMPOSE + ['run', '-d', '--no-deps', '--name', 'de-hw7-decision-resumed', 'decision'],
        log='decision-resume-start.log')
    sample('after-restart')
    deadline = time.monotonic() + 600
    while True:
        time.sleep(10)
        state = sample('resumed')
        if state['iceberg_rows'] == cfg['selected'] and state['answers']['lag'] == 0 and state['vacancies']['lag'] == 0:
            break
        if time.monotonic() > deadline:
            raise RuntimeError('Completion timeout; inspect service logs')
    finished_at, elapsed = now(), time.monotonic() - start_clock
    run(['docker', 'stop', '-t', '20', 'de-hw7-decision-resumed', 'de-hw7-sink'], log='workers-stop.log')
    run(['docker', 'logs', 'de-hw7-decision-resumed'], log='decision-resumed.jsonl')
    run(['docker', 'logs', 'de-hw7-sink'], log='sink.jsonl')
    run(COMPOSE + ['exec', '-T', 'kafka', 'kafka-consumer-groups', '--bootstrap-server', 'kafka:9092',
                   '--describe', '--group', cfg['decision_group']], log='group-final.log')
    # Deliberately replay every answer with a fresh group to test sink idempotence.
    tool('sink', '--group', f"hw7-replay-{cfg['run_id']}", '--max-messages', str(cfg['selected']), log='sink-replay.jsonl')
    tool('verify', log='verification.log')
    resumed_events = [json.loads(line) for line in (LOGS / 'decision-resumed.jsonl').read_text(encoding='utf-8').splitlines()
                      if line.startswith('{')]
    first = next(event for event in resumed_events if event['event'] == 'processing')
    failure = {'checkpoint': checkpoint, 'before_kill': before, 'stopped_at': stopped_at,
               'restarted_at': restarted_at, 'outage_seconds': outage_seconds,
               'first_resumed_offset': first['offset'],
               'resumed_at_committed_offset': first['offset'] == checkpoint['committed_offset']}
    save('failure_test.json', failure)
    if not failure['resumed_at_committed_offset']:
        raise RuntimeError('Restart did not resume at the committed offset')
    save('timing.json', {'started_at': started, 'finished_at': finished_at, 'elapsed_seconds': elapsed,
                         'outage_seconds': outage_seconds, 'vacancies_per_minute_wall': cfg['selected'] * 60 / elapsed,
                         'vacancies_per_minute_excluding_outage': cfg['selected'] * 60 / (elapsed - outage_seconds)})
    run(COMPOSE + ['logs', '--no-color', 'kafka'], log='kafka.log')
    run(COMPOSE + ['ps', '-a'], log='compose-final-state.log')
    print('COMPLETE: verified real Kafka -> regex -> Iceberg, recovery and replay.', flush=True)


if __name__ == '__main__':
    main()
