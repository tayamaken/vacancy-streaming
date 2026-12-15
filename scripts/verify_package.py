"""Verify every archive member against the packaged SHA-256 manifest."""
import csv
import hashlib
import io
import json
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def main():
    with zipfile.ZipFile(ROOT / 'output/hw7_streaming_submission.zip') as archive:
        assert archive.testzip() is None
        prefix = 'vacancy-streaming/'
        manifest = archive.read(prefix + 'output/SHA256SUMS.txt').decode('utf-8').splitlines()
        for line in manifest:
            expected, name = line.split('  ', 1)
            assert hashlib.sha256(archive.read(prefix + name)).hexdigest() == expected, name
        rows = list(csv.DictReader(io.StringIO(archive.read(prefix + 'results/answers.csv').decode('utf-8-sig'))))
        assert len(rows) == 150 and len({row['vacancy_id'] for row in rows}) == 150
        verification = json.loads(archive.read(prefix + 'results/verification.json'))
        assert verification['passed']
    print(f'Archive verified: {len(manifest)} SHA-256 entries; 150 unique exported vacancy IDs.')


if __name__ == '__main__':
    main()
