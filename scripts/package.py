"""Package tracked project artifacts and write SHA-256 without runtime data/secrets."""
import hashlib
import json
from pathlib import Path
import subprocess
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def main():
    result = json.loads((ROOT / 'results/verification.json').read_text(encoding='utf-8'))
    if not result['passed']:
        raise SystemExit('Verification must pass before packaging')
    names = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')
    names = [name for name in names if name and name != 'output/SHA256SUMS.txt']
    entries = []
    for name in sorted(names):
        file = ROOT / name
        entries.append(f'{hashlib.sha256(file.read_bytes()).hexdigest()}  {name}')
    checksums = ROOT / 'output/SHA256SUMS.txt'
    checksums.write_text('\n'.join(entries) + '\n', encoding='utf-8')
    out = ROOT / 'output/hw7_streaming_submission.zip'
    with zipfile.ZipFile(out, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for name in names + ['output/SHA256SUMS.txt']:
            archive.write(ROOT / name, 'vacancy-streaming/' + name)
    print(json.dumps({'archive': str(out), 'bytes': out.stat().st_size,
                      'sha256': hashlib.sha256(out.read_bytes()).hexdigest(), 'files': len(names) + 1}))


if __name__ == '__main__':
    main()
