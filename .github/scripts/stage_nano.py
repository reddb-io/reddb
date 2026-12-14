"""Serve up to three verified stable Nano images from the Pages origin."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile


def stage(archive, version, destination):
    manifest = archive.with_name(archive.name + '.sha256')
    if not manifest.exists():
        manifest = archive.with_name('SHA256SUMS')
    matches = [line for line in manifest.read_text().splitlines() if line.endswith('  ' + archive.name)]
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    if matches != [f'{digest}  {archive.name}']:
        raise ValueError('archive checksum mismatch')
    with tarfile.open(archive, 'r:gz') as package:
        entry = package.getmember('build/reddb-mcu-nano-esp32.bin')
        if not entry.isfile() or entry.size != 16 * 1024 * 1024:
            raise ValueError('expected a 16 MiB flash image')
        image = package.extractfile(entry).read()
    # ESP image magic and ESP32-S3 chip ID in both the bootloader and app.
    for offset in (0, 0x10000):
        if image[offset] != 0xe9 or image[offset + 12:offset + 14] != b'\x09\x00':
            raise ValueError('wrong target')
    if f'REDB_MCU_VERSION {version}\n'.encode() not in image[0x10000:0x410000]:
        raise ValueError('version mismatch')
    (destination / f'{version}.bin').write_bytes(image)
    return {'version': version, 'sha256': hashlib.sha256(image).hexdigest(),
            # The ESP ROM uses MD5 for flash readback only.
            'md5': hashlib.md5(image, usedforsecurity=False).hexdigest()}


def main():
    destination = Path('dist/docs/guide/nano-esp32')
    if not (destination / 'index.html').exists():
        return
    repo = os.environ['GITHUB_REPOSITORY']
    releases = json.loads(subprocess.check_output(['gh', 'api', f'repos/{repo}/releases?per_page=30']))
    images = []
    for release in releases:
        tag = release['tag_name']
        if release['draft'] or release['prerelease'] or not re.fullmatch(r'v\d+\.\d+\.\d+', tag):
            continue
        name = f'reddb-nano-esp32-{tag[1:]}.tar.gz'
        assets = {asset['name'] for asset in release['assets']}
        manifest = name + '.sha256' if name + '.sha256' in assets else 'SHA256SUMS'
        if not {name, manifest} <= assets:
            continue
        try:
            with tempfile.TemporaryDirectory() as tmp:
                subprocess.run(['gh', 'release', 'download', tag, '-R', repo, '-D', tmp,
                                '-p', name, '-p', manifest], check=True, timeout=30)
                images.append(stage(Path(tmp) / name, tag[1:], destination))
        except (OSError, EOFError, subprocess.SubprocessError, ValueError, KeyError, tarfile.TarError) as error:
            print(f'::warning::Skipping Nano firmware {tag} ({error})')
        if len(images) == 3:
            break
    (destination / 'firmware.json').write_text(json.dumps(images) + '\n')


if __name__ == '__main__':
    main()
