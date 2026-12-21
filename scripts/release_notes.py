"""Release trailers from the installed Git range; also used by pre-push and CI."""
import argparse
import re
import subprocess
import sys


def git(root, *args):
    return subprocess.check_output(['git', '-C', str(root), *args], stderr=subprocess.DEVNULL)


def records(root, base, target):
    # Never expose arbitrary commit bodies, signatures or unrelated trailers.
    fmt = '%H%x00%P%x00%(trailers:only,unfold)'
    raw = git(root, 'log', '-z', '--format=' + fmt, base + '..' + target)
    fields = raw.decode('utf-8', errors='replace').split('\0')
    if fields.pop() or len(fields) % 3:
        raise ValueError('Invalid Git log')
    for index in range(0, len(fields), 3):
        revision, parents, trailers = fields[index:index+3]
        if not re.fullmatch('[0-9a-f]{40}', revision):
            raise ValueError('Invalid revision')
        yield revision, len(parents.split()) > 1, trailers


def parse(trailers):
    values = {}
    for line in trailers.splitlines():
        key, _, value = line.partition(':')
        key = key.lower()
        if key not in ('release-title', 'release-note', 'release-skip'):
            continue
        if key in values or not value.strip():
            raise ValueError('Campo vazio ou repetido: ' + key)
        values[key] = value.strip()
    if values == {'release-skip': 'true'}:
        return {'release_skip': True}
    if set(values) != {'release-title', 'release-note'}:
        raise ValueError('Informe Release-Title e Release-Note.')
    title, description = values['release-title'], values['release-note']
    if len(title) > 120 or len(description) > 600:
        raise ValueError('Limites: título 120, descrição 600 caracteres.')
    return {'release_note': dict(title=title, description=description)}


def technical(root, revision):
    paths = git(root, 'diff-tree', '--root', '--no-commit-id', '--no-renames',
                '--name-only', '-r', '-z', revision).split(b'\0')
    return all(path.startswith((b'docs/', b'tests/', b'operacional/plan/'))
               or path in (b'README.md', b'LICENSE', b'app/static/release-notes.json')
               for path in paths if path)


def notes(root, base, target, strict=False):
    result = {}
    errors = []
    for revision, merge, trailers in records(root, base, target):
        try:
            if merge and not re.search(r'^release-', trailers, re.I | re.M):
                result[revision] = {'release_skip': True}
                continue
            entry = parse(trailers)
            if entry.get('release_skip') and not technical(root, revision):
                raise ValueError('Release-Skip só é permitido para documentação e testes.')
            result[revision] = entry
        except ValueError as exc:
            if strict:
                errors.append(revision[:12] + ': ' + str(exc))
    if errors:
        raise ValueError('\n'.join(errors))
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('base')
    parser.add_argument('target', nargs='?', default='HEAD')
    args = parser.parse_args()
    try:
        notes('.', args.base, args.target, strict=True)
    except (ValueError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
