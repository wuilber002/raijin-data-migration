"""Summarize psql aligned output from measure-panel-wait.sql or the original watch."""
from collections import defaultdict
from datetime import datetime
from math import ceil
import sys

FAMILIES = ('operations', 'transfer-queue', 'active-operations',
            'discovery-queue', 'deep-audits', 'observability')
# This standalone tool also runs outside the installed Raijin container.
CONTRACT_VERSION = 2


def summarize(lines):
    panels = defaultdict(list)
    samples = {}
    gaps = set()
    previous = None
    start = None
    generation = first_version = last_version = None
    heartbeat_ages = {}
    for line in lines:
        fields = [field.strip() for field in line.split('|')]
        if '|' not in line or fields[0] == 'sampled_at':
            continue
        if len(fields) not in (8, 12, 14):
            raise ValueError('Formato de amostra inesperado')
        stamp, family, version, _, requested, wait, attempts, error = fields[:8]
        when = datetime.fromisoformat(stamp)
        if family not in FAMILIES or when.utcoffset() is None:
            raise ValueError('Painel ou horário inválido')
        if previous and (when < previous or (when-previous).total_seconds() > 20):
            gaps.add('INTERVAL')
        previous = when
        start = start or when
        if len(samples) >= 10000 and when not in samples:
            raise ValueError('Coleta muito longa')
        group = samples.setdefault(when, set())
        if family in group:
            raise ValueError('Amostra duplicada')
        group.add(family)
        if not version or int(version) < 0:
            gaps.add('SNAPSHOT')
        if bool(requested) != bool(wait) or (wait and int(wait) < 0):
            raise ValueError('Espera inconsistente')
        if len(fields) == 8:
            gaps.add('NO_CONTROL')
        else:
            current, value = fields[8], int(fields[9])
            if not current or value < 0:
                raise ValueError('Controle inválido')
            if generation is None:
                generation, first_version = current, value
            if (current != generation or (last_version is not None and value < last_version)
                    or (len(group) > 1 and value != last_version)):
                gaps.add('CONTROL_RESET')
            if fields[10] != 't' or fields[11] != 't':
                gaps.add('CONTROL_OR_GENERATION')
            if version and int(version) > value:
                gaps.add('FUTURE_SNAPSHOT')
            last_version = value
        if len(fields) != 14:
            gaps.add('NO_HEARTBEAT_OR_CONTRACT')
        else:
            age = int(fields[12])
            if heartbeat_ages.setdefault(when, age) != age or not 0 <= age <= 60:
                gaps.add('HEARTBEAT')
            if fields[13] != str(CONTRACT_VERSION):
                gaps.add('SNAPSHOT_CONTRACT')
        panels[family].append((version, int(wait) if wait else None, bool(error or int(attempts or 0))))
    if not panels:
        raise ValueError('Nenhuma amostra encontrada')
    duration = (previous - start).total_seconds()
    if duration < 600 or len(samples) < 60:
        gaps.add('SHORT_WINDOW')
    if any(len(group) != len(FAMILIES) for group in samples.values()):
        gaps.add('PARTIAL_SAMPLE')
    if first_version is not None and last_version == first_version:
        gaps.add('NO_OBSERVED_PROGRESS')
    print(f'janela_s={duration:.1f} coletas={len(samples)} controle={first_version}->{last_version}',
          'lacunas=' + (','.join(sorted(gaps)) or '-'))
    if heartbeat_ages:
        print(f'heartbeat_max_s={max(heartbeat_ages.values())}')
    print('painel amostras versões sem_snapshot sem_tarefa p95_pendente_s max_pendente_s pendente_acima_30s erro_ou_retry')
    for family, rows in sorted(panels.items()):
        waits = sorted(w for _, w, _ in rows if w is not None)
        print(family, len(rows), len({v for v, _, _ in rows if v}),
              sum(not v for v, _, _ in rows), len(rows) - len(waits),
              waits[ceil(.95 * len(waits)) - 1] if waits else '-',
              max(waits, default='-'), sum(w > 30 for w in waits), sum(e for _, _, e in rows))
    return not gaps


if __name__ == '__main__':
    try:
        sys.exit(0 if summarize(sys.stdin) else 3)
    except ValueError:
        sys.exit('Amostras ausentes ou inválidas.')
