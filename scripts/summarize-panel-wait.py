"""Summarize psql aligned output from measure-panel-wait.sql or the original watch."""
from collections import defaultdict
from math import ceil
import sys


def summarize(lines):
    panels = defaultdict(list)
    for line in lines:
        fields = [field.strip() for field in line.split('|')]
        if len(fields) != 8 or ':' not in fields[0]:
            continue
        _, family, version, _, requested, wait, attempts, error = fields
        panels[family].append((version, int(wait) if wait else None, bool(error or int(attempts or 0))))
    if not panels:
        raise ValueError('Nenhuma amostra encontrada')
    print('painel amostras versões sem_snapshot sem_tarefa p95_pendente_s max_pendente_s pendente_acima_30s erro_ou_retry')
    for family, rows in sorted(panels.items()):
        waits = sorted(w for _, w, _ in rows if w is not None)
        print(family, len(rows), len({v for v, _, _ in rows if v}),
              sum(not v for v, _, _ in rows), len(rows) - len(waits),
              waits[ceil(.95 * len(waits)) - 1] if waits else '-',
              max(waits, default='-'), sum(w > 30 for w in waits), sum(e for _, _, e in rows))


if __name__ == '__main__':
    summarize(sys.stdin)
