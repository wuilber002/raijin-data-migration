"""Split optional worker timings from the host's already redacted log stream."""
import re
import shutil
import tempfile
from contextlib import ExitStack

# One settings switch currently controls both emitters in real_worker.
PROCESSES = {
    "app": ("Aplicação / API", None, None),
    "controller": ("Raikō::Shin — Controle", "raiju_transfer_timing_enabled", b"RAIJIN_REPLAN_TIMING"),
    "restore": ("Raikō::Sei — Restore", None, None),
    "discovery": ("Raikō::Kō — Discovery", None, None),
    "audit": ("Raikō::Kai — Auditoria", None, None),
    "statistics": ("Raikō::Kei — Estatísticas", None, None),
    "transfer": ("Raiju — Transferência", "raiju_transfer_timing_enabled", b"RAIJU_TRANSFER_TIMING"),
    "runtime": ("Runtime da VM", None, None),
}
LABELS = {marker: key for key, (_, _, marker) in PROCESSES.items() if marker}
# Both Podman --timestamps and journalctl --output=short-iso are collected.
LINE = re.compile(rb"^(?:\d{4}-\d\d-\d\dT\S+\s+(?:\S+\s+\S+:\s+)?)?("
                  + b"|".join(map(re.escape, LABELS)) + rb")\s+\{")
BLOCK = 128 * 1024


def processes(settings):
    return [dict(id=key, name=name, active=bool(flag and getattr(settings, flag, False)))
            for key, (name, flag, _) in PROCESSES.items()]


def write_logs(bundle, log_path, selected):
    """One pass. Bound even a single oversized log line; keep the host snapshot untouched."""
    counts = dict.fromkeys(selected, 0)
    with ExitStack() as stack:
        outputs = {key: stack.enter_context(tempfile.SpooledTemporaryFile(
            max_size=BLOCK, dir=log_path.parent)) for key in counts}
        with log_path.open('rb') as source, bundle.open('application-log.txt', 'w', force_zip64=True) as logs:
            target = logs
            at_start = True
            while part := source.readline(BLOCK):
                if at_start:
                    match = LINE.match(part)
                    if match:
                        key = LABELS[match[1]]
                        target = outputs.get(key)
                        if target is not None:
                            counts[key] += 1
                    else:
                        target = logs
                if target is not None:
                    target.write(part)
                at_start = part.endswith(b'\n')
        for key, stream in outputs.items():
            if counts[key]:
                stream.seek(0)
                with bundle.open(f'telemetry/{key}.log', 'w', force_zip64=True) as dest:
                    shutil.copyfileobj(stream, dest, BLOCK)
    return counts
