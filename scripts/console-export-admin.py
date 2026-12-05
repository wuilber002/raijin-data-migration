#!/usr/bin/env python3
"""Explicit local CSV export quotas/admission. Never migrates or initializes files."""
import argparse
from dataclasses import fields
import json
import re
import sys

from sqlalchemy.exc import DBAPIError

from app import console_export_admin as admin,console_export_resources as resources
from app import console_export_jobs as jobs,console_export_store as files


def amount(raw):
    """Exact bytes/count; binary suffixes are optional, no float rounding."""
    match=re.fullmatch(r'([0-9]{1,19})(B|KiB|MiB|GiB|TiB)?',raw)
    if not match:raise argparse.ArgumentTypeError('Use a positive integer, optionally B/KiB/MiB/GiB/TiB')
    value=int(match[1])*1024**{'B':0,'KiB':1,'MiB':2,'GiB':3,'TiB':4,None:0}[match[2]]
    if not jobs._int(value,1):raise argparse.ArgumentTypeError('Value must fit a positive signed 64-bit integer')
    return value


def count(raw):
    if not re.fullmatch(r'[0-9]{1,19}',raw):raise argparse.ArgumentTypeError('Use an integer')
    value=int(raw)
    if not jobs._int(value):raise argparse.ArgumentTypeError('Value must fit a signed 64-bit integer')
    return value


def main(argv=None,*,engine=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=('status','configure','enable','disable'))
    parser.add_argument('--confirm',action='store_true')
    parser.add_argument('--expected-revision',type=count)
    names=[field.name for field in fields(resources.Policy)]
    for name in names:
        parser.add_argument('--'+name.replace('_','-'),dest=name,type=amount if name.endswith('_bytes') else count)
    options=parser.parse_args(argv)
    overrides={name:getattr(options,name) for name in names if getattr(options,name) is not None}
    if options.action=='status' and (options.confirm or options.expected_revision is not None or overrides):
        parser.error('status is read-only and accepts no mutation options')
    if options.action!='configure' and overrides:
        parser.error('quota options require configure')
    if options.action!='status' and not options.confirm:
        parser.error('changes require --confirm; nothing was modified')
    if any(value<1 for value in overrides.values()):parser.error('quotas must be positive')
    try:
        # Help/argument errors do not load the application engine or touch DB.
        if engine is None:
            from app.main import engine
        result=admin.status(engine) if options.action=='status' else admin.change(engine,options.action,
            overrides=overrides,expected_revision=options.expected_revision)
    except (jobs.Unavailable,files.Unavailable) as error:
        print(json.dumps(dict(state='UNAVAILABLE',code=str(error))),file=sys.stderr)
        return 2
    except DBAPIError:
        print(json.dumps(dict(state='UNAVAILABLE',code='EXPORT_ADMIN_DATABASE_UNAVAILABLE')),file=sys.stderr)
        return 2
    except Exception:
        # Never expose database URLs, credentials, key material or SQL params.
        print(json.dumps(dict(state='UNAVAILABLE',code='EXPORT_ADMIN_UNAVAILABLE')),file=sys.stderr)
        return 2
    print(json.dumps(result,sort_keys=True))
    return 0


if __name__=='__main__':
    raise SystemExit(main())
