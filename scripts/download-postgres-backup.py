#!/usr/bin/env python3
"""Read-only download using instance principal; no application DB required."""
import argparse
from pathlib import Path
import re
import sys

from app import backup_oci_identity, backup_oci_transfer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--region', required=True)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--object', required=True)
    parser.add_argument('--output-id', required=True)
    args = parser.parse_args()
    if not re.fullmatch('[0-9a-f]{32}', args.output_id):
        parser.error('invalid output id')
    try:
        _, client = backup_oci_identity.instance_client(args.region)
        namespace = client.get_namespace().data
        if not isinstance(namespace, str) or not namespace:
            raise ValueError('namespace unavailable')
        target = Path('/run/raijin-backup-recovery') / (args.output_id + '.dump')
        result = backup_oci_transfer.download_verified(client, namespace, args.bucket, args.object, target)
        evidence = f'sha256={result.sha256}' if result.sha256 else f'crc32c={result.crc32c}'
        print(f'VERIFIED size={result.size} {evidence}')
        return 0
    except Exception as error:
        print('BACKUP_DOWNLOAD_ERROR ' + type(error).__name__, file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
