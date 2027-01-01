"""Idempotent, conditional empty-object delivery under a fresh Express gate."""
from app.express_window_reservation import WindowUnavailable


def deliver(window, client, namespace, bucket, key, metadata, content_type, checksum, upload):
    import oci
    if any(value is not None for value in upload):
        raise WindowUnavailable('SCOPE_CHANGED')
    route = (namespace, bucket, key)
    window.check_unresolved()
    window.before_create_call(None, 1)
    from app.raiju_ownership import fence
    verify = fence()
    verify()
    try:
        client.put_object(*route, b'', content_length=0, content_type=content_type,
            if_none_match='*', opc_meta=metadata, opc_checksum_algorithm='SHA256',
            opc_content_sha256=checksum, retry_strategy=oci.retry.NoneRetryStrategy())
    except oci.exceptions.ServiceError as error:
        if error.status != 412:
            raise
    # A crash after acceptance can leave only the destination as evidence.
    verify()
    headers = {k.lower(): v for k, v in client.head_object(*route).headers.items()}
    if (str(headers.get('content-length')) != '0' or not headers.get('etag')
            or any(headers.get('opc-meta-' + name) != metadata[name]
                   for name in ('raijin-object-id', 'raijin-source-etag'))
            or headers.get('opc-content-sha256', checksum) != checksum):
        raise RuntimeError('Empty Express destination evidence mismatch')
    window.check_unresolved()
