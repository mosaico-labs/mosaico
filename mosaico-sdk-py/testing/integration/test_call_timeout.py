from mosaicolabs import Message, MosaicoClient, String

SEQUENCE_NAME = "test_call_timeout_sequence"


def test_requests_succeed_with_a_call_timeout(
    host, port, tls_cert_path, compression, api_key_manage
):
    with MosaicoClient.connect(
        host=host,
        port=port,
        tls_cert_path=tls_cert_path,
        api_key=api_key_manage,
        compression=compression,
        call_timeout=60,
    ) as client:
        with client.sequence_create(SEQUENCE_NAME, {}) as writer:
            topic_writer = writer.topic_create("/text", {}, String)
            assert topic_writer is not None
            topic_writer.push(Message(timestamp_ns=1, data=String(data="a")))

        try:
            assert client.sequence_exists(SEQUENCE_NAME)
            topic = client.topic_handler(SEQUENCE_NAME, "/text")
            assert topic is not None
            assert topic.ontology_schema is not None
            assert SEQUENCE_NAME in client.list_sequences()
        finally:
            client.sequence_delete(SEQUENCE_NAME)

        assert not client.sequence_exists(SEQUENCE_NAME)
