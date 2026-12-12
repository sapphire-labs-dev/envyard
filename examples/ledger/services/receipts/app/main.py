"""receipts issues a receipt for each request: it reads and writes Protobuf messages with a Schema Registry."""

import os
import signal
import uuid

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.protobuf import ProtobufDeserializer, ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from receipts_pb2 import EMAIL, ReceiptIssued, ReceiptRequested

running = True


def stop(*_):
    global running
    running = False


def issue(request: ReceiptRequested) -> ReceiptIssued:
    receipt = ReceiptIssued(
        receipt_id=uuid.uuid4().hex,
        payment_id=request.payment_id,
        total_cents=sum(line.quantity * line.unit_cents for line in request.lines),
        channel=request.channel,
        paid_at=request.paid_at,
    )
    if request.channel == EMAIL:
        receipt.sent_to = request.email
    return receipt


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    brokers = os.environ["KAFKA_BROKERS"]
    registry = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]})
    read = ProtobufDeserializer(ReceiptRequested, {"use.deprecated.format": False})
    write = ProtobufSerializer(ReceiptIssued, registry, {"use.deprecated.format": False})

    producer = Producer({"bootstrap.servers": brokers})
    consumer = Consumer({"bootstrap.servers": brokers, "group.id": "receipts", "auto.offset.reset": "earliest"})
    consumer.subscribe(["receipt-requested"])
    try:
        while running:
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                print("kafka:", message.error())
                continue
            try:
                request = read(message.value(), SerializationContext(message.topic(), MessageField.VALUE))
                value = write(issue(request), SerializationContext("receipt-issued", MessageField.VALUE))
                producer.produce("receipt-issued", key=request.payment_id, value=value)
                producer.flush()
            except Exception as error:  # a bad message must not stop the others
                print(f"message at offset {message.offset()}:", error)
    finally:
        consumer.close()  # leaves the group


if __name__ == "__main__":
    main()
