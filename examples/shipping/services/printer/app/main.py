"""printer reads the labels to print from SQS and tells, in a FIFO queue, what it printed."""
import json
import os
import signal
import sys

import boto3

signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
sqs = boto3.client("sqs")
labels, printed = os.environ["LABELS_QUEUE"], os.environ["PRINTED_QUEUE"]

while True:
    answer = sqs.receive_message(QueueUrl=labels, WaitTimeSeconds=10, MaxNumberOfMessages=10)
    for message in answer.get("Messages", []):
        order = json.loads(message["Body"])
        result = {"orderId": order["orderId"], "printed": order["parcels"]}
        sqs.send_message_batch(QueueUrl=printed, Entries=[{
            "Id": "1", "MessageBody": json.dumps(result), "MessageGroupId": order["orderId"],
            "MessageDeduplicationId": message["MessageId"],
        }])
        sqs.delete_message(QueueUrl=labels, ReceiptHandle=message["ReceiptHandle"])
