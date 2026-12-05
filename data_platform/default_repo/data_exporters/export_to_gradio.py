"""
Streaming Sink: export_to_gradio.

Exports enriched real-time events to the 'nba_gold_events' Kafka topic.
This topic is consumed by the Gradio App for live updates.
"""

from mage_ai.streaming.sinks.base_python import BasePythonSink
from kafka import KafkaProducer
import json
import os
from typing import List, Dict

if "streaming_sink" not in globals():
    from mage_ai.data_preparation.decorators import streaming_sink


@streaming_sink
class RedpandaGoldSink(BasePythonSink):
    """
    Kafka Sink for sending events to the UI.
    Uses 'nba_gold_events' topic.
    """

    def init_client(self):
        self.topic = "nba_gold_events"
        self.producer = KafkaProducer(
            bootstrap_servers=[
                os.getenv("REDPANDA_SERVER")
                or os.getenv("REDPANDA_BOOTSTRAP")
                or "redpanda:9092"
            ],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks=1,
        )

    def batch_write(self, messages: List[Dict]):
        if not messages:
            print("No hay mensajes para escribir.")
            return

        failed = 0
        for msg in messages:
            try:
                self.producer.send(self.topic, value=msg)
            except Exception as e:
                failed += 1
                print(f"ERROR enviando mensaje: {e}")

        self.producer.flush()
        print(
            f"Redpanda: {len(messages) - failed}/{len(messages)} mensajes enviados "
            f"a '{self.topic}' ({failed} fallidos)."
        )

    def close(self):
        if hasattr(self, "producer"):
            self.producer.close()
