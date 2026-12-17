import json
import unittest
from unittest.mock import Mock, patch

import main


class ConsumerTests(unittest.TestCase):
    @patch.object(main, "collection")
    def test_bad_records_do_not_prevent_later_events(self, collection):
        for value in [b"bad data", b"null", b"[]", b'{"api": false}']:
            main.store_measurement(value)
        main.store_measurement(json.dumps(dict(api="demo", response_time=100, status=-1, timestamp=1)))
        collection.insert_one.assert_called_once_with(
            dict(api="demo", response_time=100, status=-1, timestamp=1, anomaly=-1, reason="timeout"))

    @patch.object(main, "KafkaConsumer")
    def test_consumer_reconnects_and_clears_readiness_on_exit(self, factory):
        stop = Mock()
        stop.is_set.side_effect = [False, False, False, True, True]
        consumer = Mock()
        consumer.poll.return_value = {}
        factory.side_effect = [RuntimeError("test broker unavailable"), consumer]
        with self.assertLogs(main.logger, level="ERROR"):
            main.process_kafka_messages(stop)
        self.assertEqual(factory.call_count, 2)
        consumer.close.assert_called_once()
        self.assertEqual(main.health_check()["status"], "degraded")
