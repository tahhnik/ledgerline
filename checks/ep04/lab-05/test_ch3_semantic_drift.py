"""Chapter 3 checks: the feature is right for release 2.4 and wrong for 2.5, with no error."""
from __future__ import annotations

import pytest

from consume_compat import make_reader
from evolve_schema import release_v2
from feature_consumer import features_by_release, spend_features
from lab05 import read_all
from produce_v1 import SCHEMA_V1
from semantic_drift import send_release


def test_spend_features_alert_only_above_the_threshold():
    f = spend_features([{"amount": 50.0}, {"amount": 150.0}, {"amount": 250.0}, {"amount": 350.0}])
    assert f == {"events": 4, "mean_spend": 200.0, "alert_rate": 0.5}


def test_cents_pass_the_registry_and_break_the_feature(client, topic, add_schema):
    add_schema(topic, SCHEMA_V1)
    release_v2(client, f"{topic}-value")
    for release in ("2.4", "2.5"):
        assert send_release(topic, release) == {"compatible": True, "sent": 500, "serialization_errors": 0}
    features = features_by_release(read_all(topic), make_reader(client, SCHEMA_V1), topic)
    assert features["2.4"]["mean_spend"] == pytest.approx(34.37, abs=0.01)
    assert features["2.4"]["alert_rate"] == pytest.approx(0.024)
    assert features["2.5"]["mean_spend"] == pytest.approx(3437.21, abs=0.01)
    assert features["2.5"]["alert_rate"] == 1.0
