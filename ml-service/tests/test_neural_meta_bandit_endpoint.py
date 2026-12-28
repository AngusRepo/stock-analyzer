from app.main import app


def test_retired_meta_learning_endpoints_are_removed():
    paths = {getattr(route, "path", "") for route in app.routes}
    assert "/meta-learning/neural-shadow/train" not in paths
    assert "/meta-learning/adaptive-policy-replay" not in paths
    assert "/meta-learning/linucb-multiplier-replay" not in paths
