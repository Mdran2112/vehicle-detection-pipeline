import pytest
from pydantic import ValidationError

from vehicle_detection.bootstrap.configuration.settings import Settings


class TestSettings:
    def test_environment(self, monkeypatch):
        monkeypatch.setenv("DETECTION_HTTP_PORT", "9090")
        monkeypatch.setenv("DETECTION_RETRY_SECONDS", "2.5")
        settings = Settings()
        assert settings.http_port == 9090
        assert settings.retry_seconds == 2.5

    @pytest.mark.parametrize(
        "key,value", [("http_port", 0), ("http_port", 65536), ("retry_seconds", 0)]
    )
    def test_invalid_configuration(self, key, value):
        with pytest.raises(ValidationError):
            Settings(**{key: value})
