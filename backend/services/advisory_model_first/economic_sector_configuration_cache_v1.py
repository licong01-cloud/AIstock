"""One process-local, content-verified M1 configuration; never used by GET."""
from threading import RLock
from .errors import AdvisoryModelFirstError


class SectorConfigurationCache:
    def __init__(self, loader=None):
        self._loader = loader
        self._lock = RLock()
        self._path = self._value = None

    def __call__(self, path):
        with self._lock:
            if path == self._path and self._value is not None:
                try:
                    self._value.verify_unchanged()
                    return self._value
                except (ValueError, OSError, AdvisoryModelFirstError):
                    # Revalidation may load a new valid version, never return stale data.
                    self._path = self._value = None
            from .economic_sector_daily_service_v1 import load_sector_daily_configuration_v1
            value = (self._loader or load_sector_daily_configuration_v1)(path)
            self._path, self._value = path, value
            return value


cached_sector_configuration = SectorConfigurationCache()
