import os
from pyiceberg.io.pyarrow import PyArrowFileIO

class RemapFileIO(PyArrowFileIO):
    """Rewrite an evaluation's old absolute root to where it lives now."""
    def _map(self, location):
        old, new = self.properties.get("remap.from"), self.properties.get("remap.to")
        if old and new:
            for prefix in ("file://", ""):
                if location.startswith(prefix + old):
                    return prefix + new + location[len(prefix + old):]
        return location
    def new_input(self, location):
        return super().new_input(self._map(location))
