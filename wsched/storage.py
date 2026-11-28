"""Real-file storage engine.

Two layouts:

  ``shared-log``        every tenant appends to one file, records are
                        interleaved.  One flush = one append sequence +
                        **one fdatasync**, regardless of tenant count.
  ``per-tenant-files``  each tenant has its own file.  One flush = one append
                        per tenant file + one fdatasync per file.

The engine deliberately does the minimum a real system would do: append the
bytes, make them durable, report when the *flush* became durable.  There is
no record framing, indexes or checksums -- those do not change the wait
statistics this project studies, and keeping them out means the measured
time is the disk's, not the code's.
"""

from __future__ import annotations

import os


class StorageEngine:
    def __init__(self, directory: str, layout: str = "shared-log") -> None:
        if layout not in ("shared-log", "per-tenant-files"):
            raise ValueError(f"unknown layout {layout!r}")
        self.directory = directory
        self.layout = layout
        self._files: dict[str, int] = {}
        self._shared: int | None = None
        os.makedirs(directory, exist_ok=True)

    def open_tenants(self, tenants: list[str]) -> None:
        if self.layout == "shared-log":
            self._shared = os.open(os.path.join(self.directory, "log"),
                                   os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
        else:
            for name in tenants:
                self._files[name] = os.open(
                    os.path.join(self.directory, f"{name}.log"),
                    os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)

    def close(self) -> None:
        if self._shared is not None:
            os.close(self._shared)
            self._shared = None
        for fd in self._files.values():
            os.close(fd)
        self._files.clear()

    # -- execution ---------------------------------------------------------

    def append(self, segments: list[tuple[str, bytes]]) -> None:
        """Buffer the bytes for a flush into the page cache."""
        if self.layout == "shared-log":
            fd = self._shared
            assert fd is not None
            for _, data in segments:
                os.write(fd, data)
            return
        for name, data in segments:
            os.write(self._files[name], data)

    def make_durable(self, tenants: list[str]) -> int:
        """One group commit's durability; returns the number of fsyncs issued."""
        if self.layout == "shared-log":
            fd = self._shared
            assert fd is not None
            os.fdatasync(fd)
            return 1
        n = 0
        for name in tenants:
            os.fdatasync(self._files[name])
            n += 1
        return n
