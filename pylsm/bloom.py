"""
Bloom filter for SSTable read optimization.

Uses double-hashing (MD5 + SHA-1) to generate k independent probes.
Optimal m (bit count) and k (hash count) computed from expected_keys n
and false positive rate p:
    m = ceil(-n * ln(p) / ln(2)^2)
    k = round((m/n) * ln(2))
"""

from __future__ import annotations

import hashlib
import math
import struct

from bitarray import bitarray

# Header: m(4B) | k(2B) | bit_bytes_len(4B)
_HEADER_FMT = ">IHI"
_HEADER_SIZE = struct.calcsize(_HEADER_FMT)


class BloomFilter:
    def __init__(self, expected_keys: int, false_positive_rate: float = 0.01) -> None:
        n = max(expected_keys, 1)
        ln2 = math.log(2)
        m = math.ceil(-n * math.log(false_positive_rate) / (ln2 ** 2))
        k = max(1, round((m / n) * ln2))
        self._m = m
        self._k = k
        self._bits = bitarray(m)
        self._bits.setall(0)

    def _probes(self, key: str) -> list[int]:
        b = key.encode() if isinstance(key, str) else key
        h1 = int(hashlib.md5(b).hexdigest(), 16)
        h2 = int(hashlib.sha1(b).hexdigest(), 16) | 1  # odd → no cycle for any m
        return [(h1 + i * h2) % self._m for i in range(self._k)]

    def add(self, key: str) -> None:
        for p in self._probes(key):
            self._bits[p] = 1

    def might_contain(self, key: str) -> bool:
        return all(self._bits[p] for p in self._probes(key))

    def to_bytes(self) -> bytes:
        bit_bytes = self._bits.tobytes()
        return struct.pack(_HEADER_FMT, self._m, self._k, len(bit_bytes)) + bit_bytes

    @classmethod
    def from_bytes(cls, data: bytes) -> BloomFilter:
        m, k, bit_len = struct.unpack_from(_HEADER_FMT, data, 0)
        bit_bytes = data[_HEADER_SIZE : _HEADER_SIZE + bit_len]
        obj = cls.__new__(cls)
        obj._m = m
        obj._k = k
        obj._bits = bitarray()
        obj._bits.frombytes(bit_bytes)
        del obj._bits[m:]   # trim padding bits added by frombytes
        return obj
