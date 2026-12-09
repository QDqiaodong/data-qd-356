"""LR1 black/white raster label codec and orientation maths.

The on-wire LR1 byte layout is, all multi-byte integers little-endian:

* the three ASCII bytes ``LR1``;
* ``u16`` width (1..2048) and ``u16`` height (1..4096);
* one top-to-bottom sequence of rows, each made of run bytes;
* a trailing ``u32`` CRC32 (the standard IEEE/zlib polynomial) covering
  every preceding byte.

A run byte's highest bit is the colour (1 = black) and its low seven bits
are the run length minus one, so a single run covers 1..128 pixels. Every
row fills exactly ``width`` pixels and a run never crosses a row end.

The label digest is the lowercase SHA-256 hex of ``u16`` width, ``u16``
height followed by the row pixels packed MSB-first (the leftmost pixel is
the high bit of the first byte) with zero padding at each row end. The same
packing is used after a clockwise 90-degree rotation, which is how the
actually printed dot matrix is identified in the paper journal.
"""

import base64
import binascii
import hashlib
import re
import struct
import zlib
from dataclasses import dataclass

MAGIC = b"LR1"
HEADER_SIZE = 7  # magic(3) + width(2) + height(2)
CRC_SIZE = 4
MAX_WIDTH = 2048
MAX_HEIGHT = 4096
CHUNK_MIN = 1
CHUNK_MAX = 2048
MAX_RUN = 128

# Strict standard Base64: canonical alphabet, length a multiple of four and
# correct '=' padding. Whitespace and URL-safe '-'/'_' are rejected.
_STRICT_B64 = re.compile(r"^[A-Za-z0-9+/]*={0,2}\Z")


class RasterError(ValueError):
    """Any malformed LR1 stream, chunk encoding or raster limit problem."""


@dataclass
class Raster:
    width: int
    height: int
    # One packed byte string per row (top to bottom), each
    # ``ceil(width / 8)`` bytes, left pixel in the high bit, trailing bits
    # zero.
    packed_rows: list
    # Row black-pixel counts in original orientation.
    row_black: list
    # SHA-256 identity of the source (uploaded) matrix.
    digest: str
    # The complete validated LR1 bytes (used to restream a staged upload).
    raw: bytes = b""


def decode_chunk(text):
    """Decode one ``raster_chunk.data`` value strictly.

    Returns the decoded bytes when the text is canonical standard Base64 and
    the decoded length is 1..2048; otherwise raises :class:`RasterError`.
    """
    if not isinstance(text, str) or not _STRICT_B64.fullmatch(text) \
            or len(text) % 4 != 0:
        raise RasterError("chunk data is not strict Base64")
    try:
        raw = base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise RasterError("chunk data is not valid Base64") from exc
    # Re-encoding catches non-canonical padding bits and weird padding.
    if base64.b64encode(raw).decode("ascii") != text:
        raise RasterError("chunk Base64 is not canonical")
    if not CHUNK_MIN <= len(raw) <= CHUNK_MAX:
        raise RasterError("chunk decoded length must be 1..2048 bytes")
    return raw


def pack_row(width, pixels):
    """Pack ``width`` 0/1 pixels into MSB-first bytes with zero tail bits."""
    packed = bytearray((width + 7) // 8)
    for x, colour in enumerate(pixels):
        if colour:
            packed[x >> 3] |= 0x80 >> (x & 7)
    return bytes(packed)


def pack_rows(width, pixel_rows):
    return [pack_row(width, row) for row in pixel_rows]


def packed_digest(width, height, packed_rows):
    """SHA-256 over ``u16le(width) + u16le(height) + packed rows``."""
    hasher = hashlib.sha256()
    hasher.update(struct.pack("<HH", width, height))
    for row in packed_rows:
        hasher.update(row)
    return hasher.hexdigest()


def _paint_run(row, x, length, colour):
    """Set ``length`` pixels starting at column ``x`` in a packed row."""
    if not colour:
        # Rows are zero-initialised; white runs need no writes.
        return
    end = x + length
    while x < end:
        byte_index = x >> 3
        bit = 7 - (x & 7)  # pixel x maps to this bit (MSB = left pixel)
        # Pixels from x to the end of the current byte occupy ``bit + 1``
        # bit positions counting down from ``bit``.
        take = min(end - x, bit + 1)
        if take == 8:
            row[byte_index] = 0xFF
        else:
            low_bit = bit - take + 1
            mask = ((1 << take) - 1) << low_bit
            row[byte_index] |= mask & 0xFF
        x += take


def parse_lr1(data):
    """Validate and decode a complete concatenated LR1 byte string.

    Raises :class:`RasterError` for any header, run, row or CRC damage and
    for trailing bytes after the CRC.
    """
    if isinstance(data, bytearray):
        data = bytes(data)
    if not isinstance(data, (bytes, memoryview)):
        raise RasterError("LR1 payload must be bytes")
    data = bytes(data)
    if len(data) < HEADER_SIZE + CRC_SIZE:
        raise RasterError("LR1 payload is too short")
    if data[:3] != MAGIC:
        raise RasterError("LR1 magic mismatch")
    width = int.from_bytes(data[3:5], "little")
    height = int.from_bytes(data[5:7], "little")
    if not 1 <= width <= MAX_WIDTH or not 1 <= height <= MAX_HEIGHT:
        raise RasterError("LR1 dimensions out of range")

    crc_end = len(data) - CRC_SIZE
    stored_crc = int.from_bytes(data[crc_end:], "little")
    actual_crc = zlib.crc32(data[:crc_end]) & 0xFFFFFFFF
    if stored_crc != actual_crc:
        raise RasterError("LR1 CRC32 mismatch")

    row_bytes = (width + 7) // 8
    packed_rows = []
    row_black = []
    pos = HEADER_SIZE
    for _y in range(height):
        row = bytearray(row_bytes)
        x = 0
        black = 0
        while x < width:
            if pos >= crc_end:
                raise RasterError("LR1 run data ends before the row is full")
            control = data[pos]
            pos += 1
            colour = control >> 7
            length = (control & 0x7F) + 1
            if length > width - x:
                raise RasterError("LR1 run crosses the row end")
            if colour:
                black += length
                _paint_run(row, x, length, 1)
            x += length
        packed_rows.append(bytes(row))
        row_black.append(black)
    if pos != crc_end:
        raise RasterError("LR1 has trailing run bytes before its CRC")
    # The CRC is exactly the final four bytes and nothing follows it.
    if len(data) != crc_end + CRC_SIZE:
        raise RasterError("LR1 has trailing data after the CRC")

    digest = packed_digest(width, height, packed_rows)
    return Raster(width, height, packed_rows, row_black, digest, data)


def encode_lr1(width, height, pixel_rows):
    """Build a valid LR1 byte string from 0/1 pixel rows (test/bench helper)."""
    if not 1 <= width <= MAX_WIDTH or not 1 <= height <= MAX_HEIGHT:
        raise RasterError("dimensions out of range")
    if len(pixel_rows) != height:
        raise RasterError("one pixel row per image row is required")
    runs = bytearray()
    for row in pixel_rows:
        if len(row) != width:
            raise RasterError("pixel row width mismatch")
        x = 0
        while x < width:
            colour = 1 if row[x] else 0
            start = x
            while x < width and (1 if row[x] else 0) == colour:
                x += 1
            remaining = x - start
            while remaining:
                chunk = min(remaining, MAX_RUN)
                runs.append((colour << 7) | (chunk - 1))
                remaining -= chunk
    body = MAGIC + struct.pack("<HH", width, height) + bytes(runs)
    return body + struct.pack("<I", zlib.crc32(body) & 0xFFFFFFFF)


def row_black_counts(packed_rows, width):
    """Black-pixel count of every packed row, honouring the width tail."""
    full_bytes = width >> 3
    tail_bits = width & 7
    counts = []
    for row in packed_rows:
        count = sum(byte.bit_count() for byte in row[:full_bytes])
        if tail_bits:
            mask = (0xFF << (8 - tail_bits)) & 0xFF
            count += (row[full_bytes] & mask).bit_count()
        counts.append(count)
    return counts


def column_black_counts(packed_rows, width, height):
    """Black count of every source column (used by the rotated fit check)."""
    counts = [0] * width
    for row in packed_rows:
        for x in range(width):
            if (row[x >> 3] >> (7 - (x & 7))) & 1:
                counts[x] += 1
    return counts


def rotate_cw_packed(width, height, packed_rows):
    """Rotate a packed matrix 90 degrees clockwise.

    Returns ``(out_width, out_height, out_rows)`` where ``out_width ==
    height`` and ``out_height == width``. Output row ``yp`` (a source
    column ``x == yp``) lists source columns top-to-bottom reversed:
    ``out(yp, xp) = src(x=yp, y=height-1-xp)``.
    """
    out_width = height
    out_height = width
    out_row_bytes = (out_width + 7) // 8
    out_rows = []
    for yp in range(out_height):
        out_row = bytearray(out_row_bytes)
        source_x = yp
        byte_index = source_x >> 3
        bit_shift = 7 - (source_x & 7)
        for xp in range(out_width):
            source_y = height - 1 - xp
            if (packed_rows[source_y][byte_index] >> bit_shift) & 1:
                out_row[xp >> 3] |= 0x80 >> (xp & 7)
        out_rows.append(bytes(out_row))
    return out_width, out_height, out_rows


def oriented_matrix(raster, orientation):
    """Return ``(width, height, packed_rows)`` for the printed orientation."""
    if orientation == "none":
        return raster.width, raster.height, raster.packed_rows
    if orientation == "cw":
        return rotate_cw_packed(raster.width, raster.height, raster.packed_rows)
    raise RasterError(f"unknown orientation {orientation!r}")


def raster_label(width, height, packed_rows):
    """The paper-journal label for an actually printed matrix."""
    return f"LR1:{width}x{height}:{packed_digest(width, height, packed_rows)}"
