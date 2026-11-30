"""Compact full/incremental snapshot byte streams.

This is the only supported wire format:

  full payload:        byte 0, then the complete target bytes
  incremental payload: byte 1, then an instruction sequence
    LITERAL: byte 0, one length byte, that many data bytes
    COPY:    byte 1, one parent-offset byte, one length byte

Lengths are positive. COPY always reads the immutable parent image, never
the already emitted output buffer. The packet length bounds the payload;
0/1 bytes inside a literal are data, not instructions. Out-of-bounds copies,
truncation, unknown opcodes and output-length mismatches are rejected.

The incremental encoder finds the shortest legal payload over every
COPY/LITERAL split by exact dynamic programming; longest-match greedy is
not a substitute. Parent b'ABCXBCDE' to target b'ABCDE' takes 7 bytes
(LITERAL 'A', COPY 4@4), not the 8 bytes a greedy pass emits.
"""

FULL_KIND = 0
INCREMENTAL_KIND = 1
MAX_RUN = 255  # one length byte


def encode_full(target):
    if not isinstance(target, bytes):
        raise ValueError('target must be bytes')
    return bytes([FULL_KIND]) + target


def _best_incremental_plan(parent, target):
    n = len(target)
    cost = [0] * (n + 1)  # cost[i] = minimal instruction bytes for target[i:]
    choice = [None] * n
    for i in range(n - 1, -1, -1):
        best = None
        limit = min(MAX_RUN, n - i)
        for run in range(1, limit + 1):
            total = 2 + run + cost[i + run]
            if best is None or total < best[0]:
                best = (total, bytes([0, run]) + target[i:i + run], i + run)
        # run_min[k] = (min cost[i+run] over run<=k, shortest such run)
        run_min = [None] * (limit + 1)
        for run in range(1, limit + 1):
            prev = run_min[run - 1]
            cand = (cost[i + run], run)
            run_min[run] = cand if prev is None or cand[0] < prev[0] else prev
        for off in range(len(parent)):
            matched = 0
            while (matched < MAX_RUN and i + matched < n and off + matched < len(parent)
                   and parent[off + matched] == target[i + matched]):
                matched += 1
            if matched:
                sub, run = run_min[matched]
                total = 3 + sub
                if best is None or total < best[0]:
                    best = (total, bytes([1, off, run]), i + run)
        cost[i] = best[0]
        choice[i] = best
    return choice


def encode_incremental(parent, target):
    if not isinstance(parent, bytes) or not isinstance(target, bytes):
        raise ValueError('parent and target must be bytes')
    if len(parent) > 256:
        raise ValueError('parent image does not fit one-byte offsets')
    plan = _best_incremental_plan(parent, target)
    out = bytearray([INCREMENTAL_KIND])
    i = 0
    while i < len(target):
        _, instruction, nxt = plan[i]
        out += instruction
        i = nxt
    return bytes(out)


def decode(payload, parent=None, kind=None):
    if not isinstance(payload, bytes):
        raise ValueError('payload must be bytes')
    if not payload:
        raise ValueError('empty_payload')
    if kind == 'full' and payload[0] != FULL_KIND:
        raise ValueError('kind_mismatch')
    if kind == 'incremental' and payload[0] != INCREMENTAL_KIND:
        raise ValueError('kind_mismatch')
    if payload[0] == FULL_KIND:
        return payload[1:]
    if payload[0] == INCREMENTAL_KIND:
        if parent is None:
            raise ValueError('incremental_without_parent')
        return _decode_incremental(parent, payload)
    raise ValueError('unknown_stream_kind')


def _decode_incremental(parent, payload):
    out = bytearray()
    cursor = 1
    while cursor < len(payload):
        opcode = payload[cursor]
        cursor += 1
        if opcode == 0:
            if cursor >= len(payload):
                raise ValueError('payload_truncated')
            run = payload[cursor]
            cursor += 1
            if run == 0:
                raise ValueError('zero_length')
            if cursor + run > len(payload):
                raise ValueError('payload_truncated')
            out += payload[cursor:cursor + run]  # 0/1 bytes here are data
            cursor += run
        elif opcode == 1:
            if cursor + 2 > len(payload):
                raise ValueError('payload_truncated')
            off, run = payload[cursor], payload[cursor + 1]
            cursor += 2
            if run == 0:
                raise ValueError('zero_length')
            if off + run > len(parent):
                raise ValueError('copy_out_of_bounds')
            out += parent[off:off + run]  # immutable parent, never `out`
        else:
            raise ValueError('unknown_opcode')
    return bytes(out)
