"""Minimal ABI helpers and a pure-Python keccak-256 (no web3 dependency).

Selectors and topics are computed from their signatures at import, so no
hand-copied magic constants. Only the handful of types we need are supported.
"""

from __future__ import annotations

_M64 = (1 << 64) - 1
_RC = (
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x800000000000008B, 0x8000000000008089, 0x8000000000008003,
    0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
    0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
)  # fmt: skip
_ROT = (
    (0, 36, 3, 41, 18),
    (1, 44, 10, 45, 2),
    (62, 6, 43, 15, 61),
    (28, 55, 25, 21, 56),
    (27, 20, 39, 8, 14),
)  # _ROT[x][y]


def _rotl(v: int, n: int) -> int:
    return ((v << n) | (v >> (64 - n))) & _M64 if n else v


def _keccak_f(a: list[list[int]]) -> list[list[int]]:
    for rc in _RC:
        c = [a[x][0] ^ a[x][1] ^ a[x][2] ^ a[x][3] ^ a[x][4] for x in range(5)]
        d = [c[(x - 1) % 5] ^ _rotl(c[(x + 1) % 5], 1) for x in range(5)]
        a = [[a[x][y] ^ d[x] for y in range(5)] for x in range(5)]
        b = [[0] * 5 for _ in range(5)]
        for x in range(5):
            for y in range(5):
                b[y][(2 * x + 3 * y) % 5] = _rotl(a[x][y], _ROT[x][y])
        a = [[b[x][y] ^ (~b[(x + 1) % 5][y] & b[(x + 2) % 5][y]) for y in range(5)] for x in range(5)]
        a[0][0] ^= rc
    return a


def keccak256(data: bytes) -> bytes:
    rate = 136
    p = bytearray(data)
    p.append(0x01)
    while len(p) % rate:
        p.append(0)
    p[-1] |= 0x80
    a = [[0] * 5 for _ in range(5)]
    for off in range(0, len(p), rate):
        for i in range(rate // 8):
            a[i % 5][i // 5] ^= int.from_bytes(p[off + 8 * i : off + 8 * i + 8], "little")
        a = _keccak_f(a)
    return b"".join(a[i % 5][i // 5].to_bytes(8, "little") for i in range(4))


def selector(signature: str) -> str:
    return "0x" + keccak256(signature.encode()).hex()[:8]


def topic(signature: str) -> str:
    return "0x" + keccak256(signature.encode()).hex()


# ----------------------------------------------------------------- topics

TOPIC_TRANSFER = topic("Transfer(address,address,uint256)")
TOPIC_APPROVAL = topic("Approval(address,address,uint256)")
TOPIC_SWAP = topic("Swap(address,uint256,uint256,uint256,uint256,address)")
TOPIC_SYNC = topic("Sync(uint112,uint112)")
TOPIC_MINT = topic("Mint(address,uint256,uint256)")
TOPIC_BURN = topic("Burn(address,uint256,uint256,address)")
TOPIC_PAIR_CREATED = topic("PairCreated(address,address,address,uint256)")

# -------------------------------------------------------------- selectors

SEL_APPROVE = selector("approve(address,uint256)")
SEL_PERMIT = selector("permit(address,address,uint256,uint256,uint8,bytes32,bytes32)")
SEL_BALANCE_OF = selector("balanceOf(address)")
SEL_TOTAL_SUPPLY = selector("totalSupply()")
SEL_TOKEN0 = selector("token0()")
SEL_TOKEN1 = selector("token1()")
SEL_GET_RESERVES = selector("getReserves()")
SEL_GET_AMOUNTS_OUT = selector("getAmountsOut(uint256,address[])")
SEL_FACTORY = selector("factory()")
SEL_WETH = selector("WETH()")
SEL_GET_PAIR = selector("getPair(address,address)")
SEL_ALLOWANCE = selector("allowance(address,address)")
SEL_SYMBOL = selector("symbol()")
# LP lockers
SEL_UNCX_NUM_LOCKS = selector("getNumLocksForToken(address)")
SEL_UNCX_TOKEN_LOCKS = selector("tokenLocks(address,uint256)")  # legacy layout
SEL_UNCX_TOKEN_LOCK_ID = selector("TOKEN_LOCKS(address,uint256)")  # current: lock id per (lp, index)
SEL_UNCX_LOCK = selector("LOCKS(uint256)")  # current: lock record by id
SEL_UNCX_NUM_LOCKED_TOKENS = selector("getNumLockedTokens()")
SEL_UNCX_LOCKED_TOKEN_AT = selector("getLockedTokenAtIndex(uint256)")
SEL_PINK_LOCK_COUNT = selector("totalLockCountForToken(address)")
SEL_PINK_LOCKS_FOR_TOKEN = selector("getLocksForToken(address,uint256,uint256)")
SEL_SWAP_FOT = selector(
    "swapExactTokensForTokensSupportingFeeOnTransferTokens(uint256,uint256,address[],address,uint256)"
)

# --------------------------------------------------------------- encoding


def _word(v: int) -> bytes:
    if v < 0 or v >= 1 << 256:
        raise ValueError(f"uint256 out of range: {v}")
    return v.to_bytes(32, "big")


def _addr_word(a: str) -> bytes:
    return _word(int(a, 16))


def encode_call(sel: str, types: list[str], args: list) -> str:
    """Encode calldata. Supported types: uint256, address, address[], bytes."""
    heads: list[bytes] = []
    tails: list[bytes] = []
    head_size = 32 * len(types)
    for t, v in zip(types, args, strict=True):
        if t == "uint256":
            heads.append(_word(v))
        elif t == "address":
            heads.append(_addr_word(v))
        elif t == "address[]":
            offset = head_size + sum(len(x) for x in tails)
            heads.append(_word(offset))
            tails.append(_word(len(v)) + b"".join(_addr_word(a) for a in v))
        elif t == "bytes":
            offset = head_size + sum(len(x) for x in tails)
            heads.append(_word(offset))
            tails.append(_word(len(v)) + bytes(v) + b"\0" * (-len(v) % 32))
        else:
            raise ValueError(f"unsupported ABI type {t}")
    return sel + b"".join(heads + tails).hex()


def words(data: str) -> list[int]:
    """Split hex return data / calldata body into 32-byte uint words."""
    raw = bytes.fromhex(data[2:] if data.startswith("0x") else data)
    if len(raw) % 32:
        raise ValueError(f"data length {len(raw)} is not a multiple of 32")
    return [int.from_bytes(raw[i : i + 32], "big") for i in range(0, len(raw), 32)]


def word_to_address(w: int) -> str:
    return "0x" + w.to_bytes(32, "big")[12:].hex()


def decode_uint(data: str) -> int:
    return words(data)[0]


def decode_uint_array(data: str) -> list[int]:
    """Decode a single dynamic uint256[] return value."""
    w = words(data)
    offset = w[0] // 32
    n = w[offset]
    return w[offset + 1 : offset + 1 + n]
