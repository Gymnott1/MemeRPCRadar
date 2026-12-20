"""Transaction signing, stdlib only: secp256k1 ECDSA (RFC 6979 deterministic nonces,
low-s per EIP-2), RLP, EIP-155 legacy and EIP-1559 (type 2) transactions.

Deterministic nonces matter: a repeated or biased ECDSA nonce leaks the private key.
RFC 6979 derives it from the key and the message hash with HMAC-SHA256, so there is
no randomness to get wrong. Verified against the EIP-155 reference vector and by
public-key recovery (tests/test_executor.py).

Performance is irrelevant here (one signature per protective sell), so plain affine
arithmetic with Python ints is used.
"""

from __future__ import annotations

import hashlib
import hmac

from ..listener.abi import keccak256

P = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEFFFFFC2F
N = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141
G = (0x79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798,
     0x483ADA7726A3C4655DA4FBFC0E1108A8FD17B448A68554199C47D08FFB10D4B8)  # fmt: skip

Point = tuple[int, int] | None


def _add(a: Point, b: Point) -> Point:
    if a is None:
        return b
    if b is None:
        return a
    if a[0] == b[0] and (a[1] + b[1]) % P == 0:
        return None
    if a == b:
        lam = 3 * a[0] * a[0] * pow(2 * a[1], -1, P) % P
    else:
        lam = (b[1] - a[1]) * pow(b[0] - a[0], -1, P) % P
    x = (lam * lam - a[0] - b[0]) % P
    return x, (lam * (a[0] - x) - a[1]) % P


def _mul(k: int, pt: Point = G) -> Point:
    out: Point = None
    while k:
        if k & 1:
            out = _add(out, pt)
        pt = _add(pt, pt)
        k >>= 1
    return out


def _rfc6979_k(priv: int, h: bytes) -> int:
    x = priv.to_bytes(32, "big")
    h1 = (int.from_bytes(h, "big") % N).to_bytes(32, "big")
    v, k = b"\x01" * 32, b"\x00" * 32
    k = hmac.new(k, v + b"\x00" + x + h1, hashlib.sha256).digest()
    v = hmac.new(k, v, hashlib.sha256).digest()
    k = hmac.new(k, v + b"\x01" + x + h1, hashlib.sha256).digest()
    v = hmac.new(k, v, hashlib.sha256).digest()
    while True:
        v = hmac.new(k, v, hashlib.sha256).digest()
        cand = int.from_bytes(v, "big")
        if 1 <= cand < N:
            return cand
        k = hmac.new(k, v + b"\x00", hashlib.sha256).digest()
        v = hmac.new(k, v, hashlib.sha256).digest()


def sign_hash(h: bytes, priv: int) -> tuple[int, int, int]:
    """(r, s, recovery id) over a 32-byte hash; s is low (EIP-2)."""
    if not 1 <= priv < N:
        raise ValueError("private key out of range")
    z = int.from_bytes(h, "big")
    while True:
        k = _rfc6979_k(priv, h)
        R = _mul(k)
        r = R[0] % N
        if r == 0:
            continue
        s = pow(k, -1, N) * (z + r * priv) % N
        if s == 0:
            continue
        rec = (R[1] & 1) | (2 if R[0] >= N else 0)
        if s > N // 2:
            s, rec = N - s, rec ^ 1
        return r, s, rec


def recover(h: bytes, r: int, s: int, rec: int) -> tuple[int, int]:
    """Public key from a signature (for verification)."""
    x = r + (N if rec & 2 else 0)
    y2 = (pow(x, 3, P) + 7) % P
    y = pow(y2, (P + 1) // 4, P)
    if (y & 1) != (rec & 1):
        y = P - y
    R = (x, y)
    z = int.from_bytes(h, "big")
    rinv = pow(r, -1, N)
    Q = _add(_mul(s * rinv % N, R), _mul((-z * rinv) % N, G))
    if Q is None:
        raise ValueError("invalid signature")
    return Q


def pubkey_to_address(pub: tuple[int, int]) -> str:
    return "0x" + keccak256(pub[0].to_bytes(32, "big") + pub[1].to_bytes(32, "big"))[12:].hex()


def address_of(priv: int) -> str:
    return pubkey_to_address(_mul(priv))


# ------------------------------------------------------------------------- RLP


def _rlp_bytes(b: bytes) -> bytes:
    if len(b) == 1 and b[0] < 0x80:
        return b
    return _rlp_len(len(b), 0x80) + b


def _rlp_len(n: int, offset: int) -> bytes:
    if n < 56:
        return bytes([offset + n])
    nb = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return bytes([offset + 55 + len(nb)]) + nb


def rlp(item) -> bytes:
    """RLP of int / bytes / str (hex) / list."""
    if isinstance(item, list):
        body = b"".join(rlp(x) for x in item)
        return _rlp_len(len(body), 0xC0) + body
    if isinstance(item, int):
        if item < 0:
            raise ValueError("negative int")
        return _rlp_bytes(item.to_bytes((item.bit_length() + 7) // 8, "big") if item else b"")
    if isinstance(item, str):
        item = bytes.fromhex(item[2:] if item.startswith("0x") else item)
    return _rlp_bytes(bytes(item))


# ------------------------------------------------------------------ transactions


def sign_legacy_eip155(tx: dict, priv: int) -> str:
    """Legacy tx with EIP-155 replay protection (kept for the reference test vector)."""
    fields = [tx["nonce"], tx["gasPrice"], tx["gas"], tx["to"], tx["value"], tx["data"]]
    h = keccak256(rlp([*fields, tx["chainId"], 0, 0]))
    r, s, rec = sign_hash(h, priv)
    return "0x" + rlp([*fields, tx["chainId"] * 2 + 35 + rec, r, s]).hex()


def sign_eip1559(tx: dict, priv: int) -> tuple[str, str]:
    """Type-2 tx → (raw signed tx hex, tx hash)."""
    fields = [tx["chainId"], tx["nonce"], tx["maxPriorityFeePerGas"], tx["maxFeePerGas"], tx["gas"], tx["to"],
              tx["value"], tx["data"], []]  # fmt: skip
    h = keccak256(b"\x02" + rlp(fields))
    r, s, rec = sign_hash(h, priv)
    raw = b"\x02" + rlp([*fields, rec, r, s])
    return "0x" + raw.hex(), "0x" + keccak256(raw).hex()


__all__ = ["address_of", "recover", "rlp", "sign_eip1559", "sign_hash", "sign_legacy_eip155"]
