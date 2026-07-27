"""Streaming parser for deployment-transaction features available at t_decision."""

from __future__ import annotations

import argparse
import gzip
import json
from pathlib import Path

ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
COMPUTE_BUDGET = "ComputeBudget111111111111111111111111111111"

def get_schema():
    import pyarrow as pa

    type_map = {
        "string": pa.string,
        "int64": pa.int64,
        "int32": pa.int32,
        "float64": pa.float64,
        "bool": pa.bool_,
    }
    definitions = [
        ("tx_hash", "string"),
        ("token_address", "string"),
        ("tx_signer", "string"),
        ("block_time", "int64"),
        ("block_slot", "int64"),
        ("transaction_index", "int64"),
        ("fee_sol", "float64"),
        ("compute_units", "int64"),
        ("compute_unit_limit", "int64"),
        ("compute_unit_price_micro_lamports", "int64"),
        ("instruction_count", "int32"),
        ("inner_instruction_count", "int32"),
        ("signer_balance_delta_sol", "float64"),
        ("signer_token_amount", "float64"),
        ("outer_system_transfer_sol", "float64"),
        ("token_name", "string"),
        ("token_symbol", "string"),
        ("metadata_uri", "string"),
        ("name_length", "int32"),
        ("symbol_length", "int32"),
        ("uri_is_ipfs", "bool"),
        ("uri_is_https", "bool"),
    ]
    return pa.schema([(name, type_map[kind]()) for name, kind in definitions])


def b58decode(value: str) -> bytes:
    number = 0
    for character in value:
        number = number * 58 + ALPHABET.index(character)
    decoded = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    return b"\0" * (len(value) - len(value.lstrip("1"))) + decoded


def borsh_strings(data: bytes) -> tuple[str | None, str | None, str | None]:
    """Decode the three leading strings after an 8-byte Anchor discriminator."""
    position = 8
    values: list[str | None] = []
    try:
        for _ in range(3):
            length = int.from_bytes(data[position : position + 4], "little")
            position += 4
            if length < 0 or length > 4096 or position + length > len(data):
                return None, None, None
            values.append(data[position : position + length].decode("utf-8"))
            position += length
    except (UnicodeDecodeError, ValueError):
        return None, None, None
    return values[0], values[1], values[2]


def account_pubkey(item) -> str:
    return item["pubkey"] if isinstance(item, dict) else item


def parse_transaction(row: dict) -> dict:
    transaction = row["transaction"]
    message = transaction["message"]
    meta = row.get("meta") or {}
    keys = message.get("accountKeys") or []
    pubkeys = [account_pubkey(item) for item in keys]
    signers = [
        account_pubkey(item)
        for item in keys
        if isinstance(item, dict) and item.get("signer")
    ]
    signer = signers[0] if signers else (pubkeys[0] if pubkeys else None)
    instructions = message.get("instructions") or []
    token = None
    name = symbol = uri = None
    unit_limit = unit_price = None
    outer_transfer = 0
    for instruction in instructions:
        program = instruction.get("programId")
        encoded = instruction.get("data")
        if program == PUMP_PROGRAM and encoded:
            try:
                decoded = b58decode(encoded)
            except ValueError:
                decoded = b""
            candidate = borsh_strings(decoded)
            if candidate[0] is not None:
                name, symbol, uri = candidate
                accounts = instruction.get("accounts") or []
                token = accounts[0] if accounts else token
        elif program == COMPUTE_BUDGET and encoded:
            try:
                decoded = b58decode(encoded)
                if decoded and decoded[0] == 2 and len(decoded) >= 5:
                    unit_limit = int.from_bytes(decoded[1:5], "little")
                elif decoded and decoded[0] == 3 and len(decoded) >= 9:
                    unit_price = int.from_bytes(decoded[1:9], "little")
            except ValueError:
                pass
        parsed = instruction.get("parsed") or {}
        if (
            instruction.get("program") == "system"
            and parsed.get("type") == "transfer"
        ):
            outer_transfer += int(parsed.get("info", {}).get("lamports", 0))

    signatures = transaction.get("signatures") or []
    tx_hash = signatures[0] if signatures else None
    pre = meta.get("preBalances") or []
    post = meta.get("postBalances") or []
    signer_delta = None
    if signer in pubkeys:
        index = pubkeys.index(signer)
        if index < len(pre) and index < len(post):
            signer_delta = (pre[index] - post[index]) / 1e9
    signer_token_amount = 0.0
    for balance in meta.get("postTokenBalances") or []:
        if balance.get("owner") == signer and (token is None or balance.get("mint") == token):
            amount = balance.get("uiTokenAmount") or {}
            signer_token_amount += float(amount.get("uiAmountString") or 0)
            token = token or balance.get("mint")
    inner_count = sum(
        len(item.get("instructions") or [])
        for item in (meta.get("innerInstructions") or [])
    )
    fee = meta.get("fee")
    return {
        "tx_hash": tx_hash,
        "token_address": token,
        "tx_signer": signer,
        "block_time": row.get("blockTime"),
        "block_slot": row.get("slot"),
        "transaction_index": row.get("transactionIndex"),
        "fee_sol": fee / 1e9 if fee is not None else None,
        "compute_units": meta.get("computeUnitsConsumed"),
        "compute_unit_limit": unit_limit,
        "compute_unit_price_micro_lamports": unit_price,
        "instruction_count": len(instructions),
        "inner_instruction_count": inner_count,
        "signer_balance_delta_sol": signer_delta,
        "signer_token_amount": signer_token_amount,
        "outer_system_transfer_sol": outer_transfer / 1e9,
        "token_name": name,
        "token_symbol": symbol,
        "metadata_uri": uri,
        "name_length": len(name) if name is not None else None,
        "symbol_length": len(symbol) if symbol is not None else None,
        "uri_is_ipfs": bool(uri and ("ipfs" in uri.lower() or uri.startswith("Qm"))),
        "uri_is_https": bool(uri and uri.lower().startswith("https://")),
    }


def parse_jsonl(source: Path, output: Path, batch_size: int = 10_000) -> None:
    """Parse gzip JSONL in bounded batches into ZSTD Parquet row groups."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = get_schema()
    output.parent.mkdir(parents=True, exist_ok=True)
    opener = gzip.open if source.suffix == ".gz" else source.open
    writer = pq.ParquetWriter(output, schema, compression="zstd")
    rows: list[dict] = []
    try:
        with opener(source, "rt", encoding="utf-8") as handle:
            for line in handle:
                rows.append(parse_transaction(json.loads(line)))
                if len(rows) >= batch_size:
                    writer.write_table(pa.Table.from_pylist(rows, schema=schema))
                    rows.clear()
            if rows:
                writer.write_table(pa.Table.from_pylist(rows, schema=schema))
    finally:
        writer.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    parse_jsonl(args.input, args.output)


if __name__ == "__main__":
    main()
