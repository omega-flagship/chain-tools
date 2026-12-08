"""Host-side signed deploy transport for the F1R3node HTTP API.

Install the deploy extra only in the host. Minds invoke policy-checked Hive
app actions and never receive the signing key or a generic signing skill.
"""

import hashlib
from functools import partial
import http.client
import json
import os
from pathlib import Path
import re
import socket
import time
import urllib.error
import urllib.parse
import urllib.request

from chain_observer import ASI_TESTNET_RPC, DEFAULT_OBSERVER, SFI_OBSERVER, ChainError, ObserverClient, _NoRedirects, _observer_url


SFI_VALIDATOR = "http://3.68.98.65:80"
SFI_VALIDATOR_URLS = {base + path for base in (SFI_VALIDATOR, "http://3.68.98.65")
                      for path in ("", "/api", "/validator")}
ASI_TESTNET_VALIDATOR = ASI_TESTNET_RPC + "/validator"
ASI_TESTNET_GENESIS = "e3cffc94f51844d18eda9c60aff8f0560af0dc2fe9f100fda6aaa8f87cca39f1"
# First deploy in the public genesis block. The ingress exposes its finalization
# on the validator route even though block headers are served only on the read route.
ASI_TESTNET_GENESIS_DEPLOY = ("3045022100b1dcccbfceabe2a7f90711154d870141df3ea5dc6442d031e88e1b8840ca0514"
                              "02206eb9f588ef7a44e93cff570fbf3f1e4e9d9a0c8ada8e928941654061771306bf")
ASI_TESTNET_CHECKPOINTS = {
    "root": (ASI_TESTNET_GENESIS, ASI_TESTNET_GENESIS_DEPLOY),
    "testnet": (
        "43eba30096f079019214fcba5c48d4afc8e2a0897a6835ea4d82c682e7f159c0",
        "3045022100d44bd6e47f44b6dbb72aab9e3c921f7022aeacdfa40c2cdae545de7634f2a58"
        "002207f92c48f04d64a35e680ac9e6f1aa9bc0e7da44072f2ff57dd6c287b67057d45",
    ),
}


def _connection_key(url):
    parts = urllib.parse.urlsplit(url)
    port = parts.port or (443 if parts.scheme == "https" else 80)
    return parts.scheme, (parts.hostname or "").casefold(), port


def _pinned_address(req, pins):
    return pins.get(_connection_key(req.full_url))


class _PinnedHTTPConnection(http.client.HTTPConnection):
    def __init__(self, host, *, pinned_ip, **kwargs):
        self._pinned_ip = pinned_ip
        super().__init__(host, **kwargs)

    def connect(self):
        self.sock = socket.create_connection((self._pinned_ip, self.port), self.timeout, self.source_address)


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host, *, pinned_ip, **kwargs):
        self._pinned_ip = pinned_ip
        super().__init__(host, **kwargs)

    def connect(self):
        sock = socket.create_connection((self._pinned_ip, self.port), self.timeout, self.source_address)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


class _PinnedHTTPHandler(urllib.request.HTTPHandler):
    def __init__(self, pins):
        super().__init__()
        self._pins = pins

    def http_open(self, req):
        address = _pinned_address(req, self._pins)
        if address is None:
            return super().http_open(req)
        return self.do_open(partial(_PinnedHTTPConnection, pinned_ip=address), req)


class _PinnedHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, pins):
        super().__init__()
        self._pins = pins

    def https_open(self, req):
        address = _pinned_address(req, self._pins)
        if address is None:
            return super().https_open(req)
        return self.do_open(partial(_PinnedHTTPSConnection, pinned_ip=address), req,
                            context=self._context)


def _http_opener(pins=None):
    handlers = [urllib.request.ProxyHandler({}), _NoRedirects()]
    if pins:
        handlers.extend((_PinnedHTTPHandler(pins), _PinnedHTTPSHandler(pins)))
    return urllib.request.build_opener(*handlers)


def _varint(number):
    data = bytearray()
    while number >= 128:
        data.append(128 | (number & 127))
        number >>= 7
    data.append(number)
    return bytes(data)


def sign(term, key, timestamp, block, shard, limit, price, *, i64_price=False):
    from coincurve import PrivateKey

    private = PrivateKey(bytes.fromhex(key))
    return _signed_deploy(term, timestamp, block, shard, limit, price, private.public_key.format(False).hex(),
                          partial(private.sign, hasher=None), i64_price=i64_price)


def _signed_deploy(term, timestamp, block, shard, limit, price, public_key, sign_digest, *, i64_price=False):
    # DeployDataProto fields in canonical order, omitting scalar defaults.
    if type(price) is not int or not 0 <= price < 1 << (63 if i64_price else 256):
        raise ValueError("Phlo price is outside the validator's supported range.")
    fields = [(2, term.encode()), (3, timestamp)]
    if i64_price:
        fields.append((7, price))
    fields.extend([(8, limit), (10, block), (11, shard.encode())])
    if not i64_price:
        fields.append((15, price.to_bytes(32, "big")))
    wire = bytearray()
    for index, value in fields:
        if not value:
            continue
        if isinstance(value, bytes):
            wire.extend(_varint(index * 8 + 2) + _varint(len(value)) + value)
        else:
            wire.extend(_varint(index * 8) + _varint(value))
    digest = hashlib.blake2b(wire, digest_size=32).digest()
    return {"data": {"term": term, "timestamp": timestamp, "phloLimit": limit,
                     "phloPrice": price if i64_price else str(price),
                     "shardId": shard, "validAfterBlockNumber": block},
            "sigAlgorithm": "secp256k1", "deployer": public_key,
            "signature": sign_digest(digest).hex()}


def decode(expr):
    (tag, value), = expr.items()
    data = value["data"]
    if tag in ("ExprString", "ExprUri", "ExprBool"):
        return data
    if tag in ("ExprInt", "ExprBigInt"):
        return int(data)
    if tag in ("ExprTuple", "ExprList"):
        return [decode(item) for item in data]
    if tag == "ExprMap":
        return {json.loads(k) if k.startswith('"') else k: decode(v) for k, v in data.items()}
    raise ValueError(f"Unsupported Rholang result {tag}")


class _WalletObserver(ObserverClient):
    """The host supplies a profile from the wallet's resolved catalog."""
    @staticmethod
    def _endpoint(value):
        from omega_chain_wallet.networks import node_endpoint
        return node_endpoint(value)


class Deployer:
    def __init__(self, *, network=None, shard=None, observer_url=None, deploy_url=None, wallet_profile=None):
        observer_type = ObserverClient
        pins = {}
        if wallet_profile is not None:
            if any(field is not None for field in (network, shard, observer_url, deploy_url)):
                raise ValueError("A wallet profile supplies the entire chain connection.")
            network, shard = wallet_profile.chain, wallet_profile.shard
            observer_url, deploy_url = wallet_profile.observer, wallet_profile.validator
            observer_type = _WalletObserver
            if getattr(wallet_profile, "pin_endpoints", False):
                from omega_chain_wallet.faucets import public_endpoint_destination

                for endpoint in (observer_url, deploy_url):
                    destination, _ = public_endpoint_destination(endpoint)
                    pins.setdefault(_connection_key(endpoint), urllib.parse.urlsplit(str(destination)).hostname)
        url = os.getenv("CHAIN_DEPLOY_URL", "http://127.0.0.1:40413") if deploy_url is None else deploy_url
        self.http = _http_opener(pins)
        self.pinned_wallet_profile = bool(pins)
        self.shard = os.getenv("CHAIN_SHARD_ID", "root") if shard is None else shard
        self.network = os.getenv("CHAIN_NETWORK_ID", "testnet") if network is None else network
        self.observer = observer_type(os.getenv("CHAIN_OBSERVER_URL", DEFAULT_OBSERVER) if observer_url is None else observer_url,
                                      shard_id=self.shard, network_id=self.network,
                                      timeout=os.getenv("CHAIN_QUERY_TIMEOUT", "30"))
        if pins:
            self.observer._http = _http_opener(pins)
        if url in (ASI_TESTNET_VALIDATOR, ASI_TESTNET_VALIDATOR + "/"):
            self.base = ASI_TESTNET_VALIDATOR
            if self.network != "ASItestnet" or self.observer.observer != ASI_TESTNET_RPC or self.shard not in ASI_TESTNET_CHECKPOINTS:
                raise ChainError("wrong_chain", "Configure the paired ASItestnet endpoints and a known public shard")
            self.public_genesis_hash, self._genesis_deploy = ASI_TESTNET_CHECKPOINTS[self.shard]
        elif isinstance(url, str) and url.removesuffix("/") in SFI_VALIDATOR_URLS:
            if self.observer.observer != SFI_OBSERVER:
                raise ChainError("wrong_chain", "Configure the paired SFI testnet observer and validator")
            self.base = SFI_VALIDATOR
        else:
            if wallet_profile is None:
                self.base = _observer_url(url)
            else:
                from omega_chain_wallet.networks import node_endpoint
                self.base = node_endpoint(url, validator=True)
            if SFI_OBSERVER in (self.base, self.observer.observer):
                raise ChainError("wrong_chain", "Configure the paired SFI testnet observer and validator")
            if ASI_TESTNET_RPC in (self.base, self.observer.observer):
                raise ChainError("wrong_chain", "The ASI public testnet requires its /validator write endpoint")

    def request(self, path, payload=None):
        body = None if payload is None else json.dumps(payload).encode()
        base = self.base
        if base == ASI_TESTNET_VALIDATOR and (path.startswith("deploy/") or path == "data-at-name-by-block-hash"):
            base = ASI_TESTNET_RPC
        req = urllib.request.Request(base + "/api/" + path, data=body,
                                     headers={"Content-Type": "application/json"})
        try:
            with self.http.open(req, timeout=10) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            with exc:
                reason = exc.read(1000).decode(errors="replace")
            raise ChainError("node_error", f"{path}: HTTP {exc.code} {reason}", http_status=exc.code) from None

    def writer_status(self):
        status = self.request("status")
        if (status.get("networkId") != self.network or status.get("shardId") != self.shard
                or status.get("isReady") is not True or status.get("isReadOnly") is not False):
            raise ChainError("wrong_chain", "The deploy endpoint must be a ready writer on the configured network and shard")
        if self.base == SFI_VALIDATOR and status.get("isValidator") is not True:
            raise ChainError("wrong_chain", "The SFI write endpoint must report a validator")
        if self.base == ASI_TESTNET_VALIDATOR:
            proof = self.request("deploy-finalization-status/" + self._genesis_deploy)
            if (status.get("isValidator") is not True or proof.get("state") != "Finalized"
                    or proof.get("latest_block_hash") != self.public_genesis_hash):
                raise ChainError("wrong_chain", "Public validator did not confirm the ASI testnet genesis block")
        return status

    def prepare(self, term, *, wallet_public_key=None):
        status = self.writer_status()
        # Both APIs call this field minPhloPrice. Its JSON type identifies the
        # deploy schema even when the nodes advertise the same version string.
        advertised = status.get("minPhloPrice")
        i64_price = type(advertised) is int
        if not i64_price and not (isinstance(advertised, str) and re.fullmatch(r"[0-9]{1,78}", advertised)):
            raise ValueError("Validator returned an invalid minimum phlo price.")
        key_path = os.getenv("CHAIN_DEPLOY_KEY_FILE") if wallet_public_key is None else None
        public_key = os.getenv("CHAIN_DEPLOY_PUBLIC_KEY") if wallet_public_key is None else wallet_public_key
        if bool(public_key) == bool(key_path):
            raise ValueError("Configure exactly one of CHAIN_DEPLOY_PUBLIC_KEY and CHAIN_DEPLOY_KEY_FILE on the Hive host")
        if self.base == ASI_TESTNET_VALIDATOR:
            block = self.observer.finalized_block()["blockNumber"]
        else:
            latest = self.request("last-finalized-block?view=summary")
            block = latest.get("blockInfo", latest)["blockNumber"]
        fields = (time.time_ns() // 1_000_000, block, self.shard, 5_000_000, int(advertised))
        if public_key:
            try:
                from omega_chain_wallet import Wallet
            except ModuleNotFoundError as exc:
                raise ValueError("Install omega-chain-wallet with its dependencies on the Hive host") from exc
            public_key = public_key.lower()
            signer = partial(Wallet.from_env().sign_digest, public_key)
            try:
                return _signed_deploy(term, *fields, public_key, signer, i64_price=i64_price)
            except OSError:
                raise ValueError("Could not access the configured signing wallet") from None
        key = Path(key_path).read_text().strip()
        if not re.fullmatch("[0-9a-fA-F]{64}", key):
            raise ValueError("Signer file must contain one 32-byte hex private key")
        return sign(term, key, *fields, i64_price=i64_price)

    def submit(self, signed):
        return self.request("deploy", signed)

    def receipt(self, deploy_id):
        if not re.fullmatch("[0-9a-f]{16,144}", deploy_id):
            raise ValueError("Invalid deploy signature")
        status = self.request("deploy-finalization-status/" + deploy_id)
        state = status["state"]
        if state in ("Failed", "Expired", "Rejected"):
            return {"state": "refused", "id": deploy_id, "message": state}
        if state != "Finalized":
            return {"state": "pending", "id": deploy_id, "message": state}
        try:
            detail = self.request("deploy/" + deploy_id)
        except ChainError as exc:
            if self.base == ASI_TESTNET_VALIDATOR and exc.http_status == 404:
                return {"state": "pending", "id": deploy_id}
            raise
        if self.base == ASI_TESTNET_VALIDATOR and detail.get("blockHash") != status.get("latest_block_hash"):
            return {"state": "pending", "id": deploy_id}
        if detail.get("errored") or detail.get("systemDeployError"):
            return {"state": "refused", "id": deploy_id, "message": "Deploy execution failed"}
        result = self.request("data-at-name-by-block-hash", {
            "name": {"UnforgDeploy": {"data": deploy_id}}, "blockHash": detail["blockHash"],
            "usePreStateHash": False})
        values = [decode(item) for item in result["expr"]]
        if len(values) != 1:
            return {"state": "unknown", "id": deploy_id, "message": "Finalized without one contract result"}
        return {"state": "committed", "id": deploy_id, "value": values[0]}
