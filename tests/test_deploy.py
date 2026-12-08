"""Host-side F1R3node serialization and finalization regressions."""
import importlib.util
from io import BytesIO
import os
import socket
import sys
import tempfile
import urllib.error
import urllib.request
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "host"), str(ROOT / "modules/chain_observer/src")]
from chain_observer import ASI_TESTNET_RPC, ChainError
from omega_chain_deploy import ASI_TESTNET_GENESIS, ASI_TESTNET_GENESIS_DEPLOY, ASI_TESTNET_VALIDATOR, Deployer, sign


class DeployTests(unittest.TestCase):
    def test_sfi_profile_uses_direct_validator_and_requires_paired_endpoints(self):
        observer, validator = "http://3.68.98.65:83", "http://3.68.98.65:80"
        fields = dict(network="sfi-testnet", shard="root", observer_url=observer, deploy_url=validator)
        for url in (validator, validator + "/validator", "http://3.68.98.65"):
            writer = Deployer(**(fields | {"deploy_url": url}))
            self.assertEqual(writer.base, validator)
            with patch.object(writer.http, "open", return_value=BytesIO(b"{}")) as http:
                writer.request("status")
                self.assertEqual(http.call_args.args[0].full_url, validator + "/api/status")
        for changes in ({"shard": "testnet"}, {"network": "ASItestnet"}, {"observer_url": validator},
                        {"deploy_url": observer}, {"deploy_url": "http://127.0.0.1:40413"},
                        {"observer_url": "http://127.0.0.1:40453"}, {"deploy_url": validator + "/wrong"}):
            with self.subTest(changes=changes), self.assertRaises(ChainError):
                Deployer(**(fields | changes))

    def test_rebuilt_public_shard_cannot_attest_with_the_old_genesis(self):
        writer = Deployer(network="ASItestnet", shard="testnet", observer_url=ASI_TESTNET_RPC,
                          deploy_url=ASI_TESTNET_VALIDATOR)
        status = {"networkId": "ASItestnet", "shardId": "testnet", "isReady": True,
                  "isValidator": True, "isReadOnly": False}
        for proved in (ASI_TESTNET_GENESIS, writer.public_genesis_hash):
            proof = {"state": "Finalized", "latest_block_hash": proved}
            with self.subTest(proved=proved), patch.object(writer, "request", side_effect=[status, proof]):
                if proved == ASI_TESTNET_GENESIS:
                    with self.assertRaises(ChainError):
                        writer.writer_status()
                else:
                    self.assertEqual(writer.writer_status(), status)

    def test_split_public_gateway_and_validator_genesis(self):
        env = {"CHAIN_NETWORK_ID": "ASItestnet", "CHAIN_SHARD_ID": "root",
               "CHAIN_OBSERVER_URL": ASI_TESTNET_RPC, "CHAIN_DEPLOY_URL": ASI_TESTNET_VALIDATOR}
        with patch.dict(os.environ, env):
            writer = Deployer()
            for path, payload, host in [("status", None, ASI_TESTNET_VALIDATOR),
                                        ("deploy", {"test": 1}, ASI_TESTNET_VALIDATOR),
                                        ("deploy-finalization-status/ab", None, ASI_TESTNET_VALIDATOR),
                                        ("deploy/ab", None, ASI_TESTNET_RPC),
                                        ("data-at-name-by-block-hash", {}, ASI_TESTNET_RPC)]:
                with patch.object(writer.http, "open", return_value=BytesIO(b"{}")) as opened:
                    writer.request(path, payload)
                    self.assertEqual(opened.call_args.args[0].full_url, host + "/api/" + path)
            status = {"networkId": "ASItestnet", "shardId": "root", "isReady": True,
                      "isValidator": True, "isReadOnly": False}
            proof = {"state": "Finalized", "latest_block_hash": ASI_TESTNET_GENESIS}
            with patch.object(writer, "request", side_effect=[status, proof]) as request:
                self.assertEqual(writer.writer_status(), status)
                request.assert_called_with("deploy-finalization-status/" + ASI_TESTNET_GENESIS_DEPLOY)
            with patch.object(writer, "request", side_effect=[status, {**proof, "latest_block_hash": "0"*64}]):
                with self.assertRaises(ChainError):
                    writer.writer_status()
            with patch.dict(os.environ, {"CHAIN_OBSERVER_URL": "http://localhost:40453"}):
                with self.assertRaises(ChainError):
                    Deployer()

            final = {"state": "Finalized", "latest_block_hash": "ab"*32}
            for lag in (ChainError("missing", "Observer catching up", http_status=404), {"blockHash": "cd"*32}):
                with patch.object(writer, "request", side_effect=[final, lag]):
                    self.assertEqual(writer.receipt("aa"*70)["state"], "pending")
            result = {"expr": [{"ExprString": {"data": "ok"}}]}
            with patch.object(writer, "request", side_effect=[final, {"blockHash": "ab"*32}, result]):
                self.assertEqual(writer.receipt("aa"*70)["value"], "ok")

    @unittest.skipUnless(importlib.util.find_spec("omega_chain_wallet"), "requires the host wallet")
    def test_personal_wallet_deploy_pins_validator_and_preserves_host_and_sni(self):
        from dataclasses import replace

        from omega_chain_deploy import _PinnedHTTPSConnection
        from omega_chain_wallet.networks import NetworkProfile

        fields = dict(name="Remote", chain="labnet", shard="root",
                      observer="https://observer.example:8443", validator="https://validator.example:8444")
        profile = replace(NetworkProfile.parse(fields), pin_endpoints=True)
        lookups = {}

        def rebind_after_first_answer(host, port, **kwargs):
            lookups[host] = lookups.get(host, 0) + 1
            address = ({"observer.example": "93.184.216.34", "validator.example": "8.8.8.8"}
                       if lookups[host] == 1 else {"observer.example": "127.0.0.1",
                                                   "validator.example": "169.254.169.254"})[host]
            return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (address, port))]

        with patch("omega_chain_wallet.faucets.socket.getaddrinfo", side_effect=rebind_after_first_answer):
            writer = Deployer(wallet_profile=profile)
        self.assertTrue(writer.pinned_wallet_profile)

        request = urllib.request.Request("https://validator.example:8444/api/status")
        with patch("omega_chain_deploy.socket.create_connection", side_effect=OSError("stop after connect")) as connect:
            with self.assertRaises(urllib.error.URLError):
                writer.http.open(request, timeout=1)
        self.assertEqual(connect.call_args.args[0], ("8.8.8.8", 8444))
        self.assertEqual(lookups, {"observer.example": 1, "validator.example": 1})

        sock = unittest.mock.MagicMock()
        connection = _PinnedHTTPSConnection("validator.example:8444", pinned_ip="8.8.8.8")
        context = unittest.mock.MagicMock()
        context.wrap_socket.return_value = sock
        connection._context = context
        with patch("omega_chain_deploy.socket.create_connection", return_value=sock) as connect:
            connection.connect()
        connection.putrequest("GET", "/api/status")
        connection.endheaders()
        sent = b"".join(call.args[0] for call in sock.sendall.call_args_list)
        self.assertIn(b"Host: validator.example:8444\r\n", sent)
        context.wrap_socket.assert_called_once_with(sock, server_hostname="validator.example")
        self.assertEqual(connect.call_args.args[0], ("8.8.8.8", 8444))
        connection.close()

    @unittest.skipUnless(importlib.util.find_spec("omega_chain_wallet"), "install the host wallet")
    def test_explicit_profiles_keep_separate_observers_during_prepare(self):
        env = {"CHAIN_NETWORK_ID": "localnet", "CHAIN_OBSERVER_URL": "http://localhost:40453",
               "CHAIN_SHARD_ID": "local-shard", "CHAIN_DEPLOY_URL": "http://localhost:40413"}
        with patch.dict(os.environ, env):
            local = Deployer()
            public = Deployer(network="ASItestnet", shard="root", observer_url=ASI_TESTNET_RPC,
                              deploy_url=ASI_TESTNET_VALIDATOR)
            self.assertEqual(local.observer.observer, "http://localhost:40453")
            self.assertEqual(public.observer.network_id, "ASItestnet")
            with patch.object(public, "writer_status", return_value={"minPhloPrice": 1}), \
                    patch.object(public.observer, "finalized_block", return_value={"blockNumber": 42}), \
                    patch("omega_chain_deploy._signed_deploy", return_value={}) as sign:
                public.prepare("Nil", wallet_public_key="04" + "0" * 128)
            self.assertEqual(sign.call_args.args[2:4], (42, "root"))
            self.assertEqual(os.environ["CHAIN_SHARD_ID"], "local-shard")

    @unittest.skipUnless(importlib.util.find_spec("coincurve"), "install the deploy extra")
    def test_matches_independent_uint256_deploy_signer(self):
        signed = sign("new out in { out!(42) }", "1".zfill(64), 123456789, 7, "root", 5_000_000, 1)
        self.assertEqual(signed["data"]["phloPrice"], "1")
        self.assertEqual(signed["signature"],
                         "304402200a560a7d42b9cc8a8d4778e76a4563d97bcbdcb2a87ffb294a47acdafcbde7b0"
                         "02204ecbd57571180fa2f5734c3d716140297f78e13effde8c7cce7bdd231dbbcf03")

    @unittest.skipUnless(importlib.util.find_spec("omega_chain_wallet"), "requires the optional host wallet")
    def test_prepare_uses_validator_price_schema_for_wallet_and_file(self):
        from omega_chain_wallet import Wallet

        # protoc --encode=casper.DeployDataProto using the node's int64 and
        # uint256 schemas, followed by BLAKE2b-256 and deterministic secp256k1.
        vectors = [(1, "3044022044c1a725f988faf14fdcee954ae59983c02ae2b7d4fd30ea8c3721cfd27c0760"
                       "022020c0cfb8b644e238cd269881d58ba5d457ec7a7bd8e600331f41dc29b8017bfe"),
                   ("1", "304402200a560a7d42b9cc8a8d4778e76a4563d97bcbdcb2a87ffb294a47acdafcbde7b0"
                         "02204ecbd57571180fa2f5734c3d716140297f78e13effde8c7cce7bdd231dbbcf03")]
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        path = root / "signer.hex"
        path.write_text("1".zfill(64))
        self.enterContext(patch.dict(os.environ, {"OMEGA_CHAIN_WALLET_DIR": str(root / "wallet"),
            "OMEGA_CHAIN_WALLET_CONFIG_DIR": str(root / "config"), "CHAIN_DEPLOY_PUBLIC_KEY": "",
            "CHAIN_DEPLOY_KEY_FILE": str(path)}))
        wallet = Wallet.from_env()
        wallet.initialize()
        public = wallet.import_secret(bytes.fromhex(path.read_text()))
        writer = Deployer(network="labnet", shard="root", observer_url="http://localhost:40453",
                          deploy_url="http://localhost:40413")
        self.enterContext(patch.object(writer, "request", return_value={"blockNumber": 7}))
        self.enterContext(patch("omega_chain_deploy.time.time_ns", return_value=123456789000000))
        for price, signature in vectors:
            with self.subTest(price=price), patch.object(writer, "writer_status", return_value={"minPhloPrice": price}):
                for key in (public, None):
                    tx = writer.prepare("new out in { out!(42) }", wallet_public_key=key)
                    self.assertIs(type(tx["data"]["phloPrice"]), type(price))
                    self.assertEqual((tx["data"]["phloPrice"], tx["signature"]), (price, signature))
        with patch.object(Wallet, "sign_digest", side_effect=AssertionError("signed an invalid price")):
            for price in (-1, 2**63, str(2**256), True, 1.5, None, "1.0"):
                with self.subTest(price=price), patch.object(writer, "writer_status", return_value={"minPhloPrice": price}):
                    with self.assertRaisesRegex(ValueError, "(?i)phlo price"):
                        writer.prepare("Nil", wallet_public_key=public)

    @unittest.skipUnless(importlib.util.find_spec("omega_chain_wallet"), "requires the optional host wallet")
    def test_wallet_and_file_sign_the_same_deploy(self):
        from omega_chain_wallet import Wallet

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            env = {"OMEGA_CHAIN_WALLET_DIR": str(root / "vault"), "OMEGA_CHAIN_WALLET_CONFIG_DIR": str(root / "config"),
                   "CHAIN_DEPLOY_KEY_FILE": "", "CHAIN_DEPLOY_PUBLIC_KEY": ""}
            with patch.dict(os.environ, env):
                wallet = Wallet.from_env()
                wallet.initialize()
                key = os.urandom(32)
                public = wallet.import_secret(key)
                writer = Deployer()
                status = {"networkId": writer.network, "shardId": writer.shard, "isReady": True,
                          "isReadOnly": False, "minPhloPrice": "1"}
                finalized = {"blockInfo": {"blockNumber": 7}}
                with patch.object(writer, "request", side_effect=[status, finalized] * 3), \
                        patch("omega_chain_deploy.time.time_ns", return_value=123456789000000):
                    path = root / "old.hex"
                    path.write_text(key.hex())
                    with patch.dict(os.environ, {"CHAIN_DEPLOY_KEY_FILE": str(path)}):
                        original = writer.prepare("new out in { out!(42) }")
                    with patch.dict(os.environ, {"CHAIN_DEPLOY_PUBLIC_KEY": public.upper()}):
                        self.assertEqual(writer.prepare("new out in { out!(42) }"), original)
                    with patch.dict(os.environ, {"CHAIN_DEPLOY_KEY_FILE": str(root / "other-signer.hex")}):
                        self.assertEqual(writer.prepare("new out in { out!(42) }", wallet_public_key=public), original)
                with patch.object(writer, "request", return_value=status), patch.dict(os.environ, {
                        "CHAIN_DEPLOY_KEY_FILE": str(path), "CHAIN_DEPLOY_PUBLIC_KEY": public}):
                    with self.assertRaisesRegex(ValueError, "exactly one"):
                        writer.prepare("Nil")
                (wallet.config / "wrapping.key").unlink()
                with patch.object(writer, "request", side_effect=[status, finalized]), \
                        patch.dict(os.environ, {"CHAIN_DEPLOY_PUBLIC_KEY": public}):
                    with self.assertRaises(ValueError):
                        writer.prepare("Nil")

    def test_receipts_require_canonical_finalization_and_one_result(self):
        writer = Deployer()
        sig = "ab" * 70
        for state, want in [("Pending", "pending"), ("Rejected", "refused"), ("Expired", "refused")]:
            with patch.object(writer, "request", return_value={"state": state}):
                self.assertEqual(writer.receipt(sig)["state"], want)
        replies = [{"state": "Finalized"}, {"blockHash": "ba" * 32, "errored": False}, {"expr": []}]
        with patch.object(writer, "request", side_effect=replies):
            self.assertEqual(writer.receipt(sig)["state"], "unknown")
