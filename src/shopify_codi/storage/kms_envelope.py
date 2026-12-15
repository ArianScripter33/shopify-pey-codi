"""Multitenant AWS KMS envelope encryption (AES-256-GCM) with 5-minute TTL cache."""

from __future__ import annotations

import base64
import binascii
import os
import threading
import time
from collections.abc import Callable
from typing import Any

import boto3
from botocore.exceptions import ClientError
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from shopify_codi.domain.exceptions import StateConflictError, ValidationError
from shopify_codi.domain.models import EncryptedMerchantConfig, MerchantSecrets, utc_now_iso


class KmsEnvelopeProvider:
    """Envelope-encrypts and caches per-merchant credentials using 1 AWS KMS CMK + AES-GCM."""

    def __init__(
        self,
        *,
        kms_client: Any | None = None,
        region_name: str = "us-east-1",
        cache_ttl_seconds: int = 300,
        now_epoch_fn: Callable[[], float] | None = None,
    ) -> None:
        self._kms = kms_client or boto3.client("kms", region_name=region_name)
        self._cache_ttl_seconds = max(0, int(cache_ttl_seconds))
        self._now_epoch_fn: Callable[[], float] = now_epoch_fn or time.time
        self._lock = threading.RLock()
        self._cache: dict[tuple[str, int], tuple[float, MerchantSecrets]] = {}

    @staticmethod
    def _encryption_context(shop_domain: str) -> dict[str, str]:
        return {"shop_domain": shop_domain, "purpose": "merchant_secrets"}

    @staticmethod
    def _aad(shop_domain: str, config_version: int) -> bytes:
        return f"{shop_domain}:v{config_version}".encode()

    def encrypt_secrets(
        self,
        secrets: MerchantSecrets,
        *,
        kms_key_id: str,
        config_version: int = 1,
        now_iso: str | None = None,
    ) -> EncryptedMerchantConfig:
        """Generate a KMS DEK, encrypt secrets with AES-256-GCM, and discard the plaintext DEK."""
        if not kms_key_id or not kms_key_id.strip():
            raise ValidationError("kms_key_id must be a non-empty string")
        if config_version < 1:
            raise ValidationError("config_version must be >= 1")

        try:
            resp = self._kms.generate_data_key(
                KeyId=kms_key_id,
                KeySpec="AES_256",
                EncryptionContext=self._encryption_context(secrets.shop_domain),
            )
        except ClientError as exc:
            raise StateConflictError("KMS generate_data_key failed for merchant secrets") from exc

        plaintext_dek: bytes = bytes(resp["Plaintext"])
        encrypted_dek: bytes = bytes(resp["CiphertextBlob"])
        nonce = os.urandom(12)
        aad = self._aad(secrets.shop_domain, config_version)
        plaintext_bytes = secrets.model_dump_json().encode()

        try:
            ciphertext = AESGCM(plaintext_dek).encrypt(nonce, plaintext_bytes, aad)
        finally:
            plaintext_dek = b""

        return EncryptedMerchantConfig(
            shop_domain=secrets.shop_domain,
            kms_key_id=kms_key_id,
            encrypted_data_key_b64=base64.b64encode(encrypted_dek).decode("ascii"),
            nonce_b64=base64.b64encode(nonce).decode("ascii"),
            ciphertext_b64=base64.b64encode(ciphertext).decode("ascii"),
            config_version=config_version,
            updated_at=now_iso or utc_now_iso(),
        )

    def decrypt_secrets(self, config: EncryptedMerchantConfig) -> MerchantSecrets:
        """Decrypt EncryptedMerchantConfig using in-memory TTL cache before calling KMS."""
        cache_key = (config.shop_domain, config.config_version)
        now_epoch = float(self._now_epoch_fn())

        if self._cache_ttl_seconds > 0:
            with self._lock:
                cached = self._cache.get(cache_key)
                if cached is not None:
                    expires_at, secrets = cached
                    if now_epoch < expires_at:
                        return secrets
                    self._cache.pop(cache_key, None)

        try:
            encrypted_dek = base64.b64decode(config.encrypted_data_key_b64, validate=True)
            nonce = base64.b64decode(config.nonce_b64, validate=True)
            ciphertext = base64.b64decode(config.ciphertext_b64, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise StateConflictError("Malformed base64 envelope fields in merchant config") from exc

        if len(nonce) != 12:
            raise StateConflictError("Invalid AES-GCM nonce length in merchant config")

        try:
            resp = self._kms.decrypt(
                CiphertextBlob=encrypted_dek,
                EncryptionContext=self._encryption_context(config.shop_domain),
            )
        except ClientError as exc:
            raise StateConflictError("KMS decrypt failed for merchant config") from exc

        plaintext_dek: bytes = bytes(resp["Plaintext"])
        aad = self._aad(config.shop_domain, config.config_version)
        try:
            plaintext_bytes = AESGCM(plaintext_dek).decrypt(nonce, ciphertext, aad)
        except InvalidTag as exc:
            raise StateConflictError(
                "Merchant config ciphertext or AAD authentication failed"
            ) from exc
        finally:
            plaintext_dek = b""

        try:
            secrets = MerchantSecrets.model_validate_json(plaintext_bytes.decode("utf-8"))
        except Exception as exc:
            raise StateConflictError("Decrypted merchant config failed schema validation") from exc

        if secrets.shop_domain != config.shop_domain:
            raise StateConflictError("Decrypted merchant config shop_domain mismatch")

        if self._cache_ttl_seconds > 0:
            with self._lock:
                self._cache[cache_key] = (now_epoch + self._cache_ttl_seconds, secrets)

        return secrets

    def get_merchant_secrets_cached(self, repo: Any, shop_domain: str) -> MerchantSecrets | None:
        """Return cached MerchantSecrets (0 DDB/KMS calls on hit), or fetch + decrypt from DDB."""
        now_epoch = float(self._now_epoch_fn())
        if self._cache_ttl_seconds > 0:
            with self._lock:
                best_ver = -1
                best_secrets: MerchantSecrets | None = None
                expired_keys: list[tuple[str, int]] = []
                for key, (expires_at, secrets) in self._cache.items():
                    if key[0] != shop_domain:
                        continue
                    if now_epoch < expires_at:
                        if key[1] > best_ver:
                            best_ver = key[1]
                            best_secrets = secrets
                    else:
                        expired_keys.append(key)
                for key in expired_keys:
                    self._cache.pop(key, None)
                if best_secrets is not None:
                    return best_secrets

        config = repo.get_merchant_config(shop_domain)
        if config is None:
            return None
        return self.decrypt_secrets(config)

    def invalidate(self, shop_domain: str | None = None) -> None:
        """Invalidate cached decrypted secrets for one merchant or all merchants."""
        with self._lock:
            if shop_domain is None:
                self._cache.clear()
                return
            for key in [k for k in self._cache if k[0] == shop_domain]:
                self._cache.pop(key, None)
