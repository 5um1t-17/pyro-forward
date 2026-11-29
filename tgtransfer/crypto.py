from __future__ import annotations

from cryptography.fernet import Fernet, InvalidToken

 
class SessionCryptoError(RuntimeError):
    pass


class SessionCipher:
    def __init__(self, key: str | bytes):
        raw = key.encode() if isinstance(key, str) else key
        try:
            self._fernet = Fernet(raw)
        except (ValueError, TypeError) as exc:
            raise SessionCryptoError(
                "SESSION_ENCRYPTION_KEY is not a valid Fernet key. Generate one with "
                "'python -c \"from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())\"'."
            ) from exc

    @staticmethod
    def generate_key() -> str:
        return Fernet.generate_key().decode()

    def encrypt(self, value: str) -> str:
        if value is None:
            raise SessionCryptoError("Cannot encrypt an empty session")
        return self._fernet.encrypt(value.encode("utf-8")).decode("ascii")

    def decrypt(self, token: str) -> str:
        try:
            return self._fernet.decrypt(token.encode("ascii")).decode("utf-8")
        except (InvalidToken, ValueError, TypeError) as exc:
            raise SessionCryptoError(
                "Stored session cannot be decrypted with the configured key"
            ) from exc
