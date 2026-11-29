from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass
from typing import Any

import pyrogram
from pyrogram import errors

from tgtransfer.config import Settings
from tgtransfer.crypto import SessionCipher, SessionCryptoError
from tgtransfer.db.repositories import Repositories
from tgtransfer.telegram.limits import MAX_PARALLEL_UPLOAD_TRANSMISSIONS
from tgtransfer.telegram.pyrogram_gateway import PyrogramGateway
from tgtransfer.telegram.upload import TransferClient
from tgtransfer.utils import truncate

log = logging.getLogger("tgtransfer.accounts")


class AccountError(RuntimeError):
    pass


@dataclass
class LoginResult:
    status: str
    account_id: str | None = None
    label: str | None = None
    username: str | None = None
    user_id: int | None = None


@dataclass
class _PendingLogin:
    client: pyrogram.Client
    phone: str
    phone_code_hash: str | None = None
    stage: str = "code"


class AccountManager:
    def __init__(
        self,
        settings: Settings,
        repos: Repositories,
        cipher: SessionCipher,
    ):
        self.settings = settings
        self.repos = repos
        self.cipher = cipher
        self._pending: dict[int, _PendingLogin] = {}
        self._pool = AccountPool(settings, repos, cipher)
        self._login_lock = asyncio.Lock()

    async def begin_login(self, user_id: int, phone: str) -> None:
        phone = phone.strip().replace(" ", "")
        if not phone.startswith("+") or not phone[1:].isdigit() or len(phone) < 8:
            raise AccountError("Send the phone number in international format, for example +15551234567")
        async with self._login_lock:
            await self.cancel_login(user_id)
            client = pyrogram.Client(
                name=f"login_{user_id}_{uuid.uuid4().hex[:6]}",
                api_id=self.settings.api_id,
                api_hash=self.settings.api_hash,
                in_memory=True,
                no_updates=True,
                workers=2,
            )
            try:
                await client.connect()
                sent = await client.send_code(phone)
            except errors.FloodWait as exc:
                await self._safe_stop(client)
                raise AccountError(
                    f"Telegram asked to wait {int(getattr(exc, 'value', 0))} seconds before requesting another code"
                ) from exc
            except Exception as exc:
                await self._safe_stop(client)
                raise AccountError(self._friendly_error(exc)) from exc
            self._pending[user_id] = _PendingLogin(
                client=client,
                phone=phone,
                phone_code_hash=getattr(sent, "phone_code_hash", None),
                stage="code",
            )

    async def submit_code(self, user_id: int, code: str) -> LoginResult:
        pending = self._pending.get(user_id)
        if not pending or pending.stage != "code":
            raise AccountError("No login is in progress")
        code = code.strip().replace(" ", "")
        if not code:
            raise AccountError("The login code is empty")
        try:
            await pending.client.sign_in(
                phone_number=pending.phone,
                phone_code_hash=pending.phone_code_hash,
                phone_code=code,
            )
        except errors.SessionPasswordNeeded:
            pending.stage = "password"
            return LoginResult(status="password_required")
        except errors.PhoneCodeInvalid:
            raise AccountError("That login code is invalid. Try again or /cancel")
        except errors.PhoneCodeExpired:
            await self.cancel_login(user_id)
            raise AccountError("That login code expired. Start again with /accounts")
        except errors.FloodWait as exc:
            raise AccountError(
                f"Telegram asked to wait {int(getattr(exc, 'value', 0))} seconds"
            ) from exc
        except Exception as exc:
            raise AccountError(self._friendly_error(exc)) from exc
        return await self._finish_login(user_id, pending)

    async def submit_password(self, user_id: int, password: str) -> LoginResult:
        pending = self._pending.get(user_id)
        if not pending or pending.stage != "password":
            raise AccountError("No two-step verification password is expected")
        try:
            await pending.client.check_password(password)
        except errors.PasswordHashInvalid:
            raise AccountError("That two-step verification password is incorrect")
        except errors.FloodWait as exc:
            raise AccountError(
                f"Telegram asked to wait {int(getattr(exc, 'value', 0))} seconds"
            ) from exc
        except Exception as exc:
            raise AccountError(self._friendly_error(exc)) from exc
        return await self._finish_login(user_id, pending)

    async def _finish_login(self, user_id: int, pending: _PendingLogin) -> LoginResult:
        try:
            session_string = await pending.client.export_session_string()
            me = pending.client.me or await pending.client.get_me()
        except Exception as exc:
            await self.cancel_login(user_id)
            raise AccountError(self._friendly_error(exc)) from exc
        username = getattr(me, "username", None)
        label = f"@{username}" if username else truncate(pending.phone, 20)
        encrypted = self.cipher.encrypt(session_string)
        account_id = await self.repos.accounts.add(
            user_id=user_id,
            phone=pending.phone,
            session_encrypted=encrypted,
            label=label,
            telegram_user_id=getattr(me, "id", None),
            username=username,
        )
        active = await self.repos.users.get_active_account(user_id)
        if not active:
            await self.repos.users.set_active_account(user_id, account_id)
        await self.cancel_login(user_id)
        log.info(
            "linked Telegram account",
            extra={"user_id": user_id, "account_id": account_id},
        )
        return LoginResult(
            status="done",
            account_id=account_id,
            label=label,
            username=username,
            user_id=getattr(me, "id", None),
        )

    async def cancel_login(self, user_id: int) -> None:
        pending = self._pending.pop(user_id, None)
        if pending:
            await self._safe_stop(pending.client)

    async def delete_account(self, user_id: int, account_id: str) -> bool:
        if user_id in self._pending:
            await self.cancel_login(user_id)
        await self._pool.disconnect(account_id)
        deleted = await self.repos.accounts.delete(user_id, account_id)
        if deleted:
            active = await self.repos.users.get_active_account(user_id)
            if active == account_id:
                remaining = await self.repos.accounts.list(user_id)
                await self.repos.users.set_active_account(
                    user_id, remaining[0]["account_id"] if remaining else None
                )
            await self.repos.mappings.delete_for_scope(account_id)
            log.info(
                "deleted linked account",
                extra={"user_id": user_id, "account_id": account_id},
            )
        return deleted

    async def switch_account(self, user_id: int, account_id: str) -> bool:
        account = await self.repos.accounts.get(user_id, account_id)
        if not account:
            return False
        await self.repos.users.set_active_account(user_id, account_id)
        return True

    async def get_gateway(self, user_id: int, account_id: str) -> PyrogramGateway:
        account = await self.repos.accounts.get(user_id, account_id)
        if not account:
            raise AccountError("That linked account was not found")
        return await self._pool.acquire(account)

    async def stop(self) -> None:
        for user_id in list(self._pending):
            await self.cancel_login(user_id)
        await self._pool.disconnect_all()

    async def _safe_stop(self, client: pyrogram.Client) -> None:
        try:
            if client.is_connected:
                await client.stop()
        except Exception:
            pass

    def _friendly_error(self, exc: BaseException) -> str:
        if isinstance(exc, (errors.AuthKeyUnregistered, errors.UserDeactivated, errors.AuthKeyInvalid)):
            return "This Telegram account is no longer authorized. Remove it and add it again"
        if isinstance(exc, errors.PhoneNumberBanned):
            return "Telegram has banned this phone number"
        if isinstance(exc, errors.PhoneNumberInvalid):
            return "Telegram rejected this phone number"
        if isinstance(exc, errors.ApiIdInvalid):
            return "The configured API_ID/API_HASH pair is invalid"
        if isinstance(exc, errors.PasswordRecoveryNa):
            return "This account uses a recovery password instead of 2FA; sign in with the official app first"
        return "Telegram login failed. Check the details and try again"


class AccountPool:
    def __init__(self, settings: Settings, repos: Repositories, cipher: SessionCipher):
        self.settings = settings
        self.repos = repos
        self.cipher = cipher
        self._clients: dict[str, pyrogram.Client] = {}
        self._gateways: dict[str, PyrogramGateway] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._guard = asyncio.Lock()

    async def _lock_for(self, account_id: str) -> asyncio.Lock:
        async with self._guard:
            lock = self._locks.get(account_id)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[account_id] = lock
            return lock

    async def acquire(self, account: dict[str, Any]) -> PyrogramGateway:
        account_id = account["account_id"]
        lock = await self._lock_for(account_id)
        async with lock:
            existing = self._gateways.get(account_id)
            if existing and existing.client.is_connected:
                return existing
            try:
                session_string = self.cipher.decrypt(account["session"])
            except SessionCryptoError as exc:
                raise AccountError(
                    "The stored session cannot be decrypted. The encryption key changed or the key is missing"
                ) from exc
            upload_transmissions = min(
                MAX_PARALLEL_UPLOAD_TRANSMISSIONS,
                max(1, self.settings.upload_parallel_workers),
            )
            client = TransferClient(
                name=f"account_{account_id}",
                api_id=self.settings.api_id,
                api_hash=self.settings.api_hash,
                session_string=session_string,
                in_memory=True,
                no_updates=True,
                max_concurrent_transmissions=upload_transmissions,
                upload_part_workers=upload_transmissions,
                upload_connections=self.settings.upload_parallel_connections,
                download_part_workers=self.settings.download_parallel_workers,
                download_request_timeout=self.settings.download_request_timeout,
                download_request_interval=self.settings.download_request_interval,
                floodwait_margin=self.settings.floodwait_margin,
                workers=4,
            )
            try:
                await client.start()
            except errors.AuthKeyUnregistered as exc:
                await self._silent_stop(client)
                raise AccountError("This account session is no longer valid. Remove and re-add it") from exc
            except errors.FloodWait as exc:
                await self._silent_stop(client)
                raise AccountError(
                    f"This account is rate limited for {int(getattr(exc, 'value', 0))} seconds"
                ) from exc
            except Exception as exc:
                await self._silent_stop(client)
                raise AccountError("Could not open this linked account") from exc
            gateway = PyrogramGateway(client, account_id, self.settings)
            self._clients[account_id] = client
            self._gateways[account_id] = gateway
            await self.repos.accounts.touch(account["user_id"], account_id)
            log.info(
                "opened linked account client: upload_transmissions=%s (configured=%s)",
                upload_transmissions,
                self.settings.upload_parallel_workers,
                extra={
                    "account_id": account_id,
                    "upload_transmissions": upload_transmissions,
                    "configured_upload_transmissions": self.settings.upload_parallel_workers,
                },
            )
            return gateway

    async def disconnect(self, account_id: str) -> None:
        lock = await self._lock_for(account_id)
        async with lock:
            gateway = self._gateways.pop(account_id, None)
            client = self._clients.pop(account_id, None)
            if gateway:
                try:
                    await gateway.stop()
                except Exception:
                    pass
            elif client:
                await self._silent_stop(client)

    async def disconnect_all(self) -> None:
        for account_id in list(self._gateways):
            await self.disconnect(account_id)
        for client in list(self._clients.values()):
            await self._silent_stop(client)
        self._clients.clear()

    async def _silent_stop(self, client: pyrogram.Client) -> None:
        try:
            if client.is_connected:
                await client.stop()
        except Exception:
            pass
