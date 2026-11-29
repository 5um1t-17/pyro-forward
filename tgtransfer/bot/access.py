from __future__ import annotations

from tgtransfer.config import Settings
from tgtransfer.db.repositories import Repositories


class AccessControl:
    def __init__(self, settings: Settings, repos: Repositories):
        self.settings = settings
        self.repos = repos

    def is_admin(self, user_id: int) -> bool:
        return user_id in self.settings.admin_ids

    async def is_authorized(self, user_id: int) -> bool:
        return await self.repos.users.is_authorized(user_id, self.settings.admin_ids)

    def contact_url(self) -> str:
        return self.settings.contact_url

    async def authorized_user_ids(self, limit: int = 50, offset: int = 0):
        return await self.repos.users.list_authorized(limit=limit, offset=offset)
