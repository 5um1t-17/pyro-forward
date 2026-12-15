from __future__ import annotations

from typing import Any

from tgtransfer.bot.icons import button as B, markup as M

from tgtransfer.transfer.captions import quick_caption_flags


def main_menu(is_admin: bool = False) -> M:
    rows = [
        [B("⇄ New transfer", callback_data="wiz:start"), B("Accounts", callback_data="menu:accounts")],
        [B("Saved jobs", callback_data="menu:jobs"), B("Settings", callback_data="menu:settings")],
        [B("Statistics", callback_data="menu:stats"), B("Help", callback_data="menu:help")],
    ]
    if is_admin:
        rows.append([B("Admin tools", callback_data="menu:admin")])
    rows.append([B("Close", callback_data="menu:close")])
    return M(rows)


def back_close(back_data: str) -> M:
    # This keyboard is shared by wizard, login, settings, help, and admin prompts.
    # A wizard-only callback silently did nothing outside a wizard.
    return M([[B("Back", callback_data=back_data), B("Close", callback_data="menu:close")]])


def ensure_close(markup: M | None, callback_data: str) -> M | None:
    """Add the same predictable menu-close control used throughout the old UI."""
    if markup is None:
        return None
    rows = [list(row) for row in markup.inline_keyboard]
    if not any(
        button.text.strip().removeprefix("❌ ").lower() == "close"
        or (button.callback_data or "").endswith(":close")
        for row in rows
        for button in row
    ):
        rows.append([B("Close", callback_data=callback_data)])
    return M(rows)


def accounts_keyboard(accounts: list[dict], active_id: str | None, page: int, pages: int) -> M:
    rows = []
    for account in accounts:
        label = account.get("label") or account["account_id"]
        prefix = "✓ " if account["account_id"] == active_id else ""
        rows.append(
            [
                B(
                    f"{prefix}{label}",
                    callback_data=f"acct:view:{account['account_id']}",
                )
            ]
        )
    rows.append([B("Add account", callback_data="acct:add")])
    if pages > 1:
        rows.append(
            [
                B("Prev", callback_data=f"acct:page:{max(0, page - 1)}"),
                B("Next", callback_data=f"acct:page:{min(pages - 1, page + 1)}"),
            ]
        )
        rows.append([B(f"Page {page + 1} of {pages}", callback_data="acct:noop")])
    rows.append([B("Main menu", callback_data="menu:main")])
    return M(rows)


def account_actions(account_id: str, is_active: bool) -> M:
    rows = []
    if not is_active:
        rows.append([
            B("Make active", callback_data=f"acct:switch:{account_id}"),
            B("Delete", callback_data=f"acct:delete:{account_id}"),
        ])
    else:
        rows.append([B("Delete", callback_data=f"acct:delete:{account_id}")])
    rows.append([B("Back", callback_data="menu:accounts"), B("Main menu", callback_data="menu:main")])
    return M(rows)


def confirm_delete_account(account_id: str) -> M:
    return M(
        [
            [
                B("Yes, remove account", callback_data=f"acct:delete_yes:{account_id}"),
                B("Cancel", callback_data=f"acct:view:{account_id}"),
            ],
        ]
    )


def task_card_keyboard(
    run_id: str,
    *,
    index: int,
    total: int,
    paused: bool,
    multiple: bool,
) -> M:
    rows = []
    if total > 1:
        rows.append(
            [
                B("Previous", callback_data="pg:prev"),
                B("Next", callback_data="pg:next"),
            ]
        )
        rows.append([B(f"Message {index + 1} of {total}", callback_data="pg:noop")])
    rows.append(
        [
            B("Resume" if paused else "Pause", callback_data=f"pg:{'resume' if paused else 'pause'}:{run_id}"),
            B("Skip current", callback_data=f"pg:skip:{run_id}"),
        ]
    )
    rows.append([B("Refresh", callback_data="pg:refresh"), B("Stop transfer", callback_data=f"pg:stop:{run_id}")])
    rows.append([B("Task details", callback_data=f"pg:details:{run_id}:0")])
    if multiple:
        rows.append(
            [
                B("Pause all", callback_data="pg:pause_all"),
                B("Resume all", callback_data="pg:resume_all"),
            ]
        )
    return M(rows, style_scope=f"transfer:{run_id}")


def no_tasks_keyboard() -> M:
    return M([[B("Main menu", callback_data="menu:main")]])


def job_actions(job_id: str, enabled: bool) -> M:
    return M(
        [
            [B("Run now", callback_data=f"job:run:{job_id}")],
            [B("Edit job", callback_data=f"job:edit:{job_id}"), B("Delete job", callback_data=f"job:delete:{job_id}")],
            [B("Disable" if enabled else "Enable", callback_data=f"job:toggle:{job_id}")],
            [B("Back", callback_data="menu:jobs"), B("Main menu", callback_data="menu:main")],
        ]
    )


def confirm_delete_job(job_id: str) -> M:
    return M(
        [
            [
                B("Yes, delete job", callback_data=f"job:delete_yes:{job_id}"),
                B("Cancel", callback_data=f"job:view:{job_id}"),
            ],
        ]
    )


def settings_keyboard(settings: dict, defaults: Any) -> M:
    delay = settings.get("default_delay_seconds")
    delay = defaults.default_delay_seconds if delay is None else float(delay)
    retry = settings.get("retry_count")
    retry = defaults.default_retry_count if retry is None else int(retry)
    caption_set = bool(settings.get("custom_caption"))
    rows = [
        [B(f"Delay: {delay:g}s", callback_data="set:delay"), B(f"Retry: {'Unlimited' if retry == 0 else retry}", callback_data="set:retry")],
        [B("Custom caption: " + ("Edit" if caption_set else "Set"), callback_data="set:caption"), B("Batch / DW settings", callback_data="set:quick_settings")],
    ]
    if caption_set:
        rows.append([B("Clear saved caption", callback_data="set:caption_clear")])
    rows.extend([
        [B("Task history", callback_data="set:history:0"), B("Timezone", callback_data="set:timezone")],
        [B("Main menu", callback_data="menu:main")],
    ])
    return M(rows)


def quick_settings_keyboard(settings: dict) -> M:
    original, saved = quick_caption_flags(settings)
    thumbnail_mode = settings.get("quick_thumbnail_mode", "preserve")
    thumbnail_choices = [
        ("preserve", "Keep source; random fallback"),
        ("first_frame", "First frame"),
        ("best_frame", "Random sharp frame"),
    ]
    switches = [
        ("original", "Keep original caption", original),
        ("custom", "Use saved caption", saved),
    ]
    return M([
        [B(f"{label}: {'On' if enabled else 'Off'}",
           callback_data=f"set:quick_settings:{field}:{int(not enabled)}")
         for field, label, enabled in switches],
        *[
            [
                B(
                    f"{'✓ ' if mode == thumbnail_mode else ''}{label}",
                    callback_data=f"set:quick_settings:thumbnail:{mode}",
                )
                for mode, label in thumbnail_choices[start:start + 2]
            ]
            for start in range(0, len(thumbnail_choices), 2)
        ],
        [B("Back to settings", callback_data="menu:settings")],
    ])


def admin_keyboard() -> M:
    return M(
        [
            [B("Authorized users", callback_data="menu:users"), B("Authorize user", callback_data="menu:authorize")],
            [B("Revoke access", callback_data="menu:revoke"), B("Main menu", callback_data="menu:main")],
        ]
    )


def contact_keyboard(contact_url: str) -> M | None:
    if not contact_url:
        return None
    if contact_url.startswith("https://t.me/"):
        label = "Contact admin"
    else:
        label = "Contact"
    return M([[B(label, url=contact_url)]])


def jobs_list_buttons(jobs: list[dict], page: int, pages: int) -> list[list]:
    from tgtransfer.transfer.models import TransferConfig

    rows = []
    for job in jobs:
        config = TransferConfig.from_dict(job["config"])
        number = page * 5 + len(rows) + 1
        name = config.title or f"{config.source.title} → {', '.join(d.label for d in config.destinations)}"
        rows.append([B(f"{number:02d} · Download · {name}"[:60], callback_data=f"job:view:{job['job_id']}")])
    if pages > 1:
        rows.append(
            [
                B("Prev", callback_data=f"job:page:{max(0, page - 1)}"),
                B("Next", callback_data=f"job:page:{min(pages - 1, page + 1)}"),
            ]
        )
        rows.append([B(f"Page {page + 1} of {pages}", callback_data="job:noop")])
    rows.append([B("Main menu", callback_data="menu:main")])
    return rows
