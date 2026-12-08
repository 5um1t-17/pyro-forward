from __future__ import annotations

import os
import platform
import math
from datetime import timezone
from typing import Any

from tgtransfer.transfer.captions import QUICK_CAPTION_MODES
from tgtransfer.transfer.models import (
    TaskSnapshot,
    TransferConfig,
)
from tgtransfer.utils import (
    format_bytes,
    format_dt,
    format_duration,
    html_escape,
    progress_bar,
    utcnow,
)


def esc(value: Any) -> str:
    return html_escape(str(value if value is not None else ""))


def _percent(current: int, total: int) -> int:
    return max(0, min(100, round(current * 100 / total))) if total > 0 else 0


def _stage_bar(current: int, total: int, *, filled: str, empty: str, width: int = 20) -> str:
    fraction = max(0.0, min(1.0, current / total)) if total > 0 else 0.0
    count = max(0, min(width, round(fraction * width)))
    return filled * count + empty * (width - count)


def _card_duration(seconds: float) -> str:
    hours, remainder = divmod(max(0, int(seconds)), 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}" if hours else f"{minutes:02d}:{secs:02d}"


def _speed_line(speed_bps: float, elapsed: float, current: int, total: int, *, clock: bool = False) -> str:
    duration = _card_duration if clock else format_duration
    speed = max(0.0, speed_bps)
    if speed >= 1024 * 1024:
        rate = f"{speed / (1024 * 1024):.1f} MB/s"
    elif speed >= 1024:
        rate = f"{speed / 1024:.1f} KB/s"
    else:
        rate = f"{speed:.0f} B/s"
    line = f"ϟ {rate} · ◷ {duration(elapsed)} elapsed"
    if speed > 0 and total > current:
        line += f"\n◴ {duration((total - current) / speed)} remaining"
    return line


def _environment_name() -> str:
    override = os.getenv("DEPLOYMENT_ENV", "").strip()
    if override:
        return override[:40]
    if os.getenv("RENDER") or os.getenv("RENDER_SERVICE_ID"):
        return "Render"
    if any(
        os.getenv(marker)
        for marker in (
            "RAILWAY_ENVIRONMENT", "FLY_APP_NAME", "DYNO", "K_SERVICE",
            "AWS_EXECUTION_ENV", "ECS_CONTAINER_METADATA_URI",
            "DIGITALOCEAN_APP_PLATFORM", "KUBERNETES_SERVICE_HOST", "VERCEL",
        )
    ):
        return "VPS / Cloud"
    return "Local" if platform.system() == "Windows" else "VPS / Linux"


def main_menu_text(name: str = "there") -> str:
    safe_name = esc(name or "there")
    return (
        f"👋 <b>Welcome, {safe_name}.</b>\n\n"
        "Transfer messages between Telegram chats.\n\n"
        "<b>Quick start</b>\n"
        "1. Add a Telegram account\n"
        "2. Choose <b>New transfer</b> to download messages\n\n"
        "Choose a section below."
    )


def help_text(*, is_admin: bool = False) -> str:
    result = (
        "❓ <b>Help</b>\n\n"
        "Use the main-menu buttons or send a command directly.\n\n"
        "<b>Commands</b>\n"
        "/start — Main menu\n"
        "/transfer — Create a transfer\n"
        "/batch — Source range → Saved Messages or another chat\n"
        "/dw LINK — One source message → Saved Messages\n"
        "/accounts — Manage accounts\n"
        "/jobs — Saved jobs\n"
        "/settings — Settings\n"
        "/stats — Statistics\n"
        "/status — Active transfers and rate-limit status\n"
        "/help — Show this help\n"
        "/cancel — Cancel the current setup or transfer\n"
        "/skip — Skip the current message during a transfer"
        "\n\n<b>Quick download commands</b>\n"
        "/batch first offers Yes/No for another destination. No uses Saved Messages; Yes asks for a numeric destination ID. "
        "Then send start and end message links (or identifiable forwards) from the same source.\n"
        "/dw LINK saves that one message. Both use your active linked account, which must already be a source member."
    )
    if is_admin:
        result += (
            "\n\n<b>Admin commands</b>\n"
            "/authorize USER_ID — Approve a user\n"
            "/revoke USER_ID — Remove a user's access\n"
            "/authorized_users — Manage approved users\n"
            "/cleanup — Reset deduplication records"
        )
    return result


def unauthorized_text(contact_url: str) -> str:
    text = (
        "<b>Access required</b>\n\n"
        "This bot is private. Ask the administrator to authorize your Telegram account."
    )
    if contact_url:
        text += "\n\nUse the contact button below."
    return text


def accounts_text(accounts: list[dict[str, Any]], active_id: str | None) -> str:
    if not accounts:
        return (
            "♙ <b>Linked accounts</b>\n\n"
            "No Telegram user accounts are linked yet.\n\n"
            "Add an account with phone number, login code, and optional two-step password. "
            "Each account session is encrypted before storage."
        )
    lines = ["♙ <b>Linked accounts</b>", ""]
    for index, account in enumerate(accounts, start=1):
        label = esc(account.get("label") or account["account_id"])
        active = " (active)" if account["account_id"] == active_id else ""
        username = account.get("username")
        extra = f" @{esc(username)}" if username else ""
        lines.append(f"{index}. {label}{extra}{active}")
        lines.append(f"   ID: <code>{esc(account['account_id'])}</code>")
    lines += [
        "",
        "Select an account to make it active or delete it.",
        "A deleted account requires a fresh Telegram login to restore.",
    ]
    return "\n".join(lines)


def account_text(account: dict[str, Any], active: bool) -> str:
    label = esc(account.get("label") or account["account_id"])
    return (
        f"♙ <b>Account: {label}</b>\n\n"
        f"Telegram ID: <code>{esc(account.get('telegram_user_id') or 'unknown')}</code>\n"
        f"Username: {('@' + esc(account['username'])) if account.get('username') else 'none'}\n"
        f"Linked: {format_dt(account.get('created_at'))}\n"
        f"Last used: {format_dt(account.get('last_used_at'))}\n"
        f"Status: {'active' if active else 'inactive'}\n\n"
        "Sessions are encrypted in MongoDB. Losing the encryption key makes every "
        "stored session unrecoverable."
    )


def _reference_file_block(label: str, current: int, total: int, speed: float,
                          elapsed: float, filename: str = "") -> list[str]:
    downloaded = label == "DOWNLOADING"
    if current >= total:
        label = "DOWNLOADED" if downloaded else "UPLOADED"
    bar = _stage_bar(current, total, filled="█" if downloaded else "▬",
                     empty="░" if downloaded else "▱", width=12)
    header = f"{'📥' if downloaded else '📤'} <b>{label}</b>"
    if filename:
        header += f"\n<i>{esc(filename[:52])}</i>"
    return [header, f"<blockquote><code>{bar}</code></blockquote> <b>{_percent(current, total)}%</b>",
            f"{format_bytes(current)} of {format_bytes(total)}",
            _speed_line(speed, elapsed, current, total, clock=True), ""]


def _reference_progress_card(data: dict[str, Any]) -> str:
    paused = bool(data.get("paused"))
    completed = int(data.get("completed", 0))
    skipped = int(data.get("skipped", 0))
    failed = int(data.get("failed", 0))
    filtered = int(data.get("filtered", 0))
    processed = completed + skipped + failed + filtered
    total = int(data.get("total", 0))
    elapsed = float(data.get("elapsed_seconds", 0))
    operation = str(data.get("item_status") or "Preparing transfer")
    operation_lower = operation.lower()
    waiting = (
        any(token in operation_lower for token in ("floodwait", "rate limit", "cooldown"))
        or data.get("health") == "floodwait"
    )
    title = (
        "⏸ <b>Transfer paused</b>" if paused else
        "<b>Transfer progress</b>"
    )
    lines = [title]
    if data.get("label"):
        lines.append(f"Task: <b><i>{esc(str(data['label'])[:160])}</i></b>")
    lines.append(f"Mode: <b>{esc(str(data.get('active_mode') or data.get('mode') or 'Transfer'))}</b>")
    health = "⏸ Paused" if paused else ("🟡 Waiting for Telegram" if waiting else
             "❌ Error" if data.get("error") else "🟢 Active")
    lines.extend([f"Health: <b>{health}</b>", f"Environment: <b>{esc(_environment_name())}</b>"])
    if data.get("fetching_window"):
        lines.append(f"Current window: <code>{esc(data['fetching_window'])}</code>")
    lines.extend(["", "<b><i>Progress:</i></b>",
                  f"<blockquote><code>{_stage_bar(processed, total, filled='▬', empty='▱', width=18)}</code></blockquote> <b>{_percent(processed, total)}%</b>"])
    summary = [f"Messages: <b>{processed} / {total}</b>", f"✅ Completed: {completed}",
               f"⏭ Skipped: {skipped}", f"❌ Failed: {failed}"]
    if filtered:
        summary.append(f"Filtered: {filtered}")
    summary.append(f"Elapsed: {_card_duration(elapsed)}")
    if data.get("bytes_transferred"):
        summary.append(f"Data handled: {format_bytes(data['bytes_transferred'])}")
    lines.extend(["<blockquote>" + "\n".join(summary) + "</blockquote>", ""])
    if data.get("current_message_id") is not None or data.get("current_file_name"):
        kind = str(data.get("current_kind") or "Message").title()
        current = f"{esc(kind)}  ·  {data.get('current_message_id') or ''}"
        if data.get("current_file_name"):
            current += f"\n{esc(str(data['current_file_name'])[:120])}"
        current += f"\nStatus: {esc(operation[:160])}"
        lines.extend([f"<b><i>Current Item:</i></b>\n<blockquote><code>{current}</code></blockquote>"])
        if data.get("current_link"):
            lines.append(f'<a href="{esc(data["current_link"])}">Open source message</a>')
        lines.append("")
    for prefix, label in (("download", "DOWNLOADING"), ("upload", "UPLOADING")):
        size = int(data.get(f"{prefix}_total", 0))
        if size > 0:
            lines.extend(_reference_file_block(label, int(data.get(f"{prefix}_current", 0)), size,
                float(data.get(f"{prefix}_speed_bps", 0)), float(data.get(f"{prefix}_elapsed_seconds", 0)),
                str(data.get("current_file_name") or "")))
    if data.get("delay_total", 0) > 0:
        lines.extend(["<b>WAITING FOR NEXT MESSAGE</b>", progress_bar(data.get("delay_progress", 0), 1, 12), ""])
    lines.extend(["<b><i>Route</i></b>", f"From: <b>{esc(str(data.get('source_title') or 'Source')[:160])}</b>", "",
                  f"To: <b>{esc(', '.join(data.get('destinations') or [])[:700])}</b>"])
    if data.get("error"):
        lines.extend(["", f"<b>Error:</b> {esc(str(data['error'])[:400])}"])
    return "\n".join(lines)


def task_card(snapshot: TaskSnapshot, index: int, total: int) -> str:
    data = snapshot.to_dict()
    # Keep datetimes as datetimes; serialization is only used for scalar fields.
    data["started_at"] = snapshot.started_at
    data["fetching_window"] = snapshot.fetching_window
    if total > 1:
        data["label"] = f"{index + 1}/{total} · {snapshot.label}"
    return _reference_progress_card(data)


def task_details(snapshot: TaskSnapshot, page: int = 0, page_size: int = 8) -> str:
    items = snapshot.skipped_items
    pages = max(1, (len(items) + page_size - 1) // page_size)
    page = max(0, min(page, pages - 1))
    start = page * page_size
    selected = items[start : start + page_size]
    lines = [
        f"<b>Task details</b> ({page + 1}/{pages})",
        "",
        f"<b>Task:</b> {esc(snapshot.label)}",
        f"<b>Status:</b> {esc(snapshot.status.value)}",
        f"<b>From:</b> {esc(snapshot.source_title)}",
        f"<b>To:</b> {esc(', '.join(snapshot.destinations))}",
        f"<b>Range:</b> {esc(snapshot.range_label)}",
        f"<b>Progress:</b> {snapshot.completed} done, {snapshot.skipped} skipped, {snapshot.failed} failed, {snapshot.filtered} filtered",
        f"<b>Data:</b> {format_bytes(snapshot.bytes_transferred)}",
        f"<b>Elapsed:</b> {format_duration(snapshot.elapsed_seconds)}",
    ]
    if snapshot.error:
        lines.extend(["", f"<b>Error:</b> {esc(snapshot.error)}"])
    lines.extend(["", "<b>Skipped / failed</b>"])
    if not selected:
        lines.append("None.")
    for item in selected:
        destination = f" -> {esc(item.destination)}" if item.destination else ""
        lines.append(f'- <a href="{esc(item.link)}">message {item.message_id}</a>{destination}: {esc(item.reason)}')
    return "\n".join(lines)


def final_report_text(snapshot: TaskSnapshot) -> str:
    lines = [
        "<b>Task finished</b>",
        "",
        f"<b>Task:</b> {esc(snapshot.label)}",
        f"<b>Status:</b> {esc(snapshot.status.value)}",
        f"<b>From:</b> {esc(snapshot.source_title)}",
        f"<b>To:</b> {esc(', '.join(snapshot.destinations))}",
        f"<b>Range:</b> {esc(snapshot.range_label)}",
        f"<b>Done:</b> {snapshot.completed}  <b>Skipped:</b> {snapshot.skipped}  <b>Failed:</b> {snapshot.failed}  <b>Filtered:</b> {snapshot.filtered}",
        f"<b>Data:</b> {format_bytes(snapshot.bytes_transferred)}  <b>Duration:</b> {format_duration(snapshot.elapsed_seconds)}",
    ]
    if snapshot.error:
        lines.extend(["", f"<b>Error:</b> {esc(snapshot.error)}"])
    if snapshot.skipped_items:
        lines.extend(["", "<b>Issues</b>"])
        for item in snapshot.skipped_items[:8]:
            lines.append(f'- <a href="{esc(item.link)}">message {item.message_id}</a>: {esc(item.reason)}')
        if len(snapshot.skipped_items) > 8:
            lines.append(f"...and {len(snapshot.skipped_items) - 8} more")
    return "\n".join(lines)


def job_details_text(job: dict[str, Any]) -> str:
    config = TransferConfig.from_dict(job["config"]).force_download_upload()
    schedule = config.schedule
    lines = [
        f"▤ <b>Saved job</b> <code>{esc(job['job_id'])}</code>",
        "",
        f"<b>Name:</b> {esc(config.label)}",
        f"<b>Source:</b> {esc(config.source.title)}",
        f"<b>Destinations:</b> {esc(', '.join(d.label for d in config.destinations))}",
        f"<b>Range:</b> {esc(config.range_label)}",
        "<b>Mode:</b> Download Mode",
        f"<b>Filter:</b> {esc(config.filter.label)}",
        f"<b>Options:</b> {esc(config.options.summary())}",
        f"<b>Delay:</b> {config.delay_seconds:g}s",
        f"<b>Schedule:</b> {esc(schedule.display() if schedule else 'manual only')}",
        f"<b>Enabled:</b> {'yes' if job.get('enabled') else 'no'}",
        f"<b>Next run:</b> {format_dt(job.get('next_run_at'))}",
        f"<b>Last run:</b> {format_dt(job.get('last_run_at'))}",
        f"<b>Last status:</b> {esc(job.get('last_status') or 'never run')}",
    ]
    if job.get("disabled_reason"):
        lines.append(f"<b>Disabled reason:</b> {esc(job['disabled_reason'])}")
    return "\n".join(lines)


def jobs_text(jobs: list[dict[str, Any]], page: int, pages: int) -> str:
    if not jobs:
        return (
            "▤ <b>Saved jobs</b>\n\n"
            "No saved jobs. Build a transfer and choose Save job on the review screen."
        )
    lines = [f"▤ <b>Saved jobs</b> ({page + 1}/{pages})", ""]
    for job in jobs:
        config = TransferConfig.from_dict(job["config"]).force_download_upload()
        schedule = config.schedule
        lines.append(f"<b>{esc(config.label)}</b>")
        lines.append(
            f"   {esc(config.source.title)} → {esc(', '.join(d.label for d in config.destinations))}"
        )
        lines.append(
            f"   {esc(config.range_label)} | "
            f"{esc(schedule.display() if schedule else 'manual')}"
        )
        lines.append(
            f"   next: {format_dt(job.get('next_run_at'))} | "
            f"last: {esc(job.get('last_status') or 'never')}"
        )
    return "\n".join(lines)


def settings_text(settings_doc: dict[str, Any], global_defaults: Any) -> str:
    delay = settings_doc.get("default_delay_seconds")
    delay_value = delay if delay is not None else global_defaults.default_delay_seconds
    retry = settings_doc.get("retry_count")
    retry_value = retry if retry is not None else global_defaults.default_retry_count
    caption = settings_doc.get("custom_caption")
    quick_caption = QUICK_CAPTION_MODES.get(settings_doc.get("quick_caption_mode"), QUICK_CAPTION_MODES["keep"])
    thumbnail_labels = {
        "preserve": "Source thumbnail + random best-frame fallback",
        "first_frame": "First frame",
        "best_frame": "Random sharp frame",
        "none": "Off",
    }
    quick_thumbnail = thumbnail_labels.get(
        settings_doc.get("quick_thumbnail_mode"), "Source thumbnail + random best-frame fallback"
    )
    return (
        "⚙︎ <b>Settings</b>\n\n"
        f"◷ Forward Delay: <b>{delay_value:g}s</b>\n"
        f"↓ Background file workers: <b>{global_defaults.download_prefetch_workers}</b>\n"
        "↑ Upload workers: <b>1 (strict source order)</b>\n"
        f"⟳ Retry: <b>{'unlimited' if int(retry_value) == 0 else str(retry_value) + 'x'}</b>\n"
        "≈ Telegram FloodWait: <b>Transfers pause and resume automatically</b>\n"
        f"¶ Saved custom caption: <b>{'Set' if caption else 'Not set'}</b>\n"
        f"¶ /batch &amp; /dw captions: <b>{quick_caption}</b>\n"
        f"▣ /batch &amp; /dw thumbnails: <b>{quick_thumbnail}</b>\n"
        "Open Batch / DW settings to choose original/saved captions and a thumbnail mode. Changes apply to new transfers.\n"
        "Custom caption accepts HTML such as &lt;b&gt;bold&lt;/b&gt; and &lt;a href=\"https://example.com\"&gt;links&lt;/a&gt;.\n"
        "Applies to the linked account while transferring. Bot menu/progress messages use a separate rate limit.\n"
        "Interrupted transfers resume automatically after a bot restart."
    )


def stats_text(stats: dict[str, Any], title: str) -> str:
    by_status = stats.get("by_status") or {}
    lines = [
        f"▥ <b>{esc(title)}</b>",
        "",
        f"<b>Runs:</b> {stats.get('runs', 0)}",
        f"<b>Completed items:</b> {stats.get('completed_items', 0)}",
        f"<b>Failed items:</b> {stats.get('failed_items', 0)}",
        f"<b>Data handled:</b> {format_bytes(stats.get('bytes', 0))}",
    ]
    if "distinct_users" in stats:
        lines.append(f"<b>Users:</b> {stats['distinct_users']}")
    lines += ["", "<b>By status</b>"]
    if by_status:
        for status, count in sorted(by_status.items()):
            lines.append(f"• {esc(status)}: {count}")
    else:
        lines.append("No runs recorded.")
    recent = stats.get("recent") or []
    if recent:
        lines += ["", "<b>Recent runs</b>"]
        for run in recent[:5]:
            config = run.get("config") or {}
            lines.append(
                f"• {esc(config.get('title') or 'Download Mode')}: "
                f"{esc(run.get('status'))} at {format_dt(run.get('created_at'))}"
            )
    return "\n".join(lines)


def status_text(
    active: list[TaskSnapshot],
    cooldowns: list[dict[str, Any]],
    health: dict[str, Any],
) -> str:
    lines = ["◉ <b>Status</b>", ""]
    if active:
        lines.append(f"<b>Active tasks:</b> {len(active)}")
        for snapshot in active:
            lines.append(
                f"• Task {snapshot.task_number}: {esc(snapshot.label)} — "
                f"{esc(snapshot.status.value)} — {snapshot.completed} done, "
                f"{snapshot.failed} failed"
            )
    else:
        lines.append("No active transfers.")
    if cooldowns:
        lines += ["", "<b>Rate limits</b>"]
        for cooldown in cooldowns:
            until = cooldown.get("until")
            remaining = max(0.0, (until - utcnow()).total_seconds()) if until else 0.0
            expiry = (
                until.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                if until else "unknown"
            )
            label = "Bot API" if cooldown.get("scope") == "bot" else "Linked account"
            if cooldown.get("scope") != "bot":
                label += f" {cooldown.get('identity')}"
            lines.append(
                f"• {esc(label)}: expires {expiry} "
                f"(in {format_duration(math.ceil(remaining))})"
            )
    lines += [
        "",
        f"<b>Database:</b> {'ok' if health.get('mongo') else 'unavailable'}",
        f"<b>Bot:</b> {'floodwait' if health.get('bot_floodwait') else 'ready'}",
        f"<b>Uptime:</b> {format_duration(health.get('uptime_seconds', 0))}",
    ]
    return "\n".join(lines)
