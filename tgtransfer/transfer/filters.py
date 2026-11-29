from __future__ import annotations

from typing import Awaitable, Callable

from tgtransfer.transfer.models import FilterType, MediaKind, MessageRef

def is_service(message: MessageRef) -> bool:
    return message.is_service


def is_transferable(message: MessageRef) -> bool:
    if message.is_service:
        return False
    if message.has_media:
        return True
    return bool(message.text)


def matches(message: MessageRef, filter_type: FilterType) -> bool:
    if message.is_service:
        return False
    if filter_type is FilterType.EVERYTHING:
        return is_transferable(message)
    if filter_type is FilterType.PHOTOS:
        return message.kind is MediaKind.PHOTO
    if filter_type is FilterType.VIDEOS:
        return message.kind in {MediaKind.VIDEO, MediaKind.ANIMATION}
    if filter_type is FilterType.DOCUMENTS:
        return message.kind is MediaKind.DOCUMENT
    if filter_type is FilterType.TEXT:
        return (
            not message.has_media
            and message.kind in {MediaKind.NONE, MediaKind.OTHER}
            and not message.is_service
            and bool(message.text)
        )
    if filter_type is FilterType.MEDIA:
        # ``has_media`` is derived from Telegram's raw media object as well as
        # the common typed fields. Keep unknown media kinds in the Media filter
        # so new Telegram media variants are not silently dropped.
        return message.has_media
    return False


def select_messages(
    messages: list[MessageRef], filter_type: FilterType
) -> tuple[list[MessageRef], int]:
    selected: list[MessageRef] = []
    filtered = 0
    for message in messages:
        if matches(message, filter_type):
            selected.append(message)
        else:
            filtered += 1
    return selected, filtered


def group_units(messages: list[MessageRef]) -> list[list[MessageRef]]:
    units: list[list[MessageRef]] = []
    for message in messages:
        if (
            units
            and message.media_group_id
            and units[-1][0].media_group_id == message.media_group_id
        ):
            units[-1].append(message)
        else:
            units.append([message])
    return units


async def extend_album_window(
    messages: list[MessageRef],
    window_end: int,
    range_end: int,
    fetch_more: Callable[[list[int]], Awaitable[list[MessageRef]]],
) -> tuple[list[MessageRef], int]:
    """Finish a trailing album without reading beyond the requested range."""
    if not messages or not messages[-1].media_group_id or window_end >= range_end:
        return messages, window_end
    album_id = messages[-1].media_group_id
    trailing_count = 0
    for message in reversed(messages):
        if message.media_group_id != album_id:
            break
        trailing_count += 1
    # Telegram albums contain at most ten items. Bound the lookahead even if
    # a client supplies malformed or repeated group IDs.
    lookahead_end = min(range_end, window_end + max(0, 10 - trailing_count))
    if lookahead_end <= window_end:
        return messages, window_end
    extra = await fetch_more(list(range(window_end + 1, lookahead_end + 1)))
    result = list(messages)
    for message in sorted(extra, key=lambda item: item.message_id):
        if message.media_group_id != album_id:
            break
        result.append(message)
        window_end = message.message_id
    return result, window_end


def filter_units(
    units: list[list[MessageRef]], filter_type: FilterType
) -> tuple[list[list[MessageRef]], int]:
    result: list[list[MessageRef]] = []
    filtered = 0
    for unit in units:
        kept = [message for message in unit if matches(message, filter_type)]
        filtered += len(unit) - len(kept)
        if kept:
            result.append(kept)
    return result, filtered
