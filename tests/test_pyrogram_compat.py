from pyrogram import raw

from tgtransfer.telegram.pyrogram_compat import (
    install_pyrofork_messages_topics_compat,
)


def test_messages_constructor_defaults_topics_and_preserves_provided_topics():
    install_pyrofork_messages_topics_compat()

    without_topics = raw.types.messages.Messages(messages=[], chats=[], users=[])
    supplied_topics = [object()]
    with_topics = raw.types.messages.Messages(
        messages=[], topics=supplied_topics, chats=[], users=[]
    )

    assert without_topics.topics == []
    assert with_topics.topics is supplied_topics
