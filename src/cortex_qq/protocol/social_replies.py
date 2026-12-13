from __future__ import annotations

import secrets
from typing import Final, Literal


SocialReaction = Literal[
    "robot",
    "sparkles",
    "whale",
    "apple",
    "rotating_soybean",
    "meal",
    "correct_soybean",
    "wrong_soybean",
    "button",
    "sleep",
]


SOCIAL_REACTION_IDS: Final[dict[SocialReaction, int]] = {
    "robot": 326,
    "sparkles": 10024,
    "whale": 128051,
    "apple": 127822,
    "rotating_soybean": 387,
    "meal": 475,
    "correct_soybean": 478,
    "wrong_soybean": 479,
    "button": 424,
    "sleep": 128164,
}

SOCIAL_REACTION_LABELS: Final[dict[SocialReaction, str]] = {
    "robot": "机器人",
    "sparkles": "闪光",
    "whale": "鲸鱼",
    "apple": "苹果",
    "rotating_soybean": "旋转黄豆",
    "meal": "吃饭",
    "correct_soybean": "正确黄豆",
    "wrong_soybean": "错误黄豆",
    "button": "按钮",
    "sleep": "💤",
}

def reaction_emoji_id(reaction: SocialReaction) -> int:
    return SOCIAL_REACTION_IDS[reaction]


def choose_cat_sticker(keys: tuple[str, ...]) -> str:
    return secrets.choice(keys)
