"""Ticket queues: the rules and the names (``docs/ticket-queues.md``). No I/O.

A queue is a named line of ready tickets with the policy for that line: ``priority``, ``weight``
(its share) and ``max_running``. People make, name and change queues while work runs, so they are
kept in the Bridge's store (:mod:`torca.queue_store`), not in ``torca.toml``. They are not
Prefect's work queues ``<route>@<runner>`` (``docs/queues.md``).
"""

from __future__ import annotations

import random
import re
import string
from collections.abc import Callable, Iterable
from datetime import timedelta
from typing import Literal, get_args

from torca.machines import MachinesError, check_label

__all__ = [
    "ADJECTIVES",
    "ALIAS_KEEP",
    "DEFAULT_NAME",
    "MAX_NAME",
    "MAX_TAGS",
    "NAME_TRIES",
    "NOUNS",
    "PRIORITIES",
    "RESERVED",
    "RESTORE_KEEP",
    "Priority",
    "QueueRuleError",
    "check_max_running",
    "check_name",
    "check_tags",
    "check_weight",
    "generate_name",
    "name_from_route",
    "new_id",
    "parse_max_running",
    "pick_queue",
]

Priority = Literal["high", "normal", "low"]
PRIORITIES: tuple[str, ...] = get_args(Priority)

NAME_PATTERN = re.compile(r"[a-z][a-z0-9]*(-[a-z0-9]+)*")
MAX_NAME = 32
DEFAULT_NAME = "default"
#: Names no queue may have; ``default`` is allowed for the default queue only.
RESERVED = frozenset({"new", "all", "any", "none", "queue", "held"})
#: How long the old name of a renamed queue keeps working, and nobody else may take it.
ALIAS_KEEP = timedelta(days=30)
#: How long a deleted queue can be restored; its name stays reserved in that time.
RESTORE_KEEP = timedelta(days=7)
#: Drawn names tried before a number is added to a drawn pair.
NAME_TRIES = 40
ID_PREFIX = "q_"
ID_LENGTH = 6
_ID_CHARS = string.ascii_lowercase + string.digits

_ADJECTIVE_TEXT = """
amber blue breezy bright brisk calm clear cloudy cool copper coral cosmic crisp dusty gentle
golden green hazel indigo ivory jade jolly kind light lilac lively lunar mellow merry minty misty
mossy nimble olive opal orange pearl plain polar proud purple quiet rosy round ruby rustic sandy
silver snowy solar spring steady sunny teal tidy velvet violet warm windy winter yellow zesty airy
autumn azure balmy beige bold bouncy brave candid cheery chilly civil classic cozy curly dainty
dapper dewy distant dizzy early eager easy even fair famous fancy fluffy foggy fresh frosty fuzzy
gleaming glossy graceful grand happy hardy hearty humble icy jaunty keen leafy lofty loyal lucky
mild modern neat noble north novel oaken patient peppy pleasant polite pretty prime pure rapid
ready regal rich ripe royal sage sparkly sharp shiny silent silky simple sleek smooth snug soft
sound speedy spry stable stormy sturdy sweet swift tall tender tiny trusty twin upbeat vivid wavy
wide wild wise witty woolly young brainy cuddly fine agile alert amiable bubbly clever crystal
daring dreamy elegant fiery gallant glad lavish mighty gleeful honest ideal jovial lush nifty
plucky quick radiant roomy savvy tasty useful vital joyful cheerful earnest hopeful lasting sunlit
tranquil
"""
_NOUN_TEXT = """
acorn anchor apricot badger banana basil beacon birch brook canyon cedar cherry clover comet
cricket daisy dolphin falcon fern finch forest fox garden harbor heron island juniper kiwi lagoon
lantern lark lemon lily lotus mango maple meadow melon otter panda peach pebble pepper pine planet
plum pond poppy quartz rabbit raven reef river robin sparrow spruce summit tulip turtle walnut
willow wren almond aspen bamboo barley bay beam bear beetle berry bison blossom breeze bridge
bubble bunny butter cabin candle canoe carrot cattle cave clam cliff cloud cobble coast cocoa
cotton coyote crane creek crow dawn deer dune eagle ember feather field fig firefly flint flower
fossil frog gecko glade glen goose grape grove gull hare hazelnut hill hollow honey horizon
iris ivy kettle kitten koala lake lawn leaf lime lynx magnet marsh meteor mint moon moss
moth nectar nest oak oasis ocean orchid owl palm parrot path pear pigeon pillow prairie puffin
pumpkin quail quill rain rainbow reed ridge rose saddle sand seed shell shore sky snail spark
squirrel star stone storm stream sunrise swan thistle thunder timber trail trout valley walrus
wave wheat whale wind wolf yarrow zebra cinder cove dragonfly elm gorge heath moose mussel
newt pasture pelican plateau
"""
#: The words of made-up names (``generate_name``): at least 200 in each list. A word that is a
#: slur, a brand or the name of a person is left out.
ADJECTIVES: tuple[str, ...] = tuple(_ADJECTIVE_TEXT.split())
NOUNS: tuple[str, ...] = tuple(_NOUN_TEXT.split())


class QueueRuleError(ValueError):
    """A name or a setting that the rules do not allow. The message is shown to the user."""


def check_name(name: str, *, default: bool = False) -> str:
    """``name`` if it is a valid queue name; ``default`` says the queue is the default queue."""
    if len(name) > MAX_NAME:
        raise QueueRuleError(f"queue name {name!r} is longer than {MAX_NAME} characters")
    if NAME_PATTERN.fullmatch(name) is None:
        raise QueueRuleError(
            f"queue name {name!r} is not valid: use lower-case letters, digits and single "
            "hyphens, starting with a letter"
        )
    if name in RESERVED:
        raise QueueRuleError(f"queue name {name!r} is reserved")
    if name == DEFAULT_NAME and not default:
        raise QueueRuleError(f"queue name {DEFAULT_NAME!r} is for the default queue only")
    return name


MAX_TAGS = 10
"""Most tags a queue has. Tags say what a queue is about; they decide nothing."""


def check_tags(tags: Iterable[str]) -> tuple[str, ...]:
    """``tags`` sorted and without doubles. Each is a label as :func:`torca.machines.check_label`
    defines it (lower-case letters, digits and single hyphens, at most 32 characters); at most
    :data:`MAX_TAGS` remain."""
    out: list[str] = []
    for tag in tags:
        try:
            out.append(check_label(tag))
        except MachinesError as error:
            raise QueueRuleError(str(error).replace("label", "tag")) from None
    result = tuple(sorted(set(out)))
    if len(result) > MAX_TAGS:
        raise QueueRuleError(f"a queue has at most {MAX_TAGS} tags, not {len(result)}")
    return result


def check_weight(weight: int) -> int:
    if weight < 1:
        raise QueueRuleError(f"weight must be 1 or more, not {weight}")
    return weight


def check_max_running(limit: int | None) -> int | None:
    if limit is not None and limit < 0:
        raise QueueRuleError(f"max running must be 0 or more, or none, not {limit}")
    return limit


BUDGET_KEYS = ("budget_day_usd", "budget_day_jobs", "budget_month_usd", "budget_month_jobs")
"""The settings of a queue's budget windows, as stored and as ``queue set`` changes them."""


def check_budget(key: str, value: float | None) -> float | None:
    """A budget setting: dollars (more than 0) for ``*_usd``, jobs (1 or more) for ``*_jobs``;
    ``None`` is no cap."""
    if key not in BUDGET_KEYS:
        raise QueueRuleError(f"unknown budget setting {key!r}")
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float) or value != value:
        raise QueueRuleError(f"{key} must be a number or none, not {value!r}")
    if key.endswith("_jobs"):
        if int(value) != value or value < 1:
            raise QueueRuleError(f"{key} must be a whole number of 1 or more, or none, not {value}")
        return int(value)
    if value <= 0 or value == float("inf"):
        raise QueueRuleError(f"{key} must be more than 0, or none, not {value}")
    return float(value)


def parse_budget(key: str, text: str) -> float | None:
    """``N`` or ``none`` (no cap) for the budget setting ``key``."""
    if text.strip().lower() == "none":
        return None
    try:
        return check_budget(key, float(text))
    except ValueError:
        raise QueueRuleError(f'expected a number or "none", not {text!r}') from None


def parse_max_running(text: str) -> int | None:
    """``N`` or ``none`` (no limit)."""
    if text.strip().lower() == "none":
        return None
    try:
        return check_max_running(int(text))
    except ValueError:
        raise QueueRuleError(f'expected a number or "none", not {text!r}') from None


def name_from_route(route: str, *, default: bool = False) -> str:
    """A valid queue name for ``route``: the route's name when it is one, else close to it."""
    text = re.sub(r"[^a-z0-9]+", "-", route.lower()).strip("-")
    text = re.sub(r"^[0-9-]+", "", text) if text and not text[0].isalpha() else text
    if not text:
        text = "route"
    text = text[:MAX_NAME].rstrip("-")
    if text in RESERVED or (text == DEFAULT_NAME and not default):
        text = f"{text}-route"
    return check_name(text, default=default)


def generate_name(taken: Callable[[str], bool], rng: random.Random) -> str:
    """An adjective-noun name that is not ``taken``; after :data:`NAME_TRIES` draws a drawn pair
    with the smallest free number from 2 (``misty-otter-2``)."""
    for _ in range(NAME_TRIES):
        name = f"{rng.choice(ADJECTIVES)}-{rng.choice(NOUNS)}"
        if not taken(name):
            return name
    pair = f"{rng.choice(ADJECTIVES)}-{rng.choice(NOUNS)}"
    n = 2
    while taken(f"{pair}-{n}"):
        n += 1
    return f"{pair}-{n}"


def new_id(rng: random.Random) -> str:
    """A new queue id: ``q_`` and random characters. The store checks that it was never used."""
    return ID_PREFIX + "".join(rng.choice(_ID_CHARS) for _ in range(ID_LENGTH))


def pick_queue(moved: str | None, project: str | None, route: str | None, default: str) -> str:
    """The queue of a ticket: the one a person moved it to, else its project's stored queue, else
    the queue made from its route, else the default queue."""
    for found in (moved, project, route):
        if found is not None:
            return found
    return default
