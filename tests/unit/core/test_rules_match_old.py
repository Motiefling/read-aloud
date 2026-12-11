"""The moved rule functions behave exactly like the old ones."""

from app.utils import replacements as old
from readaloud.core.rules import replacements as new

RULES = [("道友", "fellow Daoist"), ("Qi", "Chee"), ("Mr.", "Mister"), ("feng shui", "fung shway"), ("", "x")]
TEXTS = ["道友，Qi and qi.", "Mr. Qing's feng shui; QI", "classy Sissy", ""]


def test_same_hash():
    for k in range(len(RULES) + 1):
        assert new.hash_rules(RULES[:k]) == old.hash_rules(RULES[:k])


def test_same_application():
    for t in TEXTS:
        assert new.apply_pre_replacements(t, RULES) == old.apply_pre_replacements(t, RULES)
        assert new.apply_post_replacements(t, RULES) == old.apply_post_replacements(t, RULES)
