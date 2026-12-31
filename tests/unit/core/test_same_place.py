from readaloud.core.same_place import same_place


def doc(*lengths, block="b"):
    at, out = 0.0, []
    for i, n in enumerate(lengths):
        out.append({"block_id": f"{block}{i}", "start_s": at, "end_s": at + n})
        at += n
    return {"sentences": out}


def test_the_same_part_of_the_same_sentence():
    assert same_place(15, doc(10, 10), doc(4, 20), (20, 24)) == 14      # halfway the second one
    assert same_place(0, doc(10, 10), doc(4, 20), (20, 24)) == 0
    assert same_place(99, doc(10, 10), doc(4, 20), (20, 24)) == 24


def test_as_far_into_the_chapter_when_the_sentences_cannot_be_matched():
    for before, after in ((None, None), (doc(10, 10), None), (doc(10, 10), doc(4, 20, block="x")), (doc(10, 10), doc(24))):
        assert same_place(15, before, after, (20, 40)) == 30


def test_without_lengths_the_place_stays():
    assert same_place(15, None, None, (None, 40)) == 15
