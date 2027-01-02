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


def titled(*lengths):
    d = doc(*lengths)
    d["sentences"][0]["block_id"] = "title"
    for i, s in enumerate(d["sentences"][1:]):
        s["block_id"] = f"b{i}"
    return d


def test_a_narration_that_says_the_title_and_one_that_does_not():
    assert same_place(5, doc(10, 10), titled(3, 4, 20), (20, 27)) == 5          # halfway the first sentence
    assert same_place(5, titled(3, 4, 20), doc(10, 10), (27, 20)) == 5
    assert same_place(2, titled(3, 4, 20), doc(10, 10), (27, 20)) == 0          # still in the title
    assert same_place(0, doc(10, 10), titled(3, 4, 20), (20, 27)) == 0          # not begun: the title is heard too
    assert same_place(2, titled(3, 4, 20), titled(6, 4, 20), (27, 30)) == 4


def test_a_paragraph_cut_into_other_sentences_is_matched_as_a_whole():
    before, after = doc(10, 4, 6, 10), doc(5, 20, 10)
    for d, ids in ((before, ("a", "b", "b", "c")), (after, ("a", "b", "c"))):
        for s, id in zip(d["sentences"], ids):
            s["block_id"] = id
    assert same_place(15, before, after, (30, 35)) == 15        # halfway paragraph b
    assert same_place(15, after, before, (35, 30)) == 15
