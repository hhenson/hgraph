import hgraph as hg


@hg.graph
def _peer(key: hg.TS[int]) -> hg.TS[int]:
    return hg.mesh_("staged-dependency")[key]


@hg.graph
def _root(key: hg.TS[int], phase: hg.TS[int]) -> hg.TS[int]:
    return _peer(hg.const(1)) + _peer(hg.const(2))


@hg.graph
def _middle_initial(key: hg.TS[int], phase: hg.TS[int]) -> hg.TS[int]:
    return hg.const(10)


@hg.graph
def _middle_expanded(key: hg.TS[int], phase: hg.TS[int]) -> hg.TS[int]:
    return _peer(hg.const(11)) + _peer(hg.const(12))


@hg.graph
def _middle(key: hg.TS[int], phase: hg.TS[int]) -> hg.TS[int]:
    return hg.switch_(
        phase,
        {0: _middle_initial, hg.DEFAULT: _middle_expanded},
        key,
    )


@hg.graph
def _leaf(key: hg.TS[int], phase: hg.TS[int]) -> hg.TS[int]:
    return key + phase


@hg.graph
def _cascade(key: hg.TS[int], phase: hg.TS[int]) -> hg.TS[int]:
    return hg.switch_(
        key,
        {0: _root, 1: _middle, hg.DEFAULT: _leaf},
        phase,
    )


@hg.graph
def _app(keys: hg.TSS[int], phase: hg.TS[int]) -> hg.TSD[int, hg.TS[int]]:
    return hg.mesh_(
        _cascade,
        phase,
        __keys__=keys,
        __key_arg__="key",
        __name__="staged-dependency",
    )


def test_mesh_waits_for_a_paused_dependency_before_settling_its_dependent():
    assert hg.eval_node(
        _app,
        [hg.set_delta(added={0}, tp=int), None],
        [0, 1],
        __elide__=True,
    ) == [
        {0: 12, 1: 10, 2: 2},
        {0: 28, 1: 25, 2: 3, 11: 12, 12: 13},
    ]


@hg.graph
def _linked(val: hg.TS[int], link: hg.TS[int]) -> hg.TS[int]:
    return val + hg.default(hg.mesh_(_linked)[link], 0)


@hg.graph
def _linked_mesh(
    val: hg.TSD[int, hg.TS[int]], link: hg.TSD[int, hg.TS[int]], keys: hg.TSS[int]
) -> hg.TSD[int, hg.TS[int]]:
    return hg.mesh_(_linked, val, link, __keys__=keys)


def test_mesh_waits_for_a_dependency_that_is_itself_waiting():
    # hgraph#2372: 0 reads 1, 1 reads 2, and 2 moves to the new key 9.
    @hg.graph
    def g(val: hg.TSD[int, hg.TS[int]], link: hg.TSD[int, hg.TS[int]]) -> hg.TSD[int, hg.TS[int]]:
        return hg.mesh_(_linked, val, link)

    assert hg.eval_node(
        g,
        [{0: 100, 1: 10, 2: 1}, {0: 200, 9: 5}, None, {0: 300}],
        [{0: 1, 1: 2}, {2: 9}, None, None],
    ) == [
        {0: 111, 1: 11, 2: 1},
        {0: 216, 1: 16, 2: 6, 9: 5},
        None,
        {0: 316},
    ]


def test_mesh_rebuilds_an_instance_handed_to_a_new_reader():
    # hgraph#2373: key 1 is on demand; its only reader leaves as another arrives.
    assert hg.eval_node(
        _linked_mesh,
        [{1: 10, 2: 1, 3: 1}, None, {1: 20}],
        [{2: 1, 3: 1}, None, None],
        [{2}, {hg.Removed(2), 3}, None],
    ) == [
        {1: 10, 2: 11},
        {1: 10, 2: hg.REMOVE, 3: 11},
        {1: 20, 3: 21},
    ]


def test_mesh_rebuilds_a_requested_instance_that_becomes_a_dependency():
    # hgraph#2373: key 1 leaves __keys__ as 2 starts reading it.
    assert hg.eval_node(
        _linked_mesh,
        [{1: 10, 2: 1}, None, {1: 20}],
        [{}, {2: 1}, None],
        [{1, 2}, {hg.Removed(1)}, None],
    ) == [
        {1: 10, 2: 1},
        {1: 10, 2: 11},
        {1: 20, 2: 21},
    ]


def test_mesh_removes_a_whole_dependency_chain_with_its_last_requester():
    # hgraph#2374
    assert hg.eval_node(
        _linked_mesh,
        [{key: 1 for key in range(1, 6)}, None, None],
        [{5: 4, 4: 3, 3: 2, 2: 1}, None, None],
        [{5}, {hg.Removed(5)}, None],
    ) == [
        {key: key for key in range(1, 6)},
        {key: hg.REMOVE for key in range(1, 6)},
        None,
    ]
