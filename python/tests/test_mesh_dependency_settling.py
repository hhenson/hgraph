import pytest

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


@hg.graph
def _two_links(spot: hg.TS[int], a: hg.TS[int], b: hg.TS[int]) -> hg.TS[int]:
    return spot + hg.default(hg.mesh_(_two_links)[a], 0) + hg.default(hg.mesh_(_two_links)[b], 0)


@hg.graph
def _two_link_mesh(
    spot: hg.TSD[int, hg.TS[int]],
    a: hg.TSD[int, hg.TS[int]],
    b: hg.TSD[int, hg.TS[int]],
    keys: hg.TSS[int],
) -> hg.TSD[int, hg.TS[int]]:
    return hg.mesh_(_two_links, spot, a, b, __keys__=keys)


@pytest.mark.parametrize("swap", [False, True])
def test_mesh_keeps_a_key_read_twice_until_its_last_read_moves(swap):
    # hgraph#2498: 3 reads 1 twice, and its reads move to 2 one at a time.
    moves_last = [{3: 1}, None, None, {3: 2}, None]
    moves_first = [{3: 1}, {3: 2}, None, None, None]
    a, b = (moves_first, moves_last) if swap else (moves_last, moves_first)
    assert hg.eval_node(
        _two_link_mesh,
        [{1: 10, 2: 5, 3: 0}, None, {1: 11}, None, {1: 12, 2: 6}],
        a,
        b,
        [{3}, None, None, None, None],
    ) == [
        {1: 10, 3: 20},
        {2: 5, 3: 15},
        {1: 11, 3: 16},
        {1: hg.REMOVE, 3: 10},
        {2: 6, 3: 12},
    ]


def test_mesh_reader_still_waits_for_a_requested_key_after_one_of_its_reads_moves():
    # hgraph#2498: in cycle 3 instance 1 has to wait for 4, while 3 has work of its own.
    assert hg.eval_node(
        _two_link_mesh,
        [{1: 10, 2: 5, 3: 0, 4: 7}, None, {3: 100}],
        [{3: 1}, None, {1: 4}],
        [{3: 1}, {3: 2}, None],
        [{1, 3, 4}, None, None],
    ) == [
        {1: 10, 3: 20, 4: 7},
        {2: 5, 3: 15},
        {1: 17, 3: 122},
    ]


@hg.compute_node(valid=("spot",))
def _add_peers(spot: hg.TS[int], a: hg.TS[int], b: hg.TS[int]) -> hg.TS[int]:
    return spot.value + sum(peer.value for peer in (a, b) if peer.valid)


@hg.graph
def _two_peers(spot: hg.TS[int], a: hg.TS[int], b: hg.TS[int]) -> hg.TS[int]:
    return _add_peers(spot, hg.mesh_(_two_peers)[a], hg.mesh_(_two_peers)[b])


@pytest.mark.parametrize("swap", [False, True])
def test_mesh_keeps_a_key_read_twice_until_its_last_read_is_invalid(swap):
    # hgraph#2498
    @hg.graph
    def g(
        spot: hg.TSD[int, hg.TS[int]],
        a: hg.TSD[int, hg.TS[int]],
        b: hg.TSD[int, hg.TS[int]],
        keys: hg.TSS[int],
    ) -> hg.TSD[int, hg.TS[int]]:
        return hg.mesh_(_two_peers, spot, a, b, __keys__=keys)

    leaves_first = [{3: 1}, {3: hg.REMOVE}, None, None, None]
    leaves_last = [{3: 1}, None, None, {3: hg.REMOVE}, None]
    a, b = (leaves_first, leaves_last) if swap else (leaves_last, leaves_first)
    assert hg.eval_node(
        g, [{1: 10, 3: 0}, None, {1: 11}, None, {1: 12, 3: 1}], a, b, [{3}, None, None, None, None]
    ) == [
        {1: 10, 3: 20},
        {3: 10},
        {1: 11, 3: 11},
        {1: hg.REMOVE, 3: 0},
        {3: 1},
    ]


@hg.compute_node
def _links_above_zero(links: hg.TSD[int, hg.TS[int]]) -> hg.TSD[int, hg.TS[int]]:
    return {key: link.value or hg.REMOVE_IF_EXISTS for key, link in links.modified_items()}


@hg.component(recordable_id="mesh-key-read-twice")
def _checkpointed_two_peers(
    spot: hg.TSD[int, hg.TS[int]],
    a: hg.TSD[int, hg.TS[int]],
    b: hg.TSD[int, hg.TS[int]],
    keys: hg.TSS[int],
) -> hg.TSD[int, hg.TS[int]]:
    return hg.mesh_(_two_peers, spot, _links_above_zero(a), _links_above_zero(b), __keys__=keys)


@pytest.mark.parametrize("leave", [2, 0], ids=["moves", "invalid"])
def test_restored_mesh_keeps_a_key_read_twice_until_its_last_read_goes(tmp_path, leave):
    # hgraph#2498
    persistence = pytest.importorskip("hgraph_persistence")
    store = persistence.ComponentCheckpointStore(tmp_path)
    left = 5 if leave else 0  # what the moved read adds
    steps = [
        # spot, a, b, keys, expected; the graph restarts after each step
        ({1: 10, 2: 5, 3: 0}, {3: 1}, {3: 1}, {3}, {1: 10, 3: 20}),
        (None, None, {3: leave}, None, {3: 10 + left, **({2: 5} if left else {})}),
        ({1: 11}, None, None, None, {1: 11, 3: 11 + left}),
        (None, {3: leave}, None, None, {1: hg.REMOVE, 3: 2 * left}),
        ({1: 12, 3: 1}, None, None, None, {3: 1 + 2 * left}),
    ]
    for index, (spot, a, b, keys, expected) in enumerate(steps):
        start = hg.MIN_ST + index * hg.MIN_TD
        with hg.GlobalState() as state:
            persistence.configure_component_recovery(
                store, "mesh-key-read-twice", f"run-{index}", *([f"run-{index - 1}"] if index else []), global_state=state
            )
            assert hg.eval_node(
                _checkpointed_two_peers, [spot], [a], [b], [keys],
                __start_time__=start, __end_time__=start + hg.MIN_TD,
            ) == [expected]
