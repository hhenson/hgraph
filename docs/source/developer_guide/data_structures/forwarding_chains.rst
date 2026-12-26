Links Bound to Links, and the Ordered Reduce Tail
=================================================

:Status: Accepted design, including the owner's rulings in hgraph_spec#183
         and hgraph_spec#184.
:Scope: A ``TargetLink`` whose target is another ``TargetLink``, and how
        ``ordered_reduce`` binds its output.
:Rules: TS-2, TS-7, TS-14 to TS-19, TS-23, TS-32, TS-35, GRF-25 and GRF-27
        in ``hgraph_spec`` at ``6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf``.

Revision 1 kept reads flowing through chains of links and tried to make the
chain report the right delta. Review (r3, on hgraph#1933 at ``95504cfb``)
showed that this cannot be made cheap or correct. This revision changes the
model: **a link follows an endpoint and holds a producer. Nothing reads
through another link.** Revision 3 keeps that model, which r3 judged sound at
``de6e82f7``, and tightens lifetime, key-set projection, the round trip and
the scope of the first task.

Terms follow :doc:`../binding_vocabulary` and :doc:`linking_strategies`.
*Endpoint*: anything a link can be bound to, a producer (an owned output) or
another link. *Move*: a rebind, a sampled bind or a running-graph unbind.
*Before the cycle*: the state at the end of the previous evaluation cycle.

What is wrong today
-------------------

A link bound to a link reads it hop by hop. Three defects follow. The code
paths are on ``main``; the measurements below are r3's, on the revision 1
spike.

- **Cost.** Every read pays every hop, and a keyed child lookup dispatches
  twice per hop: :math:`\Theta(K \cdot 2^d)` for K keys at depth d. A reduce
  whose combiner passes its accumulator on has depth proportional to its
  size. A chain of 18 links took 1.2 s; 100 links did not finish in ten
  minutes.
- **Slot spaces.** A keyed link reports its delta in the slot numbers of an
  output. In the cycle it moves it holds two outputs. A link above it reads
  one set of slots and loses the other, or pairs a slot from one output with
  the key table of the other.
- **Stopped endpoints.** A link above a stopped link reads nothing, although
  the consumer still holds what the stopped link showed (GRF-25).

The model
---------

**P1. Two facts per link.** A link records the *endpoint it follows* and the
*producer it shows*. The endpoint is what the owner bound it to and what
``bound_output`` and ``forwarding_target`` report. The producer is the owned
output at the end of the chain, or nothing. For a link bound straight to a
producer the two are the same and nothing changes.
See the specification's `forwarding endpoint definition`_.

The producer has the follower's own kind. A dictionary link and its key-set
view share one link storage, so a set link that follows a dictionary link's
``key_set()`` holds ``P.as_dict().key_set()`` as its producer, where P is the
dictionary link's producer, and subscribes there.

**P2. Everything is read from the producer.** Value, delta, membership, child
lookup, liveness, the key set, slot observers, the active paths of an input
and tick subscription all use the producer. Every link that holds a producer
is subscribed on that producer's own tracking record, whatever its depth. No
operation of a link calls the same operation on another link. A read costs
the same at any depth. ``resolve_forwarding_source`` returns the recorded
producer in one step. When there is no producer, it returns the keyed
endpoint, so a consumer can attach before the first producer arrives.
See `TS-17`_ for which output a follower shows.
Non-peered bundles and fixed lists assemble current child values from those
producers. Indexed traversal retains the keyed link so a projection can
attach before its producer arrives. Python deltas also dispatch through the
link so its sample clock and removals stay visible.

**P3. A move re-points the followers.** A link keeps the links that follow
it. When its producer changes in a running graph it tells each follower,
which takes the new producer as a move of its own and tells its own
followers. A move between two outputs that have never published re-points
followers too; it sends no value notification. A plain bind while wiring or
starting is adopted quietly, and so is a checkpoint restore: links restore in
no fixed order, so a restored link passes its producer to followers that
restored before it.

The follower list belongs to the link's content, not to its address. When a
slot store relocates a link (move construction) or moves it into another slot
(move assignment), keyed and non-keyed links alike take their followers'
registrations with them and re-point each follower at the new address: its
back-pointer, and its bound route, which names the endpoint's TSData. The
storage contract places the link at a fixed offset inside that TSData, so the
destination TSData is found from the destination link and that offset. Later moves therefore
reach the followers and re-resolve at the new address, and a follower that
detaches removes itself from the list that holds it. Replacing a link's
content (move or copy assignment over it) retires the followers of the
replaced content: each is unbound, as when its endpoint is destroyed. A copy
carries no followers (hgraph#2060).

A re-pointed follower does what a rebind of that link does. It moves its tick
subscription, its key-set and slot observers and its active paths, keys and
structure observations to the new producer. A published move or resample
wakes the consumer if any path on the link is active, even when only a
descendant is active and both producers are idle. Ordinary ticks still
follow the individual path subscriptions. If the new producer lacks an
active position or dictionary key, the path stays active without a
subscription there. A later move can attach it again.

A dictionary slot is only an ordinal within one producer, so an active
dictionary child is identified by its key (hgraph#2115). Each node under a
dictionary records the key it denotes, and its parent keeps a key index, so a
node is found by key in one hash probe. Every projection of the path, whether
to subscribe, to read a held view or to read a prepared reference route,
resolves that key against the producer in hand (a key removed this cycle keeps
its removed slot). No node moves or is destroyed. Two producers holding the
same keys in reversed slot order therefore leave each path on its own key, and
a tick of the other key stays silent.

A key unequal to itself (a NaN, or a composite holding one) is never found by
key, in the index or on a producer. Its path has no key identity: it keeps its
slot, as a positional child does, in a node apart from the keyed ones, and a
retarget reads whatever that slot holds on the new producer. When the slot
holds an ordinary key, the positional path reads that key's sampled delta.
A fresh ``at_slot(slot)`` then follows the ordinary key. To release the
positional subscription independently, call
``TSDInputView::make_passive_at_slot(slot)``.

A slot path and a key path can therefore reach one element after a retarget,
and so can the paths below them. The paths of a link share one scheduling
observer, which a producer registers once, so a path that finds it already
registered where it wants to observe registers its own forwarding observer
(``TSInputTargetPathObserver``). Releasing either path leaves the other
observing. Both wake the consumer for one tick, which schedules it once.

A node may take another key only when nothing can still mean its old one: it
has no active path, no prepared reference route holds it, and its key is no
longer on the producer, so no view read in the same evaluation holds it. A view
is evaluation-scoped; one kept past the loss of its key may read whichever key
took its node, as a slot-bound view read a slot's new occupant. Reusable nodes
are found at the new key's slot, or by a sweep each time the parent's index
doubles past what survived the last one, so retention follows the producer's
width plus the active and routed paths, not the keys ever read.

An active path whose key the producer lacks waits for it. A producer notifies
its observers once per cycle, and a released slot invalidates its element part
way through a cycle, so neither is a reliable report of a key arriving. Each
active dictionary path therefore subscribes to its own key on that dictionary
(``TSInputTargetKeyWatch``) for as long as it is active. The key's
notification projects that path alone, so an arrival costs one path however
many keys arrive or remain absent, and a producer tick does no work for the
absent ones. The price is one keyed subscription per active dictionary path,
installed at activation and moved at each retarget. The release of a slot is
reported once per element, so the link indexes its observing nodes by tracking
record from the first invalidation on, rather than walking the trie for each.
``getitem_`` releases the child it observes by key
(``TSDInputView::make_passive_at``), which also reaches a key the producer has
lost. ``[dict-key-scaling]`` measures the per-element cost of activation,
retarget, first navigation, arrival and erase, the cost of a tick while a key
is awaited, and the cost and retained bytes of a fresh key per retarget.

An active path can cross a forwarding link below the root, such as one field
of an assembled bundle. That link moves on its own, without the input's own
link moving. The path therefore registers with it as a follower does (P3): the
trie node at the link holds one ``TSInputTargetLinkWatch`` for all active paths
below it. When the link's producer changes, those paths are projected again
onto the new producer, and the consumer wakes if one of them showed a value
before the move or shows one after it. A path below several links holds a watch
at each. The watch ends with the link, or when the input's trie is
unsubscribed. An ordinary tick costs nothing extra, and a read uses the path's
observed handle (hgraph#2264).

For a growing list,
the link also marks the branches waiting for a position, including when
an in-place tail flush invalidates an active position on the same producer.
Retries are gated on root list extent growth (or tail invalidation) so
fixed-extent ticks skip reprojection. When the list grows back into range,
the waiting branch restores its subscription; if the returning position
already has a value, the consumer wakes on that tick. A flushed tail can
take a watched dictionary with it, ending the key watch. The watch then marks
the active paths below its key as waiting for the list, so the same retry
reaches the key, or installs a new watch, once the position returns.

An explicit input bind is quiet — including replaying a producer's current
timestamp into an assembled parent without waking its observers — as is an
explicit non-keyed detach. A running nested graph uses a sampled bind when
its upstream source changes. An empty source in that operation withdraws the
previous observation and preserves the original producer for a same-cycle
return. See `TS-14`_ and `TS-15`_.

When a forwarding endpoint or follower loses a published value — whether
through a move to an unpublished source or an explicit clear — it records
the withdrawal on the link without marking it sampled. The stamp notifies
observers and the assembled parent once and keeps the cycle record available
for a return to the original producer (P6). A keyed input follower reports
removals (TS-15). Forwarding outputs (keyed and non-keyed alike) and
non-keyed followers read invalid, unmodified, with time *never* and no
delta, including across later moves between unpublished producers and across
checkpoint restore. Forwarding checkpoints also preserve whether a bound
alias was established by a sampled bind so re-offering the same idle
producer after restore stays quiet.
See `TS-17`_, `REF-DICTIONARY-RETARGET`_ and `REF-WITHDRAWAL`_.

The follower list is walked safely against change during the walk: a
follower's move can detach other followers (a reference alternative
refreshes synchronously). It uses the slot-observer list's ``for_each``
protocol, with its indexed form for a large fan-out.

**P4. One record per link per cycle, anchored at the first move.** On its
first move of a cycle a link records the producer it was showing and its own
modification stamp. A non-keyed link also saves its last sample time.
Later moves in that cycle change only the current
producer. The record names a producer, never a link, and needs no walk: the
link already holds it.
This implements the specification's `cycle-boundary comparison`_.

**P5. The delta is defined on membership.**

.. math::

   removed = prior \setminus current \qquad added = current \setminus prior

``prior`` is the recorded producer's membership before the cycle and
``current`` the membership of the producer now. A link that moved samples the
children of ``current`` (`TS-17`_). Every test for "was this link showing
published state" is made on the recorded prior producer, not on whatever the
link holds after the move. See `TS-15`_ and `REF-CHAINED`_.

A position below the link is found on both producers by the same path: a
dictionary step by its key, a list or bundle step by its index. A slot is never
carried from one producer to the other. A growing list below the link reports
its length (``size_modified``) in that cycle even when the current producer did
not resize, so a copy of a longer prior list drops its tail. The prior list is
read at its length before the cycle: a position it drops in the cycle of the
move is still compared, from the tail it retains, and one it adds in that cycle
was never shown (hgraph#2507).

**P6. Ending the cycle where it began is not a move.** If the current
producer equals the recorded prior producer, the record is dropped. The link
restores its own stamp and its key set's stamp to what they were before the
first move, and re-attaches its slot observers to that producer. A tick of
that producer in the cycle is kept (`TS-16`_). A sampled bind can precede
the producer's first publication. The link remembers the bind separately
from the time of the last sample. Re-offering that producer through a
different forwarding endpoint changes only which endpoint the link
follows. The producer and active-path subscriptions stay in place so a
tick already being delivered still reaches the follower. Subsequent moves
of the new endpoint reach it too.
Ordinary-to-REF edges sample their initial observation at graph start,
when the input has no prior cycle. `TS-14`_ and `TS-17`_ apply the
same-output rule to sampled binds. See `REF-ROUND-TRIP`_.

On cancellation, a link, keyed or not, restores its last sample time. Its
assembled parent recomputes its clock from the children's own stamps.
Cancellation continues up the tree until a sibling still has a change in
the cycle. This preserves genuine ticks and sibling withdrawals. A consumer
already scheduled by the earlier move can still evaluate and read
``modified() == false`` when all changes cancelled.

**P7. A stop is silent; followers last to the end of the stop cycle.**
Stopping a link detaches the link itself and sends nothing. Its followers
stay in its follower list and keep the producer they show, with their own
subscription to it, for the rest of that cycle (`GRF-25`_). No owner has to
move downstream links before stopping an endpoint, which it cannot do across
a ``REF`` boundary or for a consumer of higher rank (`GRF-27`_).
A link inside a from-``REF`` alternative of the stopped graph is unbound at
the stop. It records what it showed for the rest of that cycle
(``TSInputTargetLinkStorage::retire``), so a consumer that moved to another
branch still reports a nested set or dictionary against it (P4; hgraph#2482).

A follower holds two things that can each go away, and each has one owner of
its lifetime:

- *The producer expires or is destroyed.* Every link showing it subscribes
  to it directly (P2), so the observer lifetime protocol clears its producer
  silently in one step at any depth. A follower keeps its binding to a
  live forwarding endpoint and adopts its next producer when it moves.
- *The followed link expires or is destroyed.* When a retired nested graph
  expires (``expire_retired_nested_graphs``, ``retired_at < now``), and in
  the link's destructor, every remaining follower is detached silently: both
  its endpoint and its producer are reset. A saved ``REF`` to a forwarding
  link in a stopped branch therefore reads invalid from the next cycle, as a
  saved ``REF`` to an owned output of that branch does (`TS-23`_, `REF-EXPIRES`_),
  even when the producer behind it lives on.
- *The slot holding the link is removed.* A link can be a child of a
  container with per-slot lifetime: an entry of a from-``REF`` dictionary
  proxy, a dynamic-list position, a field below one of them. Its storage may
  outlive the removal, but the link is alive only while every slot above it
  is. The liveness read (``ts_data_alive_at`` in ``ts_data/storage.cpp``)
  checks the link's own enclosing slots first, for every link kind (keyed,
  non-keyed forwarding, structural) and whether the link is bound or not,
  and only then follows the producer or reports an unbound link live. From
  the cycle after the removal, a saved ``REF`` to such a link reads invalid
  even while its producer lives on (`TS-23`_, `REF-EXPIRES`_; hgraph#2065).
  The check walks the link's container nesting, not the chain of links, so
  it does not change P10. Removing a from-``REF`` dictionary slot leaves its
  child link bound through the removal cycle so `TS-11`_ reads still see it;
  the link is stopped when the slot is re-inserted or erased, and
  ``TSParentLink::notify_child_modified_slow`` rejects later-cycle producer
  ticks against ``child_alive_at``.

Two use-after-free shapes are required cases under ASan: a chain three links
deep whose producer is destroyed, and a link that is stopped and whose
producer is destroyed afterwards.

**P8. Removals are reported by key.** A removal surface is a range that
carries its own slot space. `TS-19`_ distinguishes membership from child validity.

- *membership removals*: keys that were members before the cycle and are not
  now, whether or not their child ever published. The key set and
  ``capture_delta`` for ``TSD<K, TSL>`` use this range.
- *value removals*: the members among those whose child had published.
  ``removed_values`` and ``removed_items`` use this range.

Links do not offer ``membership_slot_removed`` or
``next_membership_removed_slot``: a slot number from the prior producer must
never index the current one. Their callers (``capture_delta``, the
record/replay memory operator, the output dictionary view and the distributed
boundary) and the Python delta export read the ranges. When serializing an
incremental dictionary delta, the distributed boundary can reach a forwarding
child inside an owned dictionary. It reads membership removals from the
child's key-set range and samples the whole subtree during a producer
transition, including children of overlapping keys.

**P9. Notification.** A keyed move stamps the link and its key set, notifies
the link's observers and notifies the observers of single keys (`TS-35`_),
withdrawal included.

`TS-18`_ specifies the output observation separately. A ``SIGNAL`` offered
a ``REF`` stays bound to its alternative output. On withdrawal it reads
invalid and unmodified, and an active ``SIGNAL`` wakes once. Keyed removal
deltas belong to followers.

Implementation (hgraph#1937). A keyed forwarding link stamps its own clock
when it withdraws, because its followers read that stamp as the removal
event. The input cursor therefore answers ``modified`` for a ``SIGNAL``
at the target root from the output it observes: when that output shows no
value and was not invalidated, the answer is false whatever the link
stamped (``TSInputView::InputDataCursor::modified``). An output shows no
value when its link is unbound, or follows an output that has no value: one
that has not published or that was invalidated, a dictionary or set included.
An empty or invalid ``REF``, a move to an unpublished or concurrently
invalidated dictionary, and the in-place invalidation of the selected owner
therefore read alike. Only a window cleared in place in this cycle keeps
reporting that clear (TS-7); the dereferenced value consumer of the same
chain reads it the same way — ``modified()`` lets the link's re-tracked
stamp through for a ``TSW`` cleared in place — while a direct peer reads
the output's own stamp, which a window's clear does not record. The output examined is the one the whole chain of
forwarding links ends at (nested ``switch_`` outputs, graph parameters, a
``REF`` alternative), not the first link's target: a link's own tracking
never records the clear, so stopping after one hop read a window cleared behind
two forwarding outputs as unmodified and one behind a single output as
modified. Only a window without a value pays for that walk, one step per link;
a dictionary, set, list or scalar answers from the first link (P10), and a
window that shows a value answers there too. The Python ``delta_value`` of a
``SIGNAL`` is ``None`` whenever it reads unmodified, so the removals the link
keeps for followers do not reach it (``delta_value_to_python``). A ``SIGNAL``
that a sampled bind modifies (a new ``switch_`` branch, a reload, a new
``map_`` key) on a forwarding link that did not tick reads the followed
output's current value as its delta, as a plain input does. A sampled
re-point from one keyed owner to another carries the transition's removals
in that delta: the previous owner's key set minus the new owner's is
``removed`` — a shared key appears only in ``modified``, and a previously
published key whose value is gone still counts as removed — and the newly
sampled contents are ``modified`` (``target_link_delta_to_python`` applies
the dictionary follower's own removed-key reconciliation,
``TSDInputView::removed_keys``, to the transition record), exactly the
dictionary follower's delta. A window in the sampled contents is itself
sampled and has no update there, even for a value arriving in the cycle
(TYPE-11), at any depth. The C++ link capture
(``capture_target_link_keyed_delta``) captures the sampled contents with
``capture_current_data_delta(..., sampled = true)``, which leaves every
window out of each collection's change, and ``TSInputView::delta_value``
returns that link delta for a dictionary whose elements hold windows. A
position inside the collection answers ``sampled_through_ancestor()``
when a link strictly above it sampled: the root link, or a forwarding
link between the root and the position, never the position's own link.
A window there reads no delta, and a dictionary, list or bundle there
reads its entry of the root's delta (``sampled_root_delta_at_path``, which
follows dictionary keys, list indices and bundle fields), so each position
agrees with the root (hgraph#2240). The
modification-time operators over a
``REF`` read the designation's own stamp when the selector published this
cycle (``timestamp_ref_compute``), so a publication coincident with the
chosen owner's clear keeps its timestamp instead of reading the owner's
clear. The same read serves a
``SIGNAL`` bound straight to the forwarding output of a graph parameter and
one bound to a ``REF`` alternative. A Python ``SIGNAL`` parameter is packed
into the node's argument bundle as a ``SIGNAL`` field when its source is
a reference (the binding owner dereferences it whole, nested references
included) or holds no ``REF`` at all (``bundle_port`` looks at the source's
own shape, because ``dereference`` would strip nested references first); it
used to take the source's
dereferenced shape, which made it an ordinary dictionary follower and gave
it the follower's withdrawal reading. An assembled or reference-bearing
source keeps the dereferenced shape, whose children are followed one by one.

**P10. Cost.** A read is O(1) in depth; the one exception is a ``SIGNAL`` on a
window that shows no value, which follows its links to the window that
cleared (P9) and is not a keyed chain. The doubling benchmark reads a
``SIGNAL`` at the end of the keyed chain each cycle and prints the cost of
that read (``signal_read_ns``), which must stay flat. A move costs one step per link that
shows the moved producer, which is the number of endpoints whose content
changed. A tick notifies each link that shows the producer once. Nothing is
proportional to depth times keys. The implementation proves this with a
doubling benchmark (100 to 1,600 links) that prints the cost per link for
growth, for a tick and for a move; each must stay flat. The benchmark wires
a direct chain of N keyed links (chained ``switch_``) with no reduce in it.
Before a bind changes the topology, it rejects a direct cycle. If the link
already has followers, the bind also checks the proposed followed path for
a cycle. Adding a follower with no followers of its own takes constant time.

**P11. Storage.** The producer handle and the follower list live in the
structural link storage, beside the slot-observer list. Scalar and other
non-keyed links gain no bytes. The follower list is one tagged pointer for
zero or one follower, which covers every linear chain, and its spill is
counted in ``dynamic_storage_metrics``.

.. _forwarding endpoint definition: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L393-L424
.. _cycle-boundary comparison: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L426-L451
.. _TS-11: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L679-L690
.. _TS-14: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L700-L707
.. _TS-15: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L708-L722
.. _TS-16: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L723-L730
.. _TS-17: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L731-L774
.. _TS-18: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L775-L787
.. _TS-19: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L788-L790
.. _TS-23: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L806-L814
.. _TS-35: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/time_series.md#L883-L888
.. _GRF-25: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/graph.md#L522-L527
.. _GRF-27: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/graph.md#L528-L532
.. _R4-F2: https://github.com/hhenson/hgraph_spec/issues/183
.. _REF-DICTIONARY-RETARGET: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/cases_references.md#ref-dictionary-retarget--ts-14-and-ts-17
.. _REF-EXPIRES: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/cases_references.md#ref-expires--ts-11-and-ts-23
.. _REF-WITHDRAWAL: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/cases_references.md#ref-withdrawal--ts-8-ts-16-ts-17-and-ts-18
.. _REF-CHAINED: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/cases_references.md#ref-chained--ts-15-ts-16-and-ts-17
.. _REF-ROUND-TRIP: https://github.com/hhenson/hgraph_spec/blob/6f8adf3a3e274f3b6f96fb4183623519fd5d3fbf/runtime/cases_references.md#ref-round-trip--ts-14-ts-15-ts-16-and-ts-17

Alternatives
------------

=============================  ==============================================
Model                          Trade-off
=============================  ==============================================
Read through the chain, with   Keeps today's structure. Needs a second
a cache per cycle              delta surface for links in transition, and a
                               cache whose validity depends on every link
                               below. Does not fix stopped endpoints.
                               Revision 1; rejected.
Resolve at bind and do not     One hop, no bookkeeping. Loses every later
follow (``1cc6baa0``)          move of the endpoint (R4-F1, R4-F2). Rejected.
Follow the endpoint, hold the  One hop for reads. Costs a follower list per
producer (this page)           link and one step per follower on a move.
                               A moved endpoint with many followers pays for
                               all of them at once, where a chain paid on
                               each read.
=============================  ==============================================

The follower list follows the structural slot-observer list
(:doc:`linking_strategies`); see P11.

Required cases
--------------

For sets and dictionaries, observing removed keys, values and items, added
keys, membership, single-key observers and the public delta. None uses a
reduce.

==============================================  ==============================
Case                                            Expected
==============================================  ==============================
Inner link withdrawn; outer link stays          Every prior key removed; outer
                                                invalid, delta readable
Inner link retargets to an overlapping key set  Old-only keys removed, new-only
                                                added, overlap sampled
Active ``at(k)`` child; inner link moves to     Child stays on key ``k``;
a producer with the same keys in reversed       a tick of the other key
slot order                                      stays silent (hgraph#2115)
Outer rebinds after inner moved (same cycle)    Diff against what outer showed
                                                before the cycle
Outer rebinds, then inner moves (same cycle)    The same
Inner withdraws, then outer unbinds or moves    Prior keys still removed (P5)
to an unpublished target (same cycle)
One link moves twice, through unpublished       Prior keys still removed (P4)
targets
Inner moves A to B, outer rebinds to A          No delta (P6)
Endpoint stopped before a ``REF`` republishes   Removals from the stopped
(``switch_`` reference output)                  endpoint's producer (P7)
``map_`` child stopped at a lower rank than     The same (P7)
its consumer
``TSD<K, TSL>`` retarget with a vacated key     Exact removed keys (P8)
``dmap_`` over nested dictionaries              Inner-key removals cross the
                                                boundary recursively (P8)
``dmap_`` over forwarding sets or dictionaries  Reconciles the sample including
                                                overlapping children (P8)
Single-key observer on a withdrawn dictionary   Woken, reads absent (P9)
Link first bound to a target that removes a     No removal reported
key in that cycle
Three links deep, the innermost moves           Same delta at every level
Set link following a dictionary link's          Key-set delta on retarget and
``key_set()``                                   on withdrawal (P1)
Three links deep, producer destroyed; link      No read of freed storage,
stopped, then its producer destroyed            under ASan (P7)
Saved ``REF`` to a forwarding link in a         Invalid from the next cycle
stopped ``switch_`` branch                      (P7, TS-23)
Overwrite a saved ``REF`` after expiry          Followers read the new producer
                                                (P1, P7, TS-23)
Inner moves A to B, outer rebinds to A          Key set unmodified, slot
(key-set and slot observers)                    observers attached (P6)
Follower restored from a checkpoint before      First move after restore
the link it follows                             reports the prior keys (P3)
==============================================  ==============================

How ``ordered_reduce`` binds its tail
-------------------------------------

The *tail* is the zero when the collection is empty or the combiner returns
its accumulator parameter, and otherwise the last link's combiner output.

**T1. A zero tail shows the zero's producer, leaf by leaf.** Aliases (a
from-REF alternative, an outer forwarding endpoint) are resolved and each
output leaf is bound to the producer. Fixed lists and bundles need this
today because non-keyed links still read one hop (H5, F2, TS-32).

**T2. A combiner tail follows the combiner's own endpoint.** It is never
resolved by the reduce, whether the endpoint is forwarding, a ``REF`` or
unbound. P3 carries the endpoint's later moves to the output (R4-F1).

**T3. The zero's designation reaches the output at every hop.** A designation
that moves between outputs that have not published must still reach the
consumer, even though it sends no data tick (`R4-F2`_, `TS-17`_,
`REF-WITHDRAWAL`_). ``ordered_reduce`` watches each ``REF`` designation and
each forwarding leaf on the zero's alias chain, not only the first; the
chain's depth is fixed at wiring time, and a move rebinds the tail.
``reduce`` (associative) applies the same rule through the endpoint instead:
both non-keyed and keyed (``TSD``/``TSS``) outputs bind the root endpoint
itself (``ForwardingSourceMode::PreserveEndpoint``), never the producer the
endpoint currently shows, so the published output follows a quiet designation
move through the link chain and the withdrawn target's later publication is
not reachable (hgraph#1974, hgraph#1986, P3). Once a keyed root switches
endpoints and activates the stable ``publication_snapshot``, the snapshot
records that root endpoint rather than its resolved producer and resolves
through it on demand (triggering a full reconcile when the resolved producer
changes), so post-snapshot quiet moves never read a stale withdrawn producer
either (hgraph#1986). If an inner endpoint moved earlier in the same cycle before the snapshot
activates, the snapshot seeds the prior producer's cycle-start membership
(live keys not added this cycle plus keys removed this cycle, stamped before
``evaluation_time``) and round-trips through that producer (P6) before
binding timelessly to the snapshot so followers drop the transient move
cleanly and the subsequent reconciliation emits exact cycle-boundary
removals.
The lifted snapshot's reconciliation compares the producer identity, not the
endpoint: a from-``REF`` zero keeps its root handle across designation
moves, so resolving through it is what lets the lifted root see a re-point
(R4-F2; hgraph#1985 review).

**T4. Withdrawal of a zero tail reads as a direct REF does**, for every
leaf kind (R4-F3). See the ruling below.

**T5. The tail is bound once per cycle, after the chain is reconciled.**
Revision 1 bound it before retiring links. P7 makes that unnecessary (the
spike passes the shrink case without it), and it caused a second move in the
cycle.

**T6. Sampling is unchanged** (H1, H3, H6). P6 makes a sampled rebind to the
endpoint a keyed link already follows a no-op, so the republish after a
collection re-point cannot be a rebind there. A keyed link has one additive
operation, ``resample_current`` (``TSOutputView::resample_forwarding_target``):
it samples the producer it already shows at the cycle time, with every key
added and none removed, and does the same for the links that follow it. It
changes no producer and no follower list.

Implementation notes on the round that applied T1 to T6 (hgraph#1927):

- T2 is a per-link flag, ``follows_endpoint``, set when the link is bound:
  true for anything the combiner returns but its accumulator (its own output,
  or a member, which is an element endpoint), and for a returned accumulator
  only when the link before it is true. The tail resolves only when the flag
  is false (or the chain is empty).
- A tail that moves between outputs that have not published sends no data
  tick, and the move is not a modification (TS-17, TS-18), so no consumer may
  wake for it. The reduce sends ``TSDataObserverSet::notify_designation_moved``,
  which calls ``Notifiable::designation_moved`` (an additive virtual that
  defaults to nothing). Only the zero observer of a reduce that takes this
  output as its zero overrides it, and rebinds (T3). A generic ``notify`` here
  woke active consumers that need no valid input (r4, hgraph#1927).
- ``resample_current`` samples the cycle it is asked for. A transition left by
  an earlier cycle names a prior producer this cycle never moved from, so it is
  cleared first, and the sample never replays its removals (T6).
- T3 walks the alias chain from the zero and, for each forwarding leaf, also
  subscribes the output that owns it, which is the ``REF`` of a from-``REF``
  alternative. A tick of that owner wakes the node, which re-reads the chain.
- The associative ``reduce`` takes T3 without an observer: both direct and
  keyed publication bind the root endpoint as it is (``PreserveEndpoint``),
  and a from-``REF`` alternative keeps its root handle while its designation
  moves, so the published output follows the move through the link chain
  (hgraph#1974, hgraph#1986); once the keyed stable snapshot activates, it
  keeps the root endpoint and resolves the live producer on demand.
- T4 sends the direct-``REF`` notification for every leaf kind. The wake is
  that notification; the unmodified read of a window or dynamic list is
  ``TSInputView::InputDataCursor::modified``, which ignores the link's own
  tick there (hgraph#1934, folded into hgraph#1927).

T1 and T3 are interim. Non-keyed links now follow the same model
(hgraph#1936, below), so the tail simply follows the zero endpoint and both
rules are gone: ``bind_tail`` follows whatever endpoint it is given, the
``follows_endpoint`` flag and the zero observer are deleted, and the
``designation_moved`` channel is removed from the observer API. A later move
of a zero, a bundle leaf, or a two-hop forwarding endpoint reaches the output
through the link itself (P3), including a designation that moves between
outputs that have not published (R3-7a, R3-7b).

Ruling: window and list withdrawal
----------------------------------

Withdrawing a window or dynamic-list ``REF`` wakes an active consumer once.
The input reads invalid and unmodified and has no public delta, both for a
direct reference and through ``ordered_reduce`` (owner ruling on hgraph#1932).
When a fixed-list or bundle follower is itself withdrawn, it also reports no
public delta, including removals from its keyed children (hgraph_spec#183).
A keyed child bound through its own reference follows the keyed rules.
The delta of an assembled parent follows its children. A withdrawn set or
dictionary child has an entry with its removals. Any other withdrawn child has
no entry, although its link's withdrawal stamp still modifies a parent that
stays valid (`TS-17`_, hgraph#2058). The C++ projection decides this in
``input_child_modified_for_parent_time``.

A direct ``REF<TSW>`` or dynamic ``REF<TSL>``, with no reduce, used to read
invalid and *modified*, and the window published an empty replacement
(hgraph#1934). The controller folded that fix into hgraph#1927: the input
cursor no longer counts the link's withdrawal tick as a modification of a
window or dynamic list that has nothing to read, so both the direct reference
and the reduce read invalid and unmodified, with no delta, and an active
consumer is still woken once.

Evidence
--------

Spike ``4dbfcd7d0`` on branch ``spike/q1932-chain-transition`` in the
architect's task tree, on ``1cc6baa0`` with the round 5 candidate. It
applies P1, P4 and P5 and parts of P2, P3, P7 and P9 to keyed links only,
and attempts P6 and P8. Linux, GCC, Release. It is evidence, not an
implementation, and predates revision 3.

What it shows:

- r4's matrix passes: #1918, H1 to H6, F1, F2, R4-F1 (dictionary ``switch_``
  included), R4-F2, R4-F3.
- r3's probes pass for same-cycle withdrawal and double moves (R3-1, R3-2,
  diag-2b), stopped endpoints (R3-4a, R3-4b, c6a, c6b, diag-4c) and
  single-key observers (R3-5a, R3-5b). ``switch_node.cpp`` is not changed.
- r2's probe 2 (``REF<TSD<Int, TSL>>`` retarget) passes; it fails on
  ``main``.
- The exponential cost is gone. r3's chain of 18 links: 1,182 ms before,
  0.45 ms after.
- A move at the bottom of a keyed chain is linear in the links re-pointed:
  185, 412, 1,069 and 2,176 µs for 100, 200, 400 and 800 links.

What it does not show:

- **Per-link cost is not flat on the spike.** Growing the chain one link
  per cycle costs 35, 45, 69, 111 and 191 µs per link at 100 to 1,600 links,
  and a tick of the zero 1.0 to 3.9 µs per link. r3 found the cause:
  ``ts_data_alive_at`` in ``ts_data/storage.cpp`` still walks the chain on
  every liveness check. With that one function reading the producer, r3
  measured 19 to 20 µs per link for growth and 710 to 740 ns per link for a
  tick, flat from 200 to 1,600 links. That measurement is r3's, not
  reproduced here.
- **R3-3, R3-6 and R3-7b fail on the spike.** r3 traced each. R3-3: the
  spike leaves tick subscription on the followed link, which re-stamps the
  outer link after the round trip; P2 and P6 state the rule. R3-6: the spike
  reads a value-removal key where it needs a membership key; P8 separates
  the two. R3-7b: the candidate's zero observer watches one hop; T3.
- **Three existing tests regress on the spike**, each traced by r3. A set
  recovery scenario (``test_component_recovery_scenarios.cpp:268``) and
  checkpoint restore of a reduce with a ``REF`` zero (r2's probe 6): a
  follower restored before the link it follows never receives its producer
  (P3). "Structural REF unbind publishes only previously visible removals"
  (``test_std_operators.cpp:5348``): a set link following a dictionary
  link's key set was given a dictionary producer (P1).
- **Lifetime is not safe on the spike.** r3 reproduced both use-after-free
  shapes named under P7, and a saved ``REF`` to a stopped branch's
  forwarding link that keeps reading its live producer. P7 is the rule; the
  spike has none of it.
- The spike marks a follower sampled when it is re-pointed to nothing (P3),
  does not move active paths or notify the scheduling notifier on a
  re-point (P3), and keeps the producer and a vector of followers on every
  link, which costs 48 bytes on scalar links (P11).
- Not run: Python, ASan, macOS, Windows. Non-keyed links are unchanged.
- r4's ADV-2a, 2d, 2e, 9a and 9b fail on ``main`` and here alike
  (hgraph#1935).

Landing order
-------------

Each step lands green on its own.

1. **hgraph#1932: keyed links follow P1 to P11.** No change to
   ``ordered_reduce_node.cpp`` or ``switch_node.cpp``. Files, as far as the
   required cases need them:

   - the link: ``ts_input/target_link.{h,cpp}``, ``target_link_ops.cpp``,
     ``target_link_structural_state.h`` and the structural storage header
     (P11), ``ts_output/forwarding.h``, ``ts_output/base_view.cpp`` (P3
     and P6), and the slot-observer list (moving a follower in place);
   - readers: the input set and dictionary views, ``ts_input/base_view.cpp``,
     ``ts_input.cpp`` (assembled bundle and list children),
     ``ts_data/storage.cpp`` (``ts_data_alive_at`` reads the producer, P10),
     and ``collection_input_semantics.h`` (projected keyed collections wait
     for a producer);
   - lifetime: ``runtime/graph.cpp`` (``expire_retired_nested_graphs``, P7);
   - removals by key (P8): ``ts_delta.cpp``,
     ``record_replay_memory_impl.h``, ``ts_output/dict_view.cpp`` and
     ``runtime/distributed_boundary.cpp``;
   - Python set and key-set delta export: ``ts_input_conversions.cpp``,
     ``conversion.cpp``, ``python_ops.h``, ``detail/ts_input_seams.h``;
   - restore: ``restore_binding`` passes its producer to followers quietly
     (P3).

   Tests: the required cases in C++ and Python; r3's probes; the two ASan
   cases of P7; the doubling benchmark of P10; the existing suite.
   ``tests/cpp/test_ts_input.cpp`` asserts the two slot cursors on a rebound
   and a withdrawn input (lines 3222 to 3265 on ``main``) and is rewritten
   against the ranges. Updates :doc:`linking_strategies` and pins the
   specification containing `REF-CHAINED`_ and `REF-ROUND-TRIP`_.
2. **hgraph#1934: direct REF withdrawal of a window or dynamic list** reads
   invalid and unmodified and publishes no delta. An active consumer wakes once.
   Folded into hgraph#1927 by the controller (the pull request cap), so it
   lands with step 3.
3. **hgraph#1927.** Merge ``main`` after steps 1 and 2; do not rebase. Apply
   T1 to T6: the round 5 candidate, T3 at every hop, and no early tail bind.
   Add r4's matrix, the tail-moves-while-an-endpoint-moves case and R3-7 as
   C++ and Python regression tests.
4. **Non-keyed links follow the same model** (scalar, window, reference,
   signal, dynamic list, and the bundle/fixed-list kinds), hgraph#1936.
   Landed. It removes the remaining per-hop reads and the scalar forwarding
   special cases, and lets the reduce drop T1 and T3.

   What it adds:

   - A ``TSInputTargetLinkForwardingStorage`` selected by the plan for every
     non-keyed kind, holding the producer handle, the followed endpoint, the
     follower list (one tagged pointer, the slot-observer protocol) and the
     cycle-boundary move record (P4). The record subscribes to the recorded
     prior producer for its lifetime, exactly like the keyed transition, and
     is cleared when the link's own unbind completes.
   - The shared ``TSInputTargetLinkFollower`` registration, so a keyed link
     re-points non-keyed followers and the reverse, through the passive ops
     table (``adopt_producer``, ``followed_endpoint``, ``followers_list``).
   - The scalar special cases are gone: ``scalar_target_link``,
     ``empty_scalar_route`` and the withdrawal branches of the input cursor
     that carried a scalar withdrawal through a chain. The producer model
     makes them unnecessary: a link with no producer does not tick at all.
   - A runtime rebind of a non-keyed forwarding output goes through the
     sampled path (``bind_target_link``), so a placeholder that acquires its
     source re-points its followers with the sample; a running
     ``clear_forwarding_target`` goes through the move record and re-points
     followers too.
   - Withdrawal readings (TS-17, TS-18, hgraph#1934): a follower that loses
     its value through its endpoint wakes an active consumer once and reads
     invalid and unmodified, with no delta, for scalar, window and
     dynamic-list alike; a fixed-list or bundle field withdrawn through its
     reference reports no public delta. The link's own stamp is still kept
     where the owner's explicit clear requires it. The keyed kinds keep
     their removal deltas unchanged.
   - A SIGNAL at the target root keeps the hgraph#1964 contract with the
     producer-direct observation: the stage-6 native route no longer answers
     for it, and when its producer shows no value through a forwarding hop
     the SIGNAL reads the endpoint link's own stamp (P10) only for an
     in-place window clear — the window's own stamp does not record the
     clear — while an invalidation or a withdrawal reads unmodified (TS-18).
   - ``ts_data_alive_at``, ``resolve_forwarding_source`` and the input
     cursor's sample-time helpers jump to the recorded producer in one step;
     the per-hop chain walks in ``structural_sample_time`` and
     ``sampled_through_chain`` are gone (every link records its own moves,
     P3). The one-hop unwrap in ``ts_input.cpp`` inherits the fix: the
     producer is the final output at any depth.
   - A non-keyed sampled re-offer of the endpoint it already follows still
     samples (a wiring-time bind never sampled, and a re-selected branch
     samples again); the P6 round-trip cancellation fires only when the
     cycle record pre-dated the bind. ``resample_current`` now serves every
     link kind (T6).
   - ``delta_value`` answers with a typed null delta for a withdrawn window
     or dynamic list and a null view for the other kinds, and reads the
     producer's delta at the link's own stamp; ``input_data_view`` keeps the
     declared layout when the producer's layout differs (downcast,
     storage-category bindings).

   Growth: the non-keyed link storage gains the producer handle, the followed
   pointer, the follower list and the follower registration (the shared
   follower is 16 bytes with its vtable pointer; the list is one word), about
   48 bytes per non-keyed input child; ``dynamic_storage_metrics`` reports
   the record. The doubling benchmark (P10) is extended to the scalar and
   dynamic-list chains below.

   The doubling benchmark (``tests/cpp/test_non_keyed_forwarding.cpp``,
   tagged ``[.][non-keyed-forwarding-scaling]``, 100 to 1,600 links, Linux,
   GCC, Release; before = ``main`` at ``02cbb41f7``, after = this change):

   .. list-table:: Scalar switch chain (growth µs per link; tick and move ns per link)
      :header-rows: 1

      * - links
        - growth before
        - growth after
        - tick before
        - tick after
        - move before
        - move after
      * - 100
        - 58.5
        - 40.4
        - 2,145
        - 377
        - 3,043
        - 1,263
      * - 200
        - 66.7
        - 43.3
        - 3,543
        - 449
        - 3,068
        - 1,252
      * - 400
        - 61.9
        - 52.3
        - 5,967
        - 528
        - 5,862
        - 1,439
      * - 800
        - 92.6
        - 47.2
        - 13,322
        - 512
        - 14,089
        - 1,472
      * - 1,600
        - 167.7
        - 63.2
        - 23,969
        - 477
        - 23,679
        - 1,962

   The tick cost is flat at about half a microsecond per link (main grew
   linearly with depth — the hop-by-hop read, O(n²) in the chain); the move
   cost is flat at about one and a half microseconds per link (main grew
   from 3.0 to 23.7 µs). Growth is flat and a little lower.

   .. list-table:: Ordered dynamic-list chain (growth µs per link; tick and move ns per link)
      :header-rows: 1

      * - links
        - growth before
        - growth after
        - tick after
        - move after
      * - 100
        - 166.6
        - 29.1
        - 41
        - 142
      * - 200
        - 27.8
        - 26.0
        - ~0
        - 138
      * - 400
        - 37.5
        - 39.2
        - 6
        - 140
      * - 800
        - 58.9
        - 62.3
        - 3
        - 141
      * - 1,600
        - 103.2
        - 105.0
        - 5
        - 152

   On ``main`` the pass-through chain did not re-evaluate at all (tick and
   move below the noise floor); after the change a tick of the zero and a
   move of its reference reach every link at a flat per-link cost — O(n)
   total, one notification per link (P10, P3) — which is the behaviour the
   specification reads, and the tests pin the recorded traces: the move
   alternation per cycle, and the TS-16 pattern for growth (the tail
   re-points each cycle but shows the same output, so only the initial
   publication records).

   Two known-open cases remain and are reported as validation limits: a
   component reference recovery on a moving list (``test_reference_checkpoint.cpp:173``)
   and a service-wiring request/reply switch flip (``test_service_wiring.cpp:3115``);
   the suite is otherwise green including the merged hgraph#1964 SIGNAL
   cases.
