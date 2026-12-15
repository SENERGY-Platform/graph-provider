# Design decisions and rejected alternatives

Why the service is shaped the way it is, and what was considered and dropped. Kept
because a rejected alternative is the part nobody reconstructs later — the shape that
was chosen is visible in the code, the three that were not are not.

## Scope

Holds for the decisions that are load-bearing: removing one of them changes what the
service is, not how it is written. Each names its reason, and where a decision rests on
a fact about a foreign system, that fact is named too, so the decision can be re-checked
when the system changes.

**Not this if**: you are after the mechanics rather than the reasoning — those are in
[architecture.md](architecture.md), [reconciliation.md](reconciliation.md) and
[structure-heuristic.md](structure-heuristic.md).

**Breadth**: `allgemein` for the reasoning, which follows from the design of the
systems involved. The individual observations about foreign services are marked where
they are `einzelfall`.

## A separate service, not part of the device-repository

Deriving a structure from readings needs the timescale wrapper and the Keycloak Admin
API. The device-repository has neither and should not get them: it is the store for
graphs, not their author. Adding two outbound dependencies to a storage service to give
it an opinion about content is the larger change of the two.

## No database

Everything the service holds is a cache, rebuildable from the device-repository,
permissions-v2 and Keycloak. A database would be a second copy of state that is already
authoritative elsewhere, plus a migration and a backup story for data whose loss costs
one refresh.

What that needs in exchange is somewhere to record what the service itself wrote, so a
later run can tell its own work from a user's edit. That record lives on the graph, as
attributes — provenance travels with the object it describes, so a restart changes
nothing and there is no store to keep in step. See
[graph-contract.md](graph-contract.md).

**Rejected: a local snapshot of the graphs.** It would have to be reconciled with the
repository on every pass anyway, because a user may have edited in between — so it buys
nothing and can be wrong.

## Kafka is a trigger, not a source

Nothing is derived from a message body.

Not because a replay would be incomplete: the topics are created with `retention.ms=-1`
and `cleanup.policy=compact`, so a full read does yield the latest state of every key.
An earlier version of this reasoning claimed a few days of retention and was simply
wrong about it. The reason is that a projection built here would be a second opinion
about state this service does not own. Two copies can disagree, and the one built here
would be the one nobody notices is stale. Asking the source costs one request per
changed id and cannot drift.

**Rejected: polling the graphs endpoint per interval.** That was the fallback before
graph events existed. It stays as the safety net, but as the only mechanism it makes
the latency of noticing a user's edit equal to the interval.

## One instance, no lease

See [architecture.md](architecture.md). The alternative is a lease, which is shared
state, which is the database this design does without.

## Structure is generated once, then only extended

The full heuristic runs when a group's graph is created. Afterwards the service adds
and removes device nodes and never re-parents an existing edge, even when newer
readings suggest a better tree.

Silently undoing a user's manual correction is worse than leaving a suboptimal guess in
place. The heuristic is a guess (see [known-limitations.md](known-limitations.md)); a
user's correction is knowledge.

**Rejected: recomputing the structure when the readings change enough.** Without a
database there is also nowhere for a better proposal to wait between two runs — it
would have to be recomputed on demand — and it would still have to decide whether to
overwrite a user, which is the question above.

## Only two synthetic nodes, and the second one earns it

Every intermediate node in a generated graph is a meter that actually measures. The
service invents no grouping levels from locations or from name patterns: a level a user
cannot verify against a reading is a level they have to undo.

The root is one exception by necessity — the graph model demands a single sink that is
not a device. The second is the collector for devices whose type measures no medium at
all. It was added after a real site came out as one meter and eighty-five contacts,
motion sensors and remotes side by side at the root, which is technically correct and
useless to look at. Those devices still appear — every device must be in its company's
graph — but they no longer crowd out the thing the graph is for. Its label is
configurable and it carries a translation key so the graph view can localise it.

A device that could have reported a reading and did not is deliberately **not**
collected there: it belongs in the flow, and it hangs off the root where it is visible.

**Rejected: grouping levels from platform locations.** The service does not read
locations and derives nothing from them. A location is where a device is, not what
feeds it, and the two coincide often enough to look convincing and rarely enough to
mislead.

## The technical user owns the graph, the group may only edit

The configured `service_user_id` is `Graph.Owner` and the graph's only administrator.
The group gets read, write and execute — members may edit, but may not delete the
company graph or re-share it to someone else.

This also satisfies the permissions model: a resource's permissions must name at least
one user with `administrate`, so a graph shared only with a group would be invalid.

## The group id is the identity, the path is not

Keycloak rewrites a group's path when the group is renamed. A graph found by path would
be orphaned on a rename and a second one created beside it — and the first one carries
everything the user had built. The id changes for nothing short of deleting the group.
The path is kept beside it because sharing needs it.

## Group changes are polled

The realm has no admin event listener, so there is no event stream for group CRUD. The
poll interval is therefore also the worst-case latency for noticing a new company.

## A new device lands as a measuring point, not as a device node

`einzelfall`, DAS-270 (2026-11-24). A device node ties the graph to one piece of
hardware: when the meter is replaced the node has to be replaced, and the history of
what the position measured is cut at the swap. The device repository has a thing of
`kind: "meter"` for exactly that, a measuring point that devices are linked to for a
period. So a device this service adds is a meter thing named after the device, a link
from the device to it that is open from the moment it is made, and a node of resource
type `thing` in the thing's id where the device node would have been.

- **The placement is unchanged.** It still reads the device's readings; a thing node is
  read through the device linked to it, so a graph made of meters offers parents like one
  made of device nodes.
- **Nothing is invented about the meter.** No readings at the link, no factor, no carrier
  or grid attribute: none of them is known when a device is first seen, and a wrong one is
  worse than none. A person fills them in where the replacement is entered.
- **Owner and sharing follow the graph.** The service user owns the thing and is its only
  administrator; the group gets read, write and execute on it, as on the graph. A member
  who can read the company graph but not the things it points at would see nodes that do
  not resolve. Write is there so the guided actions (replace a device) work for the group.
- **The thing carries the group's id** (`graph-provider/keycloak-group-id`), the same
  provenance the graph has, and it is how a pass recognises a meter it made itself.
- **Existing device nodes stay.** Turning them into meters is a migration of its own,
  done once and by hand; this service never converts a node, and refuses to write a graph
  in which a node id would change what it stands for (the repository answers that with a
  400).
- **`PUT` without `at` for additions, `mode=change` at now for removals.** An addition stays
  a correction at now, which is what every writer did before and what keeps the history the writer cannot see: versions that ended, and
  versions that have not started. This service reads the projection at now, edits it,
  and sends it back. It sends no `valid_from` or `valid_until` - the pinned models module
  has no such fields, and the repository answers them on an added element with a 400.

**Rejected: falling back to a device node when the thing cannot be made.** A device
node and a meter for the same device would be two representations of one position, which
is what the migration is meant to end. A failure ends the group's pass instead, and the
next one finds what was made.

**Rejected: bumping device-repository and models.** The repository's thing endpoints
live in its v3 module; moving this service over would touch every import for five
requests. `pkg/things` is a client of its own with the fields this service uses, and the
models module is untouched. Revisit when the service moves to v3 for other reasons.

## A device marked no-meter stays a device node

`einzelfall`, TEHA-175 (2026-12-14). A device with the attribute `graph-provider/no-meter`
set to `true`, whatever its origin, is never given a meter thing. It is placed as a device
node while no device node with its id is in the graph. The reason is a wallbox: it stays a
device node by design (TEHA-175, Ansatz 1), and the vehicles charged at it are consumer
things, each linked to the wallbox for the period of one charging session.

- **The link does not place the device.** A device with the attribute counts as in the
  graph only through a device node of its own. A thing of the graph linked to it does not
  count, so the device is added as a device node even then, and the link stays as it is.
- **No meter is made, and an existing one is not undone.** A device that already has a
  meter thing when it gets the attribute keeps its link; see
  [known-limitations.md](known-limitations.md).
- **The mark is read, never written.** The attribute is set outside this service, as
  `inactive` is.

## Deliberately out of scope

- **Graphs created by users.** The service neither reads nor modifies them. That is a
  decision about what this service is for, not a limit on what it could reach: its
  token would be allowed to write them.
- **Deleting graphs of deleted groups.** The group attribute and the share are removed;
  the graph stays. Deleting a user's work in response to a directory event is the
  harsher of the two actions, and the graph remains usable to its owner.
- **Ending nodes, or links on things this service did not make.** A device that leaves
  the group has the link of its own meter ended after two missing passes, see
  [reconciliation.md](reconciliation.md); thing and node stay.
- **Edge weights below 100.** A tree does not need them. As soon as a device may have
  two parents, that becomes its own subject.
