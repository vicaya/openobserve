// A Verus model of the ingester's write path with ZO_WAL_FSYNC_DISABLED=false.
//
// Run: verus src/ingester/proofs/durable_ack_model.rs
//
// This proves properties of the MODEL below, not of the Rust code in `src/`.
//
// Proven, in every reachable state, with crashes and power loss between any two steps:
//   * Safety: every acknowledged batch has a complete, durable copy that a restart will find.
//   * Recovery: a failure-free schedule exists after which every acknowledged batch is in storage
//     and in the file list. That it eventually runs is a fairness assumption, not proven.
//
// Storage assumptions:
//   * A successful sync is durable. Power loss may undo or keep each step that was not synced yet.
//   * After a failed sync the unsynced bytes may be gone, even if a later sync succeeds.
//   * Synced data is never corrupted, and replay finds the end of a record that was cut short.
//   * A put to storage and a commit to the file list are atomic, and durable once synced.
//
// Not modelled: queries, compaction, retention, stream deletion, the write queue, duplicates.
//
// Design rules the code must follow (the proof depends on each):
//   R1. Acknowledge a batch only after a sync covered it in its own WAL file.
//   R2. Never sync a WAL file again after a failed sync.
//   R3. A batch enters WAL file g and memtable g together, with no rotation in between.
//   R4. Write the lock file only after the dumped files are durable.
//   R5. Delete the WAL file only after the lock file is durable.
//   R6. Delete the lock file only after the renames are durable.
//   R7. Add a file to the file list only after its copy in storage is durable.
//   R8. Delete the local file only after its file list entry is durable.

use vstd::prelude::*;

verus! {

pub type Batch = int;

/// Whether a file, name or entry exists: as running code sees it, and after a power loss.
pub struct Flag {
    pub now: bool,
    pub disk: bool,
}

pub open spec fn kept(f: Flag) -> bool {
    f.now && f.disk
}

pub open spec fn touched(f: Flag) -> bool {
    f.now || f.disk
}

pub open spec fn set(f: Flag, now: bool) -> Flag {
    Flag { now, ..f }
}

pub open spec fn flushed(f: Flag) -> Flag {
    Flag { disk: f.now, ..f }
}

/// A WAL file, its memtable, and everything made from them.
pub struct Gen {
    pub rows: Seq<Batch>,   // written to the WAL file
    pub synced: int,        // rows[..synced] are durable as far as the code knows
    pub hard: int,          // rows[..hard] really are
    pub failed: bool,       // a sync failed
    pub mem: bool,          // the memtable is in memory
    pub whole: bool,        // memtable and dump have every row of the WAL file
    pub wal: Flag,
    pub dump: Flag,         // the parquet or pack files, under either name
    pub lock: Flag,
    pub named: Flag,        // the dump has its final name
    pub stored: Flag,
    pub listed: Flag,
}

pub struct State {
    pub running: bool,
    pub cur: int,           // the generation that takes writes
    pub gens: Map<int, Gen>,
    pub acked: Set<Batch>,
}

/// What a crash leaves of one generation. A process crash is the case that keeps every flag.
pub struct Loss {
    pub len: int,
    pub wal: bool,
    pub dump: bool,
    pub lock: bool,
    pub named: bool,
    pub stored: bool,
    pub listed: bool,
}

pub enum Op {
    Write(Batch, bool),     // the flag: into this generation's memtable too
    Sync,
    SyncFails,
    Dump,
    SyncDump,
    Lock,
    SyncLock,
    DeleteWal,
    Rename,
    SyncNames,
    DeleteLock,
    Store,
    SyncStore,
    List,
    SyncList,
    DeleteLocal,
    WriteBack,              // the kernel writes out names on its own
    Replay,                 // after a restart
    DeleteOrphan,           // after a restart
}

pub enum Step {
    Gen(int, Op),
    Ack(int, int),
    Rotate,
    Crash(Map<int, Loss>),
    Restart,
}

pub open spec fn new_gen() -> Gen {
    let none = Flag { now: false, disk: false };
    Gen {
        rows: Seq::empty(),
        synced: 0,
        hard: 0,
        failed: false,
        mem: true,
        whole: true,
        wal: Flag { now: true, disk: true },
        dump: none,
        lock: none,
        named: none,
        stored: none,
        listed: none,
    }
}

pub open spec fn init() -> State {
    State { running: true, cur: 0, gens: Map::empty().insert(0, new_gen()), acked: Set::empty() }
}

pub open spec fn takes_writes(op: Op) -> bool {
    op is Write || op is Sync || op is SyncFails
}

pub open spec fn op_enabled(g: Gen, op: Op) -> bool {
    match op {
        Op::Write(_, together) => g.mem && together,                    // R3
        Op::Sync => !g.failed,                                          // R2
        Op::SyncFails => true,
        Op::Dump => g.mem,
        Op::SyncDump => true,
        Op::Lock => kept(g.dump),                                       // R4
        Op::SyncLock => true,
        Op::DeleteWal => kept(g.lock),                                  // R5
        Op::Rename => g.lock.now && !g.wal.now && g.dump.now,
        Op::SyncNames => true,
        Op::DeleteLock => kept(g.named),                                // R6
        Op::Store => g.named.now && g.dump.now,
        Op::SyncStore => true,
        Op::List => kept(g.stored),                                     // R7
        Op::SyncList => true,
        Op::DeleteLocal => kept(g.listed),                              // R8
        Op::WriteBack => true,
        Op::Replay => g.wal.now && !g.lock.now && !g.mem,
        Op::DeleteOrphan => !g.mem && !g.lock.now && !g.named.now,
    }
}

pub open spec fn op_apply(g: Gen, op: Op) -> Gen {
    match op {
        Op::Write(b, together) => Gen { rows: g.rows.push(b), whole: g.whole && together, ..g },
        Op::Sync => Gen {
            synced: g.rows.len() as int,
            hard: if g.failed { g.hard } else { g.rows.len() as int },
            ..g
        },
        Op::SyncFails => Gen { failed: true, ..g },
        Op::Dump => Gen { dump: set(g.dump, true), ..g },
        Op::SyncDump => Gen { dump: flushed(g.dump), ..g },
        Op::Lock => Gen { lock: set(g.lock, true), ..g },
        Op::SyncLock => Gen { lock: flushed(g.lock), ..g },
        Op::DeleteWal => Gen { wal: set(g.wal, false), ..g },
        Op::Rename => Gen { named: set(g.named, true), ..g },
        Op::SyncNames => Gen { named: flushed(g.named), ..g },
        Op::DeleteLock => Gen { lock: set(g.lock, false), ..g },
        Op::Store => Gen { stored: set(g.stored, true), ..g },
        Op::SyncStore => Gen { stored: flushed(g.stored), ..g },
        Op::List => Gen { listed: set(g.listed, true), ..g },
        Op::SyncList => Gen { listed: flushed(g.listed), ..g },
        Op::DeleteLocal => Gen { dump: set(g.dump, false), ..g },
        // Not the dump, storage or file list: a name alone does not make their content durable.
        Op::WriteBack => Gen {
            wal: flushed(g.wal),
            lock: flushed(g.lock),
            named: flushed(g.named),
            ..g
        },
        Op::Replay => Gen { mem: true, whole: true, ..g },
        Op::DeleteOrphan => Gen { dump: set(g.dump, false), ..g },
    }
}

/// Keeps what is durable, and either version of what is not.
pub open spec fn after_loss(f: Flag, keep_now: bool) -> Flag {
    let left = if keep_now { f.now } else { f.disk };
    Flag { now: left, disk: left }
}

pub open spec fn crashed(g: Gen, l: Loss) -> Gen {
    Gen {
        rows: g.rows.subrange(0, l.len),
        synced: if g.synced < l.len { g.synced } else { l.len },
        hard: l.len,
        failed: g.failed,
        mem: false,
        whole: g.whole,
        wal: after_loss(g.wal, l.wal),
        dump: after_loss(g.dump, l.dump),
        lock: after_loss(g.lock, l.lock),
        named: after_loss(g.named, l.named),
        stored: after_loss(g.stored, l.stored),
        listed: after_loss(g.listed, l.listed),
    }
}

pub open spec fn enabled(s: State, a: Step) -> bool {
    match a {
        Step::Gen(g, op) => s.running && op_enabled(s.gens[g], op)
            && if takes_writes(op) { g == s.cur } else { 0 <= g < s.cur },
        Step::Ack(g, i) => s.running && 0 <= g <= s.cur && 0 <= i < s.gens[g].synced,   // R1
        Step::Rotate => s.running
            && (s.gens[s.cur].failed || s.gens[s.cur].synced == s.gens[s.cur].rows.len()),
        Step::Crash(loss) => forall|g: int| 0 <= g <= s.cur ==>
            (#[trigger] s.gens[g]).hard <= loss[g].len <= s.gens[g].rows.len(),
        Step::Restart => !s.running,
    }
}

pub open spec fn apply(s: State, a: Step) -> State {
    match a {
        Step::Gen(g, op) => State { gens: s.gens.insert(g, op_apply(s.gens[g], op)), ..s },
        Step::Ack(g, i) => State { acked: s.acked.insert(s.gens[g].rows[i]), ..s },
        Step::Rotate => State { cur: s.cur + 1, gens: s.gens.insert(s.cur + 1, new_gen()), ..s },
        Step::Crash(loss) => State {
            running: false,
            gens: s.gens.map_entries(|g: int, x: Gen| crashed(x, loss[g])),
            ..s
        },
        Step::Restart => State {
            running: true,
            cur: s.cur + 1,
            gens: s.gens.insert(s.cur + 1, new_gen()),
            ..s
        },
    }
}

pub open spec fn in_storage(g: Gen) -> bool {
    kept(g.stored) && kept(g.listed)
}

/// A restart after any crash finds a complete copy.
pub open spec fn safe(g: Gen) -> bool {
    ||| kept(g.wal)
    ||| g.whole && kept(g.dump) && (kept(g.lock) || kept(g.named))
    ||| g.whole && in_storage(g)
}

pub open spec fn gen_inv(g: Gen) -> bool {
    &&& 0 <= g.synced <= g.hard <= g.rows.len()
    &&& g.whole
    &&& safe(g)
    // Recovery deletes the WAL file when it sees the lock file.
    &&& touched(g.lock) ==> kept(g.dump) || in_storage(g)
    &&& g.lock.disk && !g.lock.now ==> kept(g.named)
    &&& touched(g.listed) ==> kept(g.stored)
}

pub open spec fn holds(s: State, g: int, i: int, b: Batch) -> bool {
    0 <= g <= s.cur && 0 <= i < s.gens[g].synced && s.gens[g].rows[i] == b
}

pub open spec fn inv(s: State) -> bool {
    &&& 0 <= s.cur
    &&& forall|g: int| 0 <= g <= s.cur ==> #[trigger] s.gens.contains_key(g)
    &&& forall|g: int| 0 <= g <= s.cur ==> gen_inv(#[trigger] s.gens[g])
    &&& forall|b: Batch| #[trigger] s.acked.contains(b) ==> exists|g: int, i: int| holds(s, g, i, b)
}

proof fn op_keeps_inv(g: Gen, op: Op)
    requires gen_inv(g), op_enabled(g, op),
    ensures
        gen_inv(op_apply(g, op)),
        op_apply(g, op).synced >= g.synced,
        forall|i: int| 0 <= i < g.synced ==> #[trigger] op_apply(g, op).rows[i] == g.rows[i],
{
}

proof fn crash_keeps_inv(g: Gen, l: Loss)
    requires gen_inv(g), g.hard <= l.len <= g.rows.len(),
    ensures
        gen_inv(crashed(g, l)),
        crashed(g, l).synced == g.synced,
        forall|i: int| 0 <= i < g.synced ==> #[trigger] crashed(g, l).rows[i] == g.rows[i],
{
}

pub proof fn step_keeps_inv(s: State, a: Step)
    requires inv(s), enabled(s, a),
    ensures inv(apply(s, a)),
{
    let t = apply(s, a);
    assert forall|g: int| 0 <= g <= t.cur implies #[trigger] t.gens.contains_key(g) by {
        assert(g <= s.cur ==> s.gens.contains_key(g));
    }
    assert forall|g: int| 0 <= g <= t.cur implies gen_inv(#[trigger] t.gens[g]) by {
        if g <= s.cur {
            assert(s.gens.contains_key(g));
            assert(gen_inv(s.gens[g]));
            match a {
                Step::Gen(h, op) => { if h == g { op_keeps_inv(s.gens[g], op); } },
                Step::Crash(loss) => { crash_keeps_inv(s.gens[g], loss[g]); },
                _ => {},
            }
        }
    }
    assert forall|b: Batch| #[trigger] t.acked.contains(b) implies
        exists|g: int, i: int| holds(t, g, i, b) by {
        if s.acked.contains(b) {
            let (g, i) = choose|g: int, i: int| holds(s, g, i, b);
            assert(s.gens.contains_key(g));
            assert(gen_inv(s.gens[g]));
            match a {
                Step::Gen(h, op) => { if h == g { op_keeps_inv(s.gens[g], op); } },
                Step::Crash(loss) => { crash_keeps_inv(s.gens[g], loss[g]); },
                _ => {},
            }
            assert(holds(t, g, i, b));
        } else {
            match a {
                Step::Ack(g, i) => { assert(holds(t, g, i, b)); },
                _ => {},
            }
        }
    }
}

pub open spec fn run(s: State, steps: Seq<Step>) -> State
    decreases steps.len(),
{
    if steps.len() == 0 { s } else { apply(run(s, steps.drop_last()), steps.last()) }
}

pub open spec fn valid(s: State, steps: Seq<Step>) -> bool
    decreases steps.len(),
{
    steps.len() == 0 || (valid(s, steps.drop_last())
        && enabled(run(s, steps.drop_last()), steps.last()))
}

proof fn run_keeps_inv(s: State, steps: Seq<Step>)
    requires inv(s), valid(s, steps),
    ensures inv(run(s, steps)),
    decreases steps.len(),
{
    if steps.len() > 0 {
        run_keeps_inv(s, steps.drop_last());
        step_keeps_inv(run(s, steps.drop_last()), steps.last());
    }
}

proof fn reachable_has_inv(steps: Seq<Step>)
    requires valid(init(), steps),
    ensures inv(run(init(), steps)),
{
    assert(gen_inv(new_gen()));
    assert(inv(init()));
    run_keeps_inv(init(), steps);
}

/// Safety: an acknowledged batch is in a synced part of a generation that has a durable copy.
pub proof fn no_acked_batch_is_lost(steps: Seq<Step>, b: Batch)
    requires valid(init(), steps), run(init(), steps).acked.contains(b),
    ensures ({
        let s = run(init(), steps);
        exists|g: int, i: int| #[trigger] holds(s, g, i, b) && safe(s.gens[g])
    }),
{
    reachable_has_inv(steps);
    let s = run(init(), steps);
    let (g, i) = choose|g: int, i: int| holds(s, g, i, b);
    assert(gen_inv(s.gens[g]));
    assert(holds(s, g, i, b) && safe(s.gens[g]));
}

/// A failure-free schedule, and the state it leads to.
pub open spec fn leads(s: State, steps: Seq<Step>, t: State) -> bool {
    &&& valid(s, steps)
    &&& run(s, steps) == t
    &&& forall|i: int| 0 <= i < steps.len() ==> !((#[trigger] steps[i]) is Crash)
}

proof fn then(s: State, steps: Seq<Step>, t: State, a: Step) -> (r: Seq<Step>)
    requires leads(s, steps, t), enabled(t, a), !(a is Crash), inv(t),
    ensures leads(s, r, apply(t, a)), inv(apply(t, a)),
{
    let r = steps.push(a);
    assert(r.drop_last() =~= steps);
    step_keeps_inv(t, a);
    r
}

/// Moves on by one step of generation `g`; no other generation changes.
proof fn go(s: State, steps: Seq<Step>, t: State, g: int, op: Op) -> (r: (Seq<Step>, State))
    requires
        leads(s, steps, t), inv(t), t.running, 0 <= g < t.cur,
        op_enabled(t.gens[g], op), !takes_writes(op),
    ensures
        leads(s, r.0, r.1), inv(r.1), r.1.running, r.1.cur == t.cur, r.1.acked == t.acked,
        r.1.gens == t.gens.insert(g, op_apply(t.gens[g], op)),
{
    (then(s, steps, t, Step::Gen(g, op)), apply(t, Step::Gen(g, op)))
}

/// Brings generation `g` into storage, from whatever a crash has left of it.
proof fn finish(s: State, steps: Seq<Step>, t: State, g: int) -> (r: (Seq<Step>, State))
    requires leads(s, steps, t), inv(t), t.running, 0 <= g < t.cur,
    ensures
        leads(s, r.0, r.1), inv(r.1), r.1.running, r.1.cur == t.cur, r.1.acked == t.acked,
        in_storage(r.1.gens[g]),
        forall|h: int| h != g ==> #[trigger] r.1.gens[h] == t.gens[h],
{
    assert(gen_inv(t.gens[g]));
    let mut p = (steps, t);
    if !in_storage(t.gens[g]) {
        if !(kept(t.gens[g].dump) && kept(t.gens[g].named)) {
            if !t.gens[g].lock.now {
                if !t.gens[g].mem {
                    p = go(s, p.0, p.1, g, Op::Replay);
                }
                p = go(s, p.0, p.1, g, Op::Dump);
                p = go(s, p.0, p.1, g, Op::SyncDump);
                p = go(s, p.0, p.1, g, Op::Lock);
            }
            p = go(s, p.0, p.1, g, Op::SyncLock);
            p = go(s, p.0, p.1, g, Op::DeleteWal);
            p = go(s, p.0, p.1, g, Op::Rename);
            p = go(s, p.0, p.1, g, Op::SyncNames);
        }
        p = go(s, p.0, p.1, g, Op::Store);
        p = go(s, p.0, p.1, g, Op::SyncStore);
        p = go(s, p.0, p.1, g, Op::List);
        p = go(s, p.0, p.1, g, Op::SyncList);
    }
    p
}

proof fn finish_below(s: State, steps: Seq<Step>, t: State, n: int) -> (r: (Seq<Step>, State))
    requires leads(s, steps, t), inv(t), t.running, 0 <= n <= t.cur,
    ensures
        leads(s, r.0, r.1), inv(r.1), r.1.running, r.1.cur == t.cur, r.1.acked == t.acked,
        forall|g: int| 0 <= g < n ==> in_storage(#[trigger] r.1.gens[g]),
        forall|g: int| g >= n ==> #[trigger] r.1.gens[g] == t.gens[g],
    decreases n,
{
    if n == 0 {
        (steps, t)
    } else {
        let p = finish_below(s, steps, t, n - 1);
        finish(s, p.0, p.1, n - 1)
    }
}

/// Recovery: whatever failures have happened, every acknowledged batch can still be brought into
/// storage and the file list without another failure.
pub proof fn can_always_store(history: Seq<Step>) -> (steps: Seq<Step>)
    requires valid(init(), history),
    ensures ({
        let s = run(init(), history);
        let t = run(s, steps);
        &&& leads(s, steps, t)
        &&& t.acked == s.acked
        &&& forall|b: Batch| #[trigger] s.acked.contains(b) ==>
            exists|g: int, i: int| #[trigger] holds(t, g, i, b) && in_storage(t.gens[g])
    }),
{
    reachable_has_inv(history);
    let s = run(init(), history);
    let mut steps = Seq::<Step>::empty();
    let mut t = s;
    assert(leads(s, steps, t));
    if !t.running {
        steps = then(s, steps, t, Step::Restart);
        t = apply(t, Step::Restart);
    }
    if !t.gens[t.cur].failed {
        steps = then(s, steps, t, Step::Gen(t.cur, Op::Sync));
        t = apply(t, Step::Gen(t.cur, Op::Sync));
    }
    steps = then(s, steps, t, Step::Rotate);
    t = apply(t, Step::Rotate);
    let p = finish_below(s, steps, t, t.cur);
    let end = p.1;
    assert forall|b: Batch| #[trigger] s.acked.contains(b) implies
        exists|g: int, i: int| #[trigger] holds(end, g, i, b) && in_storage(end.gens[g]) by {
        assert(end.acked.contains(b));
        let (g, i) = choose|g: int, i: int| holds(end, g, i, b);
        // The generation that takes writes is new and empty.
        assert(end.gens[end.cur] == new_gen());
        assert(g < end.cur);
        assert(holds(end, g, i, b) && in_storage(end.gens[g]));
    }
    p.0
}

} // verus!

fn main() {}
