# Walkthrough

A script for presenting the demo. The acts themselves took just under five minutes on PostgreSQL. With the talking,
plan for about ten; that is an estimate, nobody has rehearsed it. For what each check proves and what it does not,
see the [README](../README.md).

## Before

```sh
cd examples/dispute-agent/demo
./demo.sh postgres --auto     # once, beforehand: builds the images, and shows that this machine passes
./demo.sh postgres            # the presentation
```

- Use PostgreSQL. Kafka runs the same acts, in about 7 minutes instead of 4 to 5, and the extra time is waiting.
- Use a terminal at least 100 columns wide, with a large font.
- The run stops after each act and waits for Enter. Talk then, not over the output.
- Leave the model scripted. No real provider has been tried with this demo.

The times, counts and node names below are from one run on PostgreSQL on an Apple Silicon Mac. Yours will differ:
how many calls a node waits for when it is hit, how many late results come, how long a takeover takes. Act 3 may
also repeat its fault, up to three attempts in all, and says so. Where the acts wait, they wait for real: for a node
to be declared dead (6 s), a merchant's deadline (60 s), an agent to be idle (20 s).

## Opening, 30 seconds

> This is an agent that handles card chargebacks. It gathers evidence, has a model assess it, asks the merchant when
> the amount is large, and files a response with the card network. That is a few seconds of work spread over days,
> and filing twice costs money. The agent logic is the easy part. What is hard is everything that happens in
> between. So we are going to break things.

> Every check prints what it expected, what it saw, and who says so. Watch for "world's ledger". That is the program
> playing the outside: the carrier, the card network, the model. It writes down every request it gets, and it is not
> part of Truso.

## The acts

### 1. The upstream sends duplicates (2 s)

**Say.** Payment systems deliver at least once. We send 20 chargebacks, each twice, out of order.

**Appears.** Three checks, `20 of 20`.

**Point at.** The third: `one opening command received and one refused as 'duplicate_command'`. The app would refuse
a second opening by itself, so "one case each" proves little. This line shows that Truso stopped the repeat before
the app's code ran.

### 2. A node dies in the middle of a call (about 15 s)

**Say.** The carrier is slow. While a node waits for it, we kill the node with `kill -9`.

**Appears.** `Takeover: 6.4 s after the kill`. The waiting time is the setting for how long a node may be silent, 6
s here.

**Point at.** `4 calls cut off, each made again under the same call id`. The call was written down before it was
made, so the new owner knows what was under way.

### 3. A paused node comes back as a zombie (about 15 s)

**Say.** Worse than a dead node is one that freezes, loses its work to another, then wakes up and carries on.

**Appears.** `docker pause`, the takeover, `docker unpause`.

**Point at.** `5 late results journaled as DuplicateResultIgnored`. Both owners got an answer, one counted.

**Do not say** that the old node writes nothing. It can hand over a result it already had; it is recorded and
ignored.

### 4. The effect that must happen once (about 1 min)

This is the act to slow down for.

**Say.** The card network has filed our response. The node dies before it hears so. Send it again, or not? Guess
wrong one way and you pay twice, the other way and you miss the deadline.

**Appears.** Two faults. First the network files and does not answer, and the node is killed. Then it receives and
does nothing, and the node is paused. After each takeover the new owner waits about 13 s, until the old request can
no longer be carried out. Use that wait to explain it.

**Point at.** `after the kill: 2 x submit > done; after the pause: 2 x submit > not_done > submit`. It asked first
both times. What was filed was not sent again; what was not filed was sent once.

**Be straight about** the limit on the screen: this needs a receiver that can be asked. Without one, the outcome
after a crash is unknown, and a person settles it.

### 5. People answer late, or never (about 1 min 30 s)

**Say.** Large cases need the merchant's word. In production that is seven days, here 60 seconds: a setting, not a
simulated clock. While they wait, we stop all three nodes.

**Appears.** `The nodes were back 2.2 s later`. Three merchants reply, five stay silent, and the deadline runs out.

**Point at.** `8 spanned the restart, 8 closed once, 0 early`. Also: the three merchants said `accept` where the
model had advised `fight`, and the person decided.

**While you wait** (about a minute, then up to 30 s for the merchants' digests): each merchant has an agent of its
own. Each case tells it when it opens and closes. That is how agents talk to each other here: by messages, journaled
like everything else.

### 6. A rebuild must not redo work (6 s)

**Say.** One node loses its disk. Its state can be computed again from the history. But running that history again
must not call the model or file anything.

**Appears.** Eight checks. The first four look back over all 80 cases so far.

**Point at.** `the rebuild called nobody`: the ledger's counts before and after are equal. Then `80 equal` reports.

### 7. Show me exactly what happened (2 s)

**Say.** A merchant disputes a decision, or an auditor asks who knew what, and when.

**Appears.** One case, step by step, from the event to the ruling:

```text
05:22:14.684    1  received Open: evt-cb-70-6, 1755.08 EUR, for merchant-0
                2  asked order [cb-70-6:2]
                3  asked shipment [cb-70-6:3]
                4  asked fraud [cb-70-6:4]
                7  told merchant DisputeOpened
05:22:14.694    9  fraud answered: score 10 (cardholder withheld)
05:22:14.695   12  order answered: chair
05:22:14.697   15  shipment answered: VanGo, delivered: true; the answer, 100647 bytes, is in the blob store
               16  asked the model [cb-70-6:16]
05:22:14.706   21  the model answered: advises 'fight'
               26  wait opened
05:22:14.872   27  received reply: 'fight'
               28  asked submit [cb-70-6:28]
               30  decided fight
               34  wait answered
05:22:14.881   36  submit answered: NET-cb-70-6-1, lost
               39  told merchant DisputeClosed
```

**Point at.** This is not a log that somebody remembered to write. It is the record the agent runs on. The second
check compares it with what the outside received. The same timeline is in `out/timeline-postgres.json`.

### 8. Idle cases cost memory (about 25 s)

**Say.** A case lives for weeks and works for seconds. Nobody wants to pay for memory while it waits.

**Appears.** 100 cases in memory, then none after about 20 s. The 5 minute default is 20 s here.

**Point at.** `4 of 4 waiting cases still wait`, then `100 equal reports` once they are asked.

### 9. A long conversation outgrows the context (3 s)

**Say.** A merchant writes again and again. The model reads only so much, and each request costs what it carries.

**Appears.** Eight notes, answers, and a summary that is thrown away and written again.

**Point at.** `for 12 turns; 12 of them sent to the model`. The new summary comes from the original turns, not from
the old summary. The summary loses detail; the journal does not.

### 10. Ship a new version of the agent (about 1 min)

**Say.** The next release keeps a new field in every case. There are open cases: some wait for a person, some are in
the middle of a lookup.

**Say plainly.** This upgrade has a short stop. It is not a rolling upgrade: an old node cannot read what a new one
writes.

**Appears.** `From the first stop until version 2 served every partition: 2.1 s`. On Kafka it was 11.5 s.

**Point at.** `113 listings, 113 reports`: nothing lost. Then, after the last deadline has run out, `8 of 8 as
expected`.

### 11. Personal data and erasure (4 s)

**Say.** The history keeps everything, and a cardholder asks to be deleted. You cannot rewrite the history, because
other cases are in it.

**Appears.** The raw database records are searched for the cardholder: none. The case's key is deleted, and its
records can no longer be read. An event that arrives later is set aside without its content.

**Point at.** `26 <erased>, 0 readable`, then the list of what this does **not** cover. Read that list out. It is
erasure, not confidentiality: the keys lie beside the data.

### 12. Who may do what (1 s)

**Say.** The back office's token ends up on a laptop. What can it do?

**Appears.** Its reply is accepted. Erasing, sending a command and reading the other agent type are refused with
403.

**Point at.** The limit: the scope is agent types. This token can reply for every merchant's cases.

## Closing, 30 seconds

**Appears.** All 46 checks with their sources, and `every check passed`.

> We sent duplicates, killed a node twice, froze one twice, stopped all of them, wiped a disk and shipped a new
> version. Acts 4, 6 and 10 counted the filings: one for each case that was fought. The agent's code has nothing in
> it about nodes dying. It says what to do next, which calls may be repeated, and what to do when an outcome is
> unknown.

Then show `src/dispute.rs` and `src/tools.rs`.

## Questions you will get

| Question | Answer |
|---|---|
| Is it exactly-once? | No, and be careful with that word. State changes and what they order are committed together. A call to the outside is repeated only as its declaration allows, and "once" for the filing depends on a receiver that can be asked |
| Does it work with a real model? | The switch is there (`--llm anthropic` or `openai`). It has not been run against a real provider |
| Kafka or PostgreSQL? | Both run the same app and the same acts. Takeover here took 6 to 7 s on PostgreSQL and 5 to 11 s on Kafka |
| Can I query the agents' state? | No. You read outputs and the journal, or give the agent a command that reports |
| Can it read our existing topic? | Not yet. Events come in through the HTTP gateway |
| Does the model stay within the rules? | The app checks the shape of its answer. A case without a usable answer goes to a person |

## If something goes wrong

| You see | Do |
|---|---|
| `NOT EXERCISED` | What the check is about did not come about, so nothing was proved, and nothing was shown to be broken. The run will end with exit code 1. Run it again, unless you left out act 7 (below) |
| `FAIL` | Read "expected" and "seen" aloud. The run may go on, but it will end with exit code 1. Do not explain it away |
| `the compose project truso-demo already exists` | `./demo.sh down`, then start again |
| You must stop | Ctrl-C removes the stack |

To show only some acts, set `DEMO_ACTS`, for example `DEMO_ACTS=1,4,6 ./demo.sh postgres`. It is meant for
developing the demo; this selection was run once, and most others were not. Act 12 needs act 7 in the same run,
because it searches the file that act 7 writes. Without it, its last check is always `NOT EXERCISED`, and the exit
code is 1.
