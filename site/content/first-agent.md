---
title: Your first agent
description: Go through the starter agent, its state, its two functions, an LLM call and its tests, and run it.
order: 2
---

`examples/starter` is a small agent to copy and change. It greets people: each command names a person, an LLM writes the
greeting, and the agent counts the greetings each person got. The agent is one file, `src/lib.rs`. This page
goes through its main parts.

## State

The state is what one agent remembers. There is one state per agent id, and your code never saves it:

<!-- examples/starter/src/lib.rs:35-42 -->
```rust
/// What one agent remembers. Your code never saves it; the runtime does.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct State {
    /// Greetings each person got, by name.
    pub greetings: BTreeMap<String, u64>,
    /// LLM calls without an answer yet, and the name each one is for.
    pub pending: BTreeMap<CallId, String>,
}
```

`pending` holds the LLM calls without an answer. The agent needs it because the answer comes later, as an input of its
own, and answers may come in another order than the calls.

## Commands and events

A command is what others ask of the agent. It arrives as JSON, here `{"greet": "ada"}`:

<!-- examples/starter/src/lib.rs:44-50 -->
```rust
/// What others can ask of the agent, as JSON: `{"greet": "ada"}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    /// Greets the person with this name.
    Greet(String),
}
```

An event is what happened. Events go into the journal:

<!-- examples/starter/src/lib.rs:52-67 -->
```rust
/// What happened, as written to the journal. Old events are read again on
/// every rebuild, so a change to this type must still read them.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The LLM was asked to greet `name`.
    Asked {
        /// The call, to match its result to the name.
        call: CallId,
        /// Who the greeting is for.
        name: String,
    },
    /// The LLM answered this call: one more greeting for its name.
    Greeted(CallId),
    /// This call failed for good: no greeting.
    Failed(CallId),
}
```

## `handle` decides

`handle` gets the state and one input. It cannot change the state. It returns events, and asks for effects and outputs
through `ctx`:

<!-- examples/starter/src/lib.rs:95-122 -->
```rust
    // Only decides. `call_llm` does not call the model: the runtime first
    // records the call in the journal, with the events, and then runs it.
    // The result comes back later as an input of its own.
    fn handle(state: &State, input: Input<Command>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(Command::Greet(name)) => {
                if name.trim().is_empty() {
                    return Decision::Reject("the name is empty".to_owned());
                }
                let model = MODEL.get().map_or("fake", String::as_str);
                let prompt = format!("Write a one-line greeting for {name}.");
                let call = ctx.call_llm(LlmRequest::prompt(model, prompt, MAX_TOKENS));
                Decision::Accept(vec![Event::Asked { call, name }])
            }
            Input::LlmResult(result) => {
                let Some(name) = state.pending.get(&result.call_id) else {
                    return Decision::Reject("unknown call".to_owned());
                };
                ctx.emit(&Greeting {
                    name: name.clone(),
                    count: state.greetings.get(name).copied().unwrap_or(0) + 1,
                    greeting: result.text(),
                });
                Decision::Accept(vec![Event::Greeted(result.call_id)])
            }
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }
```

For a command it asks for an LLM call and remembers, in the event `Asked`, which name the call is for. `call_llm` returns
an id and does not call the model. The runtime writes the call and the event to the journal first, and then makes the
call.

For a result it looks up the name, puts out the greeting, and returns the event `Greeted`. An input the agent does not
want is rejected with a reason, and the state stays as it is.

If the call fails for good, the runtime calls `on_llm_failed` instead. The starter puts out the error there and does not
count the greeting.

## `apply` changes the state

<!-- examples/starter/src/lib.rs:135-149 -->
```rust
    // The same events must always give the same state. So `apply` uses only
    // its arguments: no clock, no random numbers, no files, no network.
    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Asked { call, name } => {
                state.pending.insert(call.clone(), name.clone());
            }
            Event::Greeted(call) => {
                if let Some(name) = state.pending.remove(call) {
                    *state.greetings.entry(name).or_default() += 1;
                }
            }
            Event::Failed(call) => drop(state.pending.remove(call)),
        }
    }
```

This is the only place where the state changes. After a restart, or when another node takes over, the runtime brings the
state up to date with `apply`. Where it starts from depends on what there is:

1. The node's local copy of the state, in `TRUSO_STATE_DIR`, if it matches the journal. Only the events after it are
   applied.
2. Without a usable copy, the snapshots in storage, if there are any, and the events after them.
3. Without snapshots, nothing: every event in the journal is applied. This is what you saw in step 5 of the quickstart,
   where you deleted the local copy.

The result is right only if `apply` does the same thing every time.

## Test it

The starter has two kinds of tests. The first kind runs in memory, without a node, storage or a model. The test sends
commands, sees the calls the agent asked for, and answers them itself:

<!-- examples/starter/tests/greeter.rs:25-51 -->
```rust
#[test]
fn greeting_counts_per_person() {
    let mut h = AgentHarness::<Greeter>::new("lobby");
    h.send(greet("ada")).send(greet("ada")).send(greet("bob"));

    // Nothing is called yet: the harness shows the calls the agent asked for.
    let calls = h.pending_llm();
    assert_eq!(calls.len(), 3);
    assert!(calls[0].1.messages[0].text().contains("ada"));
    assert!(calls[2].1.messages[0].text().contains("bob"));
    assert!(h.outputs::<Greeting>().is_empty());

    // The test plays the model.
    h.resolve_llm(&calls[0].0, "Hello, Ada!")
        .resolve_llm(&calls[1].0, "Ada, again!")
        .resolve_llm(&calls[2].0, "Hi, Bob!");
    assert_eq!(
        h.outputs::<Greeting>(),
        [
            greeting("ada", 1, "Hello, Ada!"),
            greeting("ada", 2, "Ada, again!"),
            greeting("bob", 1, "Hi, Bob!"),
        ]
    );
    assert!(h.state().pending.is_empty());
    h.assert_replay_matches();
}
```

`assert_replay_matches` rebuilds the state from the journal and compares it with the state the agent has. It catches
an `apply` that gives another state the second time.

The second kind, `greeter_runs_on_real_storage`, starts storage in a container of its own and runs the real node process
against it. It sends 20 commands and checks that each greeting is there once.

Run them from the root of the repository, in the terminal of the [quickstart](quickstart.md), where storage runs and the
variables are set. `TRUSO_TEST_STORAGE` chooses the storage of the second kind:

This is a debug build, separate from the release build of the quickstart. From nothing it took 51 seconds, with the
crates already downloaded, and 2.9 GB of disk.

```bash
TRUSO_TEST_STORAGE="$TRUSO_STORAGE" cargo test -p starter
```

```text
running 5 tests
test commands_are_plain_json_and_an_empty_name_is_rejected ... ok
test failed_greeting_reports_an_error_and_is_not_counted ... ok
test results_out_of_order_go_to_the_right_name ... ok
test greeting_counts_per_person ... ok
test greeter_runs_on_real_storage ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 7.62s
```

Only the part of the output with the tests is shown.

## Run it

The quickstart built the node, `starter-node`. Start it as you started the others:

```bash
TRUSO_STATE_DIR="$TRUSO_TMP/starter" ./target/release/starter-node > "$TRUSO_TMP/starter.log" 2>&1 &
STARTER_PID=$!
until ./target/release/truso owners greeter > /dev/null 2>&1; do sleep 1; done
```

If this does not return, look at `$TRUSO_TMP/starter.log`.

Greet someone, then read the output and the journal:

```bash
./target/release/truso send greeter "$AGENT" '{"greet": "ada"}'
./target/release/truso outputs greeter --agent "$AGENT" --max 1 --timeout 60
./target/release/truso journal greeter "$AGENT"
```

```text
sent partition=1 offset=0
demo-1798736097 seq=7 {"name":"ada","count":1,"greeting":"echo: Write a one-line greeting for ada."}
1 InputReceived 2026-12-31T16:56:09.001Z cause=1:0 {"greet": "ada"}
2 LlmIntent 2026-12-31T16:56:09.001Z cause=1:0 call=demo-1798736097:2 {"model":"fake","messages":[{"role":"user","content":[{"type":"text","text":"Write a one-line greeting for ada."}]}],"max_tokens":256}
3 Event 2026-12-31T16:56:09.001Z cause=1:0 {"Asked":{"call":"demo-1798736097:2","name":"ada"}}
4 InputReceived 2026-12-31T16:56:12.76Z cause=1:1 call=demo-1798736097:2 
5 LlmResult 2026-12-31T16:56:12.76Z cause=1:1 call=demo-1798736097:2 {"message":{"role":"assistant","content":[{"type":"text","text":"echo: Write a one-line greeting for ada."}]},"stop":{"type":"end_turn"},"usage":{"input_tokens":0,"output_tokens":0},"model":"fake","latency_ms":3003}
6 Event 2026-12-31T16:56:12.76Z cause=1:1 {"Greeted":"demo-1798736097:2"}
7 OutputEmitted 2026-12-31T16:56:12.76Z cause=1:1 {"name":"ada","count":1,"greeting":"echo: Write a one-line greeting for ada."}
```

You can follow the code in the journal. `handle` got the command (record 1) and asked for a call (2) with the event
`Asked` (3). The result came back as an input (4, 5), and `handle` returned `Greeted` (6) and put out the greeting (7).
The answer takes 3 seconds because `TRUSO_FAKE_LLM_DELAY_MS` is still set from the quickstart.

Stop the node:

```bash
kill "$STARTER_PID"
```

## Use a real LLM

The node chooses the LLM by variables when it starts. The code of the agent stays the same.

| `TRUSO_LLM` | Also needed |
|---|---|
| `fake` (default) | Nothing |
| `anthropic` | `TRUSO_LLM_MODEL`, and the key in `ANTHROPIC_API_KEY` |
| `openai` | `TRUSO_LLM_MODEL` and `OPENAI_BASE_URL`, such as `https://api.openai.com/v1`; the key in `OPENAI_API_KEY`, if the server wants one |

Keys are read from the environment only. The runs behind this page used the fake LLM, not a real one.

After a crash or a takeover a pending LLM call may be made again, and more than once after several of them. Its answer is
journaled and delivered to the agent once.

## Make it yours

`examples/starter/README.md` says how to copy the directory out of the repository and which paths to change. Then change
the state, the commands and events, and the two functions.

To remove what the quickstart started, go back to [its last step](quickstart.md#9-clean-up).
