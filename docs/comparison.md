# Which way should I connect my coding agent?

[简体中文](comparison.zh.md) · [Azimuthd quickstart](quickstart.md)

Start with the smallest tool that fits. Choose a **CLI** for one terminal, a **bridge** for chat access to your coding tools, an **assistant** for general-purpose automations, or **Azimuthd** when QQ groups or Slack are work queues that need explicit delivery evidence.

| Option | Pick it when… | What to check if the setup grows |
| --- | --- | --- |
| **Run your harness CLI directly** | You work from a terminal, want native controls and don't need a bot. Many CLIs can resume a saved conversation; [Codex CLI](https://developers.openai.com/codex/cli/reference) is one example. | Session resume is not an IM intake queue or a delivery receipt. No extra service is a benefit if neither is needed. |
| **A chat bridge, e.g. cc-connect** | You want to drive a local coding agent from chat. One chat plus one agent is a good starting point; [cc-connect](https://github.com/chenhg5/cc-connect) also documents multiple projects, multi-bot relays, session switching, scheduled tasks and more chat platforms, including QQ options. | Prefer the bridge if chat connectivity and agent controls are enough. If durability matters, verify what happens to your specific adapter's queued work and replies on restart. |
| **A general-purpose assistant, e.g. OpenClaw** | You want a personal assistant with tools and scheduled automations beyond coding. OpenClaw documents [multi-agent routing](https://docs.openclaw.ai/concepts/multi-agent), [sandboxing](https://docs.openclaw.ai/gateway/sandboxing), and [restart recovery and queued delivery](https://docs.openclaw.ai/sessions). | Choose it when that broader assistant is the product you need. Compare each channel's recovery and deployment setup against your requirements. |
| **Azimuthd** | A single bot needs to route work from different groups to different existing coding harnesses, with a persistent Inbox/Outbox and a recorded receipt for each reply part. Public QQ groups can have isolated workspaces while a private QQ group coordinates background work. | You run a service and configure per-channel routing and a harness. Linux isolation depends on route, harness and OS support; see the [sandbox guide](qq-public-sandbox.md). The built-in QQ gateway is group-first, not for friend DMs. |

**What does “durable” mean here?** Once SQLite commits an input, a new process can pick up that queued input. Output parts have separate delivery records. This is not a promise to recover a QQ message the OneBot bridge never received, or to resume an interrupted shell command. Queue admission, local terminal confirmation and confirmation by a real IM platform are different events. See the [custody contract](cortex/architecture-contract.md).

**Try it without an account.** Ask your coding agent to follow [llms.txt](../llms.txt) in a fresh environment, then show the Mock reply and its receipt. To reproduce the [restart demo](assets/demo-custody-receipt.gif) from a source checkout, install the project's base dependencies (e.g. `python -m pip install -e .` in a fresh virtualenv) and run:

```sh
python scripts/demo_custody_loop.py
# Optional recording: with Pillow and a monospace font installed
python scripts/demo_custody_loop.py --gif ./demo-custody-receipt.gif
```

The recording condenses a real local run into four screens with reading pauses. It shows a committed input, a new process reading the same item, a two-part pending delivery, and two terminal confirmations. It does not exercise Slack, QQ, or sandbox enforcement.
