---
name: blackbox-test
description: Black-box test a Chorus feature as an S3 user or as an ops person, from the docs only. Use only when the user asks for it by name.
disable-model-invocation: true
---

# Black-box test

A fresh tester uses Chorus the way a real person would: from the docs, the CLI help and the API spec, without the code. This finds bugs, and docs that are missing, wrong or misleading. You prepare the test, start the tester and check its findings.

## 1. Read the request

The request is free text: what to test, and optionally who tests it and where.

| Persona | When | Runs on |
|---|---|---|
| user | default | standalone binary |
| ops | the request mentions ops, config, deployment or restarts | docker compose |
| ops on k8s | only if the request asks for k8s or Helm | Helm chart |

- Something named: test exactly that, be it one feature or all of Chorus.
- Nothing named: look at what the current branch changes for users. If that gives a clear task, use it. If not, for example on `main` or after an internal refactoring, ask the user what to test and do not start.
- Another branch or PR named: build from a temporary git worktree of it.

Write the task for the tester as one sentence in user terms, e.g. "Schedule a bucket replication to run again regularly". Name the goal, not the commands, flags, code or design.

## 2. Prepare the folder

Follow [setup.md](setup.md). It creates a folder outside the repo with the binaries, the docs and the tester's brief.

## 3. Start the tester

Start one subagent with fresh context, not a fork of this conversation. Its whole prompt:

> Work only in `<folder>`. Read `BRIEF.md` there and follow it. Task: `<sentence>`

Add nothing else: no list of flows, known gaps, expected results, hints or repo path. Whatever you tell the tester is something the docs no longer have to explain.

If you cannot start subagents, give the user this prompt to run in a new session started in that folder, and wait for the result.

The tester writes to `findings.md` as it goes. If the user asks how it is going, read that file.

## 4. Check the findings

For each finding:
1. Reproduce it with the listed commands.
2. Now read the code and docs to find the cause.
3. Sort it: code bug, doc bug, or works as intended.

Drop everything that would not stop, mislead or harm a real user: wording, style, internal details that the docs leave out on purpose, and wishes for more features. An empty list is a good result.

## 5. Report and clean up

Report in chat, briefly:
- what was tested and what works;
- findings, worst first: what happens, how to reproduce it, the cause with `file:line`, and your suggestion;
- what was not tested.

Do not fix anything or open issues. The user decides.

Stop only what this test started, by PID, compose project or cluster name, and delete the folder and any temporary worktree.
