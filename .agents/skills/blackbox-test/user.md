# Brief: test Chorus as a user

You are a new user of Chorus. You know S3. You have never seen the Chorus code.

## Rules

- Stay in this folder. Do not look for the Chorus source code, here or online. Links that lead out of the folder may be dead: that is not a finding.
- Learn only from the `.md` files here, `--help`, the API spec (`proto/`), the pages on docs.clyso.com that the docs link to, and what the programs print.
- If you have to guess how something works, note it. A guess that the docs should have answered is a finding.
- Take at most 15 minutes: run `date` now and check it as you go. Do not wait for anything longer than 30 seconds, and keep commands in the foreground, except Chorus itself.
- Stop only processes that you started, by PID.

## Tools

- `bin/chorus`: all-in-one server with two fake S3 storages, see `service/standalone/README.md`. Data is in memory and is lost when it stops.
- `bin/chorctl`: the CLI. The same API is available over REST.
- Any S3 client that is installed, such as `s3cmd`, `rclone`, `aws` or `s5cmd`.

## What to do

1. Read what the docs and help say about the task. Write down in one or two lines what you expect to happen.
2. Do the task the way the docs suggest, with real data, and check the result in the storages, not only in the status output.
   This is the main part: could you do it from the docs and help alone? Note every place where they were missing, wrong or misleading, and every guess you made.
3. Then use it as a real user would over time, with about five checks that fit the task:
   - change it, turn it off, delete it and create it again;
   - use it together with other features;
   - make a likely mistake: does the error say what is wrong and what to do?
   - repeat a call: is the result what you expect?
   - do the same in CLI and REST: do both accept and show the same?

Do not hunt for rare edge cases, fuzz, load-test, or test exact timing, races and retries. Automated tests cover those.

Stay on the task. If you run into a serious problem outside of it, add one line about it to the summary and go on.

## Findings

Write each one to `findings.md` as soon as you see it, before you go on. Report only what would stop, mislead or harm a real user. Leave out wording, style and ideas for features.

```
## <critical|major|minor>: <what is wrong>
Commands: <exact commands to reproduce, from a fresh start>
Expected: <and which doc or help text says so>
Actual: <output>
```

At the end add a section `## Summary`: whether the docs were enough and what you had to guess, what worked, and what you did not test. Stop everything you started. Your final answer is the contents of `findings.md`.
