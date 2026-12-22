# Brief: test Chorus as an ops person

You deploy, configure and run Chorus for other people. You know Docker, Kubernetes and S3. You have never seen the Chorus code.

## Rules

- Stay in this folder. Do not look for the Chorus source code, here or online. Links that lead out of the folder may be dead: that is not a finding.
- Learn only from the files here, `bin/chorctl --help`, the pages on docs.clyso.com that the docs link to, and what the services print and log.
- If you have to guess how something works, note it. A guess that the docs should have answered is a finding.
- Take at most 25 minutes: run `date` now and check it as you go. Do not wait for anything longer than 60 seconds.
- Touch only this deployment. Never run Docker or cluster commands that affect anything else, such as `prune`.

## Environment

**If there is a `docker-compose/` folder:** follow `docker-compose/README.md`. The images are already built, so skip the build steps, and use `bin/chorctl` instead of installing it. Edit the config files in this folder freely.

**If there is an `ENVIRONMENT.md`:** you deploy the Helm chart in `deploy/chorus` to a test cluster. Read `ENVIRONMENT.md` first. Pass its kubeconfig and namespace to every `kubectl` and `helm` command. Work from the chart's README, `values.yaml` and examples. Open `templates/` only when you are stuck: if you needed a template to make something work, that is a finding.

Never restart the fake S3 storages: they keep data in memory.

## What to do

1. Deploy with the defaults from the docs, and do the task once with real data. This is your baseline.
2. Pick about five checks that fit the task:

| Area | Checks |
|---|---|
| Config | change a documented option that affects the task; set an invalid value |
| Scale | run a second worker |
| Restart when idle | worker; Redis; both together |
| Restart during work | the same, while enough data is being copied that it takes a while |
| Kubernetes only | `helm upgrade` with a changed value; delete a pod; uninstall and install again |

3. After each check, look at the result as an operator would:
   - Is all data in the destination, with nothing lost?
   - Does the work go on by itself, and does nothing run twice?
   - Does the status show the truth?
   - Do the errors and logs say what is wrong and what to do?

Do not hunt for rare edge cases, fuzz, load-test, or test exact timing, races and retries. Automated tests cover those.

Stay on the task. If you run into a serious problem outside of it, add one line about it to the summary and go on.

## Findings

Write each one to `findings.md` as soon as you see it, before you go on. Report only what would stop, mislead or harm a real operator. Leave out wording, style and ideas for features.

```
## <critical|major|minor>: <what is wrong>
Commands: <exact commands and config changes to reproduce, from a fresh start>
Expected: <and which doc says so>
Actual: <output or log lines>
```

At the end add a section `## Summary`: whether the docs were enough and what you had to guess, what worked, and what you did not test. Leave the deployment running. Your final answer is the contents of `findings.md`.
