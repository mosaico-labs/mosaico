---
name: mosaico
description: Work with robot and sensor recordings stored on a Mosaico server through the `mosaico` command line tool. Find and inspect recordings (sequences) and their data streams (topics), read messages as JSON Lines, upload ROS bags, MCAP files, LeRobot datasets and PX4 ULog files, export recordings back to those formats, and set up connection profiles. Use when the user mentions Mosaico, mosaicod or the `mosaico` command, asks which recordings are on the server or what a topic contains, wants to upload or export a recording on Mosaico, or gets an error from `mosaico`.
---

# Mosaico CLI

A Mosaico server stores recordings. A **sequence** is one recording, such as `run_01`. A **topic** is
one stream of timestamped messages inside it, such as `/front/imu`. The **locator** of a topic is the
sequence name followed by the topic name: `run_01/front/imu`.

The names in these examples (`run_01`, `/front/imu`, `dev`) are placeholders. Take the real ones from
the output of `ls`.

## Before you start

Run `mosaico sequence ls --limit 1`.

- **Exit code 0**: the CLI is ready, even if nothing is listed. `mosaico profile ls -o json` shows which
  server it uses.
- **`mosaico` is not found**: install it in the Python environment of the project with
  `pip install mosaicolabs` (Python 3.11 or newer).
- **`No default profile found`**: no server is configured. Ask the user for the host, and whether the
  server needs TLS or an API key. Do not guess them. Then add a profile, for example
  `mosaico profile add dev --no-interactive --host localhost`, and try again.
- **Any other error**: see "Common errors" below.

## Rules

- **Reading is safe, writing is not.** `ls`, `stat`, `mcat` and any `--dry-run` change nothing.
  `mosaico inject`, `mosaico watchdog monitor` and some of the `mosaico examples` add sequences to a
  server that other people may use, and the CLI has no command to delete a sequence. Do a `--dry-run`
  first when there is one, and run the real command only if the user asked for the upload.
- **Delete or overwrite only what the user asked for.** This applies to `notification purge`,
  `profile remove` and to the options `--force`, `--overwrite` and `--yes`.
- **You have no terminal to answer prompts.** Use `profile add` with `--no-interactive`. The commands
  that ask for a confirmation need `--force` or `--yes`: get the confirmation from the user first.
- **Never print an API key.** Do not read `~/.mosaico/config.toml` or print the environment. Use
  `mosaico profile ls`, which leaves the key out.
- **List names, do not guess them.** A name or a filter that matches nothing is not an error: the
  output is empty and the exit code is 0.
- **Ask for JSON.** `-o json` prints one array with named fields. Without `-o`, piped output is CSV with
  no header row. Data goes to stdout. Messages, progress and the report of a `--dry-run` go to stderr:
  read both.

## Common commands

```bash
# Every sequence, with its topics, size and time range
mosaico sequence ls --long -o json | jq -c '.[] | del(.user_metadata)'

# The sequences whose name starts with run_
mosaico sequence ls --locator "run_*" -o json

# One sequence
mosaico sequence stat "run_01,," -o json

# The topics called /front/imu, in every sequence, with their type
mosaico topic ls --locator "/front/imu" --long -o json

# The topics of one sequence
mosaico topic ls | grep "^run_01/" | mosaico topic stat -o json

# The first message of a topic, to see its fields
mosaico topic mcat "run_01/front/imu,," --count 1

# One field of the first 100 messages
mosaico topic mcat "run_01/front/imu,," --count 100 | jq -c '[._timestamp, .acceleration.z]'

# What an upload would do, without connecting to the server
mosaico inject ros recording.mcap --name run_02 --dry-run

# Export a sequence as a ROS bag, in ./exports/run_01
mosaico extract ros run_01 --rosbag-path ./exports
```

`stat` and `mcat` take **handlers**, not plain names: `<locator>,<first ns>,<last ns>`. The two times
select a range, in nanoseconds, both included. Leave them empty for everything, but keep the commas:
`"run_01/front/imu,,"`. The CSV output of `ls` is already a list of handlers, so it can be piped into
`stat` and `mcat`.

Two commands can print far more than you can read:

- `mcat` without `--count` prints the whole topic, which can be millions of lines. Start with `--count 1`.
- `--long` and `stat` include the metadata, which is large for uploaded files. Select the fields you need
  with `jq`, as in the first example.

Every command has a help page, such as `mosaico topic mcat --help`.

## Choose the server

- Commands use the default profile. `mosaico profile default prod` changes it for every later command,
  also for the user: do it only if asked.
- For a single command, put `--profile` **before** the subcommand: `mosaico --profile prod sequence ls`.
  After the subcommand it fails with `No such option: --profile`.
- `MOSAICO_PROFILE=prod` does the same for a whole shell session.

## Common errors

| Output | What to do |
| --- | --- |
| `No default profile found` | Add a profile, or pass `--profile`. The `sequence` and `topic` commands need one even for `--help`. |
| `cannot connect to ... Connection refused` | Nothing listens on that host and port. Compare them with `mosaico profile ls -o json`, then ask the user if the server is running. |
| `cannot connect to ...`, any other reason | Read the `profiles` guide: it is usually TLS or a wrong address. |
| `Missing API key in request header` | The server needs an API key. Ask the user to add it to the profile. |
| `Invalid handler 'run_01/front/imu'` | Add the two commas: `"run_01/front/imu,,"`. |
| `no topics match your search` | `topic ls --locator` matches the topic name only. Use `"/front/*"`, never `"run_01/*"`. |
| `no sequences match your search` with `--metadata` | `--metadata` finds only text values. For numbers and booleans, read the `queries` guide. |
| `Topic '...' not found` from `mcat` | Nothing is printed, not even the topics that exist, and the exit code is 1. Take the locator from `mosaico topic ls`. |
| `No handlers received` | The command before the pipe found nothing. Run it alone. |
| `sequence '...' already exists` | Choose another `--name`. Use `--update-if-exists` only to add new topics to that sequence. |
| `message encoding 'cdr' has no registered decoder` | The `.mcap` file is a ROS 2 bag: use `mosaico inject ros`. |
| `The installed Mosaico skill is version ...` | The copy of this skill on disk is for another version of the CLI. Follow the output of `mosaico skills` instead, and tell the user the command that updates the copy. |

When a command fails without a clear reason, run it again with `MOSAICO_DEBUG=1` to see the full error.

## References

Read one of these only when the task needs it. If you do not have the files, print them with the
command.

- [references/profiles.md](references/profiles.md) or `mosaico skills profiles`: add, change or remove
  a profile, use TLS or an API key, or understand why a connection fails.
- [references/queries.md](references/queries.md) or `mosaico skills queries`: filter by name, metadata
  or date, read a time range, count messages, or find the moments when a value passes a threshold.
- [references/ingestion.md](references/ingestion.md) or `mosaico skills ingestion`: upload a file or a
  folder, choose the right `inject` command, or export sequences to files.

The full manual is at https://docs.mosaico.dev/cli/commands.
