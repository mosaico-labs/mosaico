# Uploading and exporting recordings

## Choose the command

| Input | Command | Result |
| --- | --- | --- |
| ROS 1 `.bag`, ROS 2 `.db3`, ROS 2 `.mcap` | `mosaico inject ros` | one sequence |
| `.mcap` with JSON or Protobuf messages | `mosaico inject mcap` | one sequence |
| LeRobot v3.0 dataset folder | `mosaico inject lerobot` | one sequence for each episode |
| PX4 `.ulg` | `mosaico inject ulog` | one sequence |
| Folder of `.bag`, `.db3` and `.mcap` files | `mosaico watchdog monitor` | one sequence for each file |

An `.mcap` file can be of either kind. Try the dry run of `inject ros` first. If `inject mcap` says that
`message encoding 'cdr' has no registered decoder`, the file is a ROS 2 bag.

For a ROS 2 bag that is a folder, pass the `.mcap` or `.db3` file inside it, not the folder.

## Upload a file

An upload writes to the server, and the CLI cannot undo it. Follow these steps in order:

1. **Dry run.** It does not connect, and lists the topics that would be uploaded or rejected, with the
   reason. The list is on stderr, and `--log ERROR` leaves out the other messages. Show the user the
   rejected topics. If there is no list and the exit code is 1, nothing can be uploaded.

   ```bash
   mosaico inject ros recording.mcap --name run_02 --dry-run
   ```

2. **Check that the name is free.** The name cannot contain `/`.

   ```bash
   mosaico sequence ls --locator "run_02"
   ```

3. **Upload**, if the user asked for it.

   ```bash
   mosaico inject ros recording.mcap --name run_02 --metadata '{"robot": "alpha", "site": "milan"}'
   ```

4. **Check the result.** The exit code must be 0, and the topics must be the ones of the dry run. Then
   read stderr: a message that cannot be decoded is skipped with a warning, and the exit code is still 0.

   ```bash
   mosaico sequence ls --locator "run_02" --long -o json
   ```

The commands for the other formats:

```bash
mosaico inject mcap recording.mcap --name run_03 --channels "/imu*" --dry-run
mosaico inject lerobot ./datasets/pusht --name pusht --dry-run
mosaico inject ulog flight.ulg --name flight_01 --dry-run
```

Options worth knowing:

- `--topics "/camera/*"` keeps only some topics, and `--topics '!/camera/*'` leaves them out. Repeat the
  option for more patterns. Use single quotes around `!`. `inject mcap` calls it `--channels`, and
  `inject lerobot` calls it `--column-names`.
- `--metadata` takes a JSON object or the path of a JSON file. Write as text the values that the user will
  search for with `mosaico sequence ls --metadata`, because it does not find numbers and booleans.
- `--ros-distro ros2_humble` is needed only when the bag does not describe its own message types, as in
  older ROS 2 `.db3` bags.
- `--update-if-exists` adds topics to an existing sequence. It cannot add a topic that is already there.
  `inject lerobot` and `inject ulog` do not have it.

The sequences of a LeRobot dataset are called `pusht_episode_000000`, `pusht_episode_000001` and so on.
The times of a ULog file count from the start of the vehicle, not from 1970.

## If an upload fails

- The reason is in the last lines of stderr, after a long traceback. Do not pipe the command into `tail`:
  you would lose its exit code. Redirect stderr to a file instead:
  `mosaico inject ros recording.mcap --name run_02 2> inject.log`
- Exit codes: 1 is an error or a partial upload, 2 a wrong option, 130 an interruption.
- A failed upload can leave a sequence with part of the data. Look for it before you try again:

  ```bash
  mosaico sequence ls --locator "run_02" --long -o json
  mosaico sequence notification ls run_02
  ```

- To try again, use another `--name`, or tell the user that the sequence has to be deleted first. Only
  the Python SDK can delete one, with `MosaicoClient.sequence_delete("run_02")`. The data cannot be
  recovered: do it only if the user asks for it.

## Upload a folder

```bash
mosaico watchdog monitor ./recordings
```

- It uploads every new `.bag`, `.db3` and `.mcap` file, subfolders included. It has no dry run: list the
  files first, and limit them with `--glob-pattern "run_*/*.mcap"`.
- A sequence is named after the path of its file: `day_1/drive.mcap` becomes `day_1-drive__mcap`.
- **Files changed less than 30 seconds ago are skipped, without a message**, because they may still be
  growing. If they are complete, add `--min-file-age 0`.
- **The exit code is 0 even if some files failed.** They are listed in `.quarantine_file.txt` in the
  folder. Remove a line to try that file again. The uploaded files are in `.already_loaded.txt`.
- With `--mode daemon` it keeps running until it is stopped: start it in the background.

## Export sequences

```bash
mosaico extract ros run_01 --rosbag-path ./exports --ros-distro ros2_humble
mosaico extract mcap run_03 --mcap-path ./exports
mosaico extract ulog flight_01 --ulog-path ./exports
mosaico extract lerobot pusht_episode_000000 pusht_episode_000001 --saving-path ./exports --name pusht
```

- `extract ros` works for sequences from any source, if their types exist in ROS. The other three only
  export sequences that were uploaded with the `inject` command of the same format. Otherwise they fail
  with `No topic matched criteria or adapter found`, or `No episode to export` for LeRobot.
- Always give the output folder: the default is the current one. The files go in a subfolder with the
  name of the sequence, or of the dataset for LeRobot.
- If the output exists the command fails. `--overwrite` replaces it: ask the user first.
- `--topics`, `--start-timestamp-ns` and `--end-timestamp-ns` export only a part. `extract lerobot` does
  not have them. The end is **not** included, unlike in a handler.
- `extract lerobot` leaves out the sequences that it cannot export, and then exits with 1.
