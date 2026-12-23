# Finding recordings and reading data

Go from the cheapest question to the most expensive one: list the sequences, then the topics, then read
a few messages, and only then a whole topic.

## Find sequences

```bash
mosaico sequence ls --locator "run_*" -o json
mosaico sequence ls --metadata robot=alpha --metadata env.site=milan -o json
mosaico sequence ls --long -o json | jq -c '.[] | select((.user_metadata.speed | numbers) > 20) | .locator'
```

- `--locator` must match the **whole** name: `run_` finds nothing, `"run_*"` finds `run_01`. `*` is any
  text, `?` one character, `#` one digit, `[ab]` one of the characters. Always quote the pattern.
- `--metadata KEY=VALUE` compares **text**, and the whole value. Reach nested keys with a dot. Repeat the
  option to require several values. A number or a boolean never matches, and there is no error: for those,
  filter the output of `--long -o json`, as in the third command. Keep `| numbers`: `jq` considers any
  text greater than any number.
- To see which metadata keys exist:
  `mosaico sequence ls --long -o json | jq -c '.[] | {locator, keys: (.user_metadata | keys)}'`
- `--created-after` and `--created-before` are about the **upload**, not the recording. They take
  nanoseconds since 1970. To filter by recording time, compare `timestamp_ns_min` and `timestamp_ns_max`
  in the output.

To turn a date into nanoseconds, and nanoseconds into a date:

```bash
python3 -c "import datetime as d; print(int(d.datetime(2026, 12, 1, tzinfo=d.timezone.utc).timestamp()) * 10**9)"
python3 -c "import datetime as d; print(d.datetime.fromtimestamp(1700000001500000000 / 10**9, d.timezone.utc))"
```

## Find topics

```bash
mosaico topic ls --locator "/camera/*" --long -o json
mosaico topic ls --long -o json | jq -r '.[] | select(.ontology == "IMU") | .locator'
mosaico topic ls | grep "^run_01/"
```

- `--locator` matches the topic name, which starts with `/`, in every sequence. It does not match the
  sequence name: filter the output with `grep "^run_01/"` for that.
- `ontology` is the type of the messages, such as `IMU`, `GPS` or `CompressedImage`. Use it to find a
  sensor when the topic names do not help.
- The same quantity can have several types. PX4 flights keep the types of their own format: their
  accelerations are in `sensor_combined`, not in `IMU`. List the types on the server before you say that
  you searched everything: `mosaico topic ls --long -o json | jq -r '.[].ontology' | sort | uniq -c`
- `--limit 5` stops after 5 **sequences**, not 5 topics: more than 5 lines can come out.

## Read messages

```bash
mosaico topic mcat "run_01/front/imu,," --count 1
mosaico topic mcat "run_01/front/imu,," --from-index 1000 --count 10
mosaico topic mcat "run_01/front/imu,1700000000500000000,1700000000900000000"
mosaico topic ls --locator "/front/imu" | mosaico topic mcat | jq -c 'select(.acceleration.z > 15)'
```

- Each line is one message: the fields of its type, plus `_timestamp` (nanoseconds), `_topic` and
  `_ontology`.
- `_topic` has no sequence name and no first slash: `front/imu`. When you read the same topic from several
  sequences, run `mcat` once for each sequence, or you cannot tell them apart.
- Several ranges of the **same** topic are merged into one, from the first start to the last end. To read
  separate ranges, run `mcat` once for each.
- `--count` applies to each topic, not to the total.
- Images and other binary fields are base64 text, so one line can be megabytes long. For those topics
  select the fields you need: `| jq -c '{_timestamp, format}'`.
- To count the messages of a small topic, pipe `mcat` into `wc -l`. This downloads the whole topic.
- Values are in the units of the Mosaico type, not of the original file: a ROS temperature of 20 degrees
  Celsius is read as 293.15 kelvin.
- `jq` rounds numbers as large as `_timestamp` when it calculates with them, and before version 1.7 also
  when it only prints them. Use Python to compute with times.

## Find when a value passes a threshold

`mcat` with `jq` works on one topic, but it downloads everything. To search many recordings, let the
server do it: this needs a short Python script, because the CLI has no command for it. The Python SDK is
in the same package as the CLI.

```python
from mosaicolabs import IMU, MosaicoClient, QueryOntologyCatalog
from mosaicolabs.profiles import ProfileStore

profile = ProfileStore().get("dev")  # or .get_default()
with MosaicoClient.connect(
    profile.host,
    profile.port,
    api_key=profile.api_key or None,
    enable_tls=profile.tls,
    tls_cert_path=profile.cert_path or None,
) as client:
    query = QueryOntologyCatalog(IMU.Q.acceleration.z.gt(15.0))
    for item in client.query(query):
        for topic in item.topics:
            # Samples closer than this, in nanoseconds, are part of the same event.
            for event in topic.clusterize(clustering_dt_ns=50_000_000):
                start, end = event.timerange.start, event.timerange.end
                print(f"{item.sequence.name}{topic.name},{start},{end}")
```

It prints one handler for each event. Save it as `find.py`. To read the messages of the events only, run
`mcat` once for each line, because it would merge the events of the same topic:

```bash
python find.py | while read -r event; do mosaico topic mcat "$event"; done
```

- `IMU` is the `ontology` of the topic, imported from `mosaicolabs`, and `acceleration.z` is a field of
  its messages, as `mcat` prints it.
- The comparisons are `gt`, `geq`, `lt`, `leq`, `eq` and `between([low, high])`.
- To filter whole topics on a summary value, use an aggregator:
  `IMU.Q.acceleration.z.max().lt(15.0)` finds the topics that never reach 15. In this case print
  `item.sequence.name` and `topic.name`, without `clusterize`.
- `ProfileStore` reads the profiles only. It ignores the `MOSAICO_*` variables, except
  `MOSAICO_CONFIG_PATH`.

The full query language is at https://docs.mosaico.dev/python-sdk/SDK/query/.

## If nothing is found

Before you say that the data is not there:

1. Remove the filters one at a time, to see which one excludes everything.
2. Check the metadata types with `mosaico sequence ls --long -o json`: `20` is not `"20"`.
3. Check that you are on the right server with `mosaico profile ls -o json`.
