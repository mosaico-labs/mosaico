# Profiles and connections

A profile is a saved connection: host, port, TLS and API key. Profiles are stored in
`~/.mosaico/config.toml`, with the API keys in clear text: do not read or print that file.

## See and add profiles

```bash
mosaico profile ls -o json
mosaico profile add dev --no-interactive --host localhost
mosaico profile add prod --no-interactive --host mosaico.example.com --port 6726 --tls
```

- `profile ls` shows the name, host, port and default flag of each profile. It does not show if TLS is on
  or if there is an API key: tell it from the connection errors below.
- The port defaults to 6726. Give it once, either as `--port 6726` or as `--host localhost:6726`.
- The first profile becomes the default. Add `--default` to make a later one the default.
- A profile that already exists is replaced only with `--force`. This replaces all of its fields,
  including the API key: pass again the ones to keep.
- `profile add` does not contact the server. Check the connection with
  `mosaico --profile prod sequence ls --limit 1`.

## Switch profile

```bash
mosaico --profile prod sequence ls      # for one command: --profile comes before the subcommand
mosaico profile default prod            # for every later command
mosaico profile remove dev --force      # delete it: another profile becomes the default if needed
```

The profile is chosen in this order: `--profile`, `MOSAICO_PROFILE`, the default profile.

## API keys

Never write a key in a command: it would stay in the shell history and in this conversation. Ask the
user to do one of these:

- Run `mosaico profile add prod` in their own terminal. It asks for the key without showing it.
- Save the key in a file, which you use without reading it:
  `mosaico profile add prod --no-interactive --host mosaico.example.com --tls --api-key "$(cat key.txt)"`
- Set `MOSAICO_API_KEY` in the environment you run in.

A key has one or more permissions: `read` for `ls`, `stat`, `mcat` and `extract`, `write` for `inject`
and `watchdog`.

## TLS

- `--tls` turns TLS on. A certificate signed by a public authority needs nothing else.
- For a self-signed server, add the certificate of its authority: `--tls --cert-path ca.pem`. The user
  or the server administrator has this file.

## Environment variables

Each one replaces a single field of the chosen profile, and works without any profile too. They are the
quickest way to try a fix without changing the profile:

```bash
MOSAICO_DAEMON_URL=localhost:6726 mosaico sequence ls --limit 1
```

| Variable | Replaces |
| --- | --- |
| `MOSAICO_PROFILE` | the default profile |
| `MOSAICO_DAEMON_URL` | the host, and the port if it is included |
| `MOSAICO_API_KEY` | the API key |
| `MOSAICO_TLS` | TLS on or off. Only `1`, `true` and `yes` turn it on |
| `MOSAICO_CERT_PATH` | the certificate of the authority |
| `MOSAICO_CONFIG_PATH` | the path of the configuration file |

If a command ignores the profile, one of these is probably set. Check which ones without printing the
values: `env | grep -o "^MOSAICO_[A-Z_]*"`.

## Connection errors

| Output | Cause | What to do |
| --- | --- | --- |
| `Connection refused` | Nothing listens on that host and port. | Check the address with `mosaico profile ls -o json`, then ask if the server is running. |
| `within 5s` and no other reason | The host does not answer: wrong address, firewall or VPN. | Check the address and the network. |
| `failed to lookup address information` | The host name does not exist. | Fix the host. |
| `received corrupt message of type InvalidContentType` | TLS is on in the profile, off on the server. | Try again with `MOSAICO_TLS=false`. |
| `bytes remaining on stream` | TLS is off in the profile, on on the server. | Try again with `MOSAICO_TLS=true`. |
| `the server certificate is not signed by a CA trusted by the system` | The server is self-signed. | Set the certificate with `--cert-path` or `MOSAICO_CERT_PATH`. |
| `tls certificate path '...' does not exist` | The certificate file is missing. | Fix the path. |
| `Missing API key in request header` | The server needs a key. | See "API keys" above. |
| `the token is incomplete`, `fingerprint mismatch` | The key is truncated or mistyped. | Ask the user for the whole key. |
| `provided API key has not enough permissions` | The key is valid, but lacks a permission. | Ask for a key with the permission that the message names. |

A command that succeeds does not prove that the API key is right: a server that does not require keys
ignores it.

After a fix, run the command that failed again, and save the change in the profile only once it works.
